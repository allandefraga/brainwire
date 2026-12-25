//! Scan-level pushdown for warehouse sources (docs/design/2026-12-07-warehouse-sources.md).
//!
//! Every reference to a warehouse table in the translated statement becomes a [`Scan`]: the
//! table's mapped columns, the conjuncts over its own columns that a warehouse evaluates the
//! same way, and a `LIMIT` when nothing else can drop rows. The reference is renamed to the
//! DuckDB temp table the scan fills. The local statement keeps every predicate, so a scan only
//! narrows what is fetched: a conjunct that cannot be pushed is evaluated locally.
//!
//! An aggregate over one table, whose every filter the warehouse evaluates exactly, is computed
//! by the warehouse instead ([`Aggregate`]): the scan fetches the grouped rows, and the local
//! statement reads them in place of the table.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use brainwire_core::value::Value;

use brainwire_core::acl::ReadVisibility;

use crate::mapping::VirtualMapping;
use crate::sql::{BinOp, JoinKind, JoinSource, Select, SelectItem, SqlExpr, SqlQuery, TableRef};
use crate::translate::{ColumnTypes, ScalarKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Op {
    pub fn sql(self) -> &'static str {
        match self {
            Op::Eq => "=",
            Op::Ne => "<>",
            Op::Lt => "<",
            Op::Le => "<=",
            Op::Gt => ">",
            Op::Ge => ">=",
        }
    }

    fn flip(self) -> Self {
        match self {
            Op::Lt => Op::Gt,
            Op::Le => Op::Ge,
            Op::Gt => Op::Lt,
            Op::Ge => Op::Le,
            o => o,
        }
    }
}

/// A predicate on one column of the scanned table; values are never `Null`.
#[derive(Debug, Clone, PartialEq)]
pub enum Pred {
    Cmp(String, Op, Value),
    In(String, Vec<Value>),
    /// `f(column) IN (...)`: a hybrid link's stored-end key, `f` its normalizer's functions
    /// (`trim`, `lower`), innermost first.
    InNorm(String, Vec<String>, Vec<Value>),
    /// `true`: `IS NOT NULL`.
    Null(String, bool),
    /// `NOT isnan(column)` of a float column: the stored engine's NaN, which compares with
    /// nothing, beside a pushed comparison.
    NotNan(String),
    /// A restricted reader's ACL prefilter: some `(list column, needles)` holds one of its
    /// needles (a reader's principal in `allow`, an open connector in `connector_ids`). A
    /// superset of the visible rows; the local `bw_visible` filter and the Rust recheck decide.
    /// Sent only for a list column the warehouse can search (a JSON text or a string array),
    /// else dropped, which only fetches more rows.
    AclAny(Vec<AclTerm>),
    /// A restricted reader's ACL, exactly: the row's `allow` (a native string array) holds one
    /// of `principals`, or, with document grants, a document row's `allow` (one holding a
    /// `knowledge-doc:` token) holds one of `grants`. Equal to `bw_visible` for an ACL of
    /// `allow` alone and a reader with no table scope, `allow_all` or strict entry, so a
    /// warehouse aggregate may run under it.
    AclExact {
        column: String,
        principals: Vec<String>,
        grants: Option<Vec<String>>,
    },
}

/// One column of an [`Pred::AclAny`].
#[derive(Debug, Clone, PartialEq)]
pub struct AclTerm {
    pub column: String,
    pub needles: Vec<String>,
    /// The column is a native string array (set from the warehouse's description); else JSON
    /// text, searched for each needle's JSON spelling.
    pub array: bool,
}

/// The most needles one column of an [`Pred::AclAny`] carries; a larger reader is not pushed.
const ACL_NEEDLES_MAX: usize = 64;

/// A needle a JSON text search finds exactly: every JSON writer spells it `"needle"` (no
/// character an encoder may escape, `/` included, nor a non-ASCII one it may write as `\u`).
pub(crate) fn acl_needle_safe(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\\' | b'/'))
}

/// The prefilter of a `bw_visible(allow, deny, connector_ids, source_table, sources, doc)` call
/// for `v`: rows whose `allow` holds a principal, or (a reader with open connectors) whose
/// `connector_ids` holds one of them. `None` when no exact superset can be written: document
/// grants, a constant `allow`, a needle a text search could miss, too many needles, or a
/// constant `connector_ids` the reader holds open (its rows pass with any `allow`).
fn acl_prefilter(v: &ReadVisibility, args: &[SqlExpr], binds: &[Value]) -> Option<Pred> {
    if v.knowledge_grants.is_some() || v.allow_all || v.deny_all {
        return None;
    }
    let ok = |l: &[String]| {
        !l.is_empty() && l.len() <= ACL_NEEDLES_MAX && l.iter().all(|s| acl_needle_safe(s))
    };
    let [SqlExpr::Column(None, allow), _, cids, ..] = args else {
        return None;
    };
    if !ok(&v.principals) {
        return None;
    }
    let term = |c: &String, l: &Vec<String>| AclTerm {
        column: c.clone(),
        needles: l.clone(),
        array: false,
    };
    let mut terms = vec![term(allow, &v.principals)];
    if v.allowed_connectors.is_some() && !v.open_connectors.is_empty() {
        match cids {
            SqlExpr::Column(None, c) => {
                if !ok(&v.open_connectors) {
                    return None;
                }
                terms.push(term(c, &v.open_connectors));
            }
            SqlExpr::Null => {}
            // A constant list: `CAST(list_value($1, ...) AS VARCHAR[])`.
            SqlExpr::Cast(inner, _) => {
                let SqlExpr::Func { args: items, .. } = &**inner else {
                    return None;
                };
                let mut list = vec![];
                for i in items {
                    match i {
                        SqlExpr::Bind(n) => match binds.get(n.checked_sub(1)?) {
                            Some(Value::Str(s)) => list.push(s),
                            _ => return None,
                        },
                        _ => return None,
                    }
                }
                if !list.is_empty() && list.iter().all(|c| v.open_connectors.contains(c)) {
                    return None;
                }
            }
            _ => return None,
        }
    }
    Some(Pred::AclAny(terms))
}

/// The exact form of a `bw_visible(allow, deny, connector_ids, source_table, sources, doc)`
/// call ([`Pred::AclExact`]): only for an ACL of `allow` alone, held in a native string array
/// (`arrays`), and a reader whose rule reduces to it. `None` keeps the superset prefilter.
fn acl_exact(v: &ReadVisibility, args: &[SqlExpr], arrays: &BTreeSet<String>) -> Option<Pred> {
    let [SqlExpr::Column(None, allow), SqlExpr::Null, SqlExpr::Null, SqlExpr::Null, SqlExpr::Null, SqlExpr::Bool(false)] =
        args
    else {
        return None;
    };
    let small = |l: &[String]| l.len() <= ACL_NEEDLES_MAX && l.iter().all(|s| acl_needle_safe(s));
    let simple = !v.allow_all
        && !v.deny_all
        && !v.tables_engaged()
        && !(v.entry_strict && v.allowed_connectors.is_some())
        && small(&v.principals)
        && v.knowledge_grants.as_deref().is_none_or(small);
    (simple && arrays.contains(allow)).then(|| Pred::AclExact {
        column: allow.clone(),
        principals: v.principals.clone(),
        grants: v.knowledge_grants.clone(),
    })
}

/// A `bw_visible` argument with its binds (a mapping's constants) written out.
fn literal(e: &SqlExpr, binds: &[Value]) -> SqlExpr {
    match e {
        SqlExpr::Bind(n) => match n.checked_sub(1).and_then(|i| binds.get(i)) {
            Some(Value::Str(s)) => SqlExpr::Text(s.clone()),
            _ => SqlExpr::Null,
        },
        SqlExpr::Cast(inner, ty) => SqlExpr::Cast(Box::new(literal(inner, binds)), ty.clone()),
        SqlExpr::Func { name, args, .. } => {
            crate::translate::call(name, args.iter().map(|a| literal(a, binds)).collect())
        }
        e => e.clone(),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Scan {
    /// The table's logical name (a key of the source's `tables`).
    pub table: String,
    /// The DuckDB temp table the scan fills.
    pub temp: String,
    pub columns: Vec<String>,
    pub preds: Vec<Pred>,
    pub limit: Option<u64>,
    /// Semi-join reductions: `(column, scan, other)` keeps only rows whose `column` is among the
    /// values of `other` in the rows scan `scan` fetched (an equality join, where a row without
    /// a partner never reaches the result).
    pub joins: Vec<(String, usize, String)>,
    /// The warehouse computes this aggregate; the scan fetches its grouped rows, not `columns`.
    pub aggregate: Option<Aggregate>,
    /// The aggregate reads a join of several tables of the warehouse ([`Joined`]): its
    /// predicates, groups and aggregate columns name their table's part ([`part_column`]).
    pub join: Option<Joined>,
    /// The statement's `LIMIT` when `limit` is only a first batch: this scan drives an inner
    /// join under a plain `LIMIT`, and the other scans follow it through their semi-joins. A
    /// full batch that joins to fewer rows than the `LIMIT` is fetched again, larger, then
    /// whole (`VirtualTxn::load_scans`), so a sample never stages every row of the join.
    pub probe: Option<u64>,
    /// A restricted reader's `bw_visible(...)` over the fetched columns, when the warehouse is
    /// not sent it exactly: the rows it refuses are dropped as they arrive, so that the limits
    /// on a scan count what the reader sees.
    pub visible: Option<String>,
}

/// The largest first batch of a join's driving scan: the semi-join lists it feeds stay pushed.
pub const PROBE_MAX: u64 = 10_000;

/// An inner join of tables of one warehouse under a pushed aggregate. Part `i` reads
/// `tables[i]` (`tables[0]` is the scan's own); `on` holds its equalities; `hashed` columns
/// also group by their `md5`, so strings group by their bytes whatever the collation.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Joined {
    pub tables: Vec<String>,
    pub on: Vec<(String, String)>,
    pub hashed: Vec<String>,
    /// Per part, the remote name and the pinned version; set when the statement is written.
    pub remotes: Vec<(String, Option<u64>)>,
}

/// In a joined scan, column `c` of part `p`; a control character is in no mapped column's name.
pub fn part_column(p: usize, c: &str) -> String {
    format!("{p}\u{1f}{c}")
}

/// The part and column of a [`part_column`] name (`None` for a plain column name).
pub fn split_part(c: &str) -> Option<(usize, &str)> {
    let (p, c) = c.split_once('\u{1f}')?;
    Some((p.parse().ok()?, c))
}

/// The table alias of part `p` in a joined scan's statement.
pub fn part_alias(p: usize) -> String {
    format!("bw:t{p}")
}

/// The fetched column of group `i` of a joined scan.
pub fn group_column(i: usize) -> String {
    format!("bw:g{i}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFn {
    Count,
    /// Of an integer column, summed as `DECIMAL(38,0)`: exact, as DuckDB's `HUGEINT` sum.
    Sum,
    /// Of a `DECIMAL(p,s)` column, summed as `DECIMAL(38,s)`: exact, as DuckDB's sum.
    SumScaled(u32),
    Min,
    Max,
}

/// One aggregate; `column` is `None` for `count(*)`.
#[derive(Debug, Clone, PartialEq)]
pub struct Agg {
    pub func: AggFn,
    pub distinct: bool,
    pub column: Option<String>,
}

impl Agg {
    /// The aggregate in a warehouse's SQL; `col` renders a column reference.
    pub fn sql(&self, col: &dyn Fn(&str) -> String) -> String {
        let name = match self.func {
            AggFn::Count => "count",
            AggFn::Sum | AggFn::SumScaled(_) => "sum",
            AggFn::Min => "min",
            AggFn::Max => "max",
        };
        let arg = match (&self.column, self.func) {
            (None, _) => "*".to_string(),
            (Some(c), AggFn::Sum) => format!("CAST({} AS DECIMAL(38,0))", col(c)),
            (Some(c), AggFn::SumScaled(s)) => format!("CAST({} AS DECIMAL(38,{s}))", col(c)),
            (Some(c), _) => col(c),
        };
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        format!("{name}({distinct}{arg})")
    }
}

/// `GROUP BY groups` with `aggs`: the scan fetches each group column under its own name and
/// aggregate `i` as [`agg_column`]`(i)`, one row per group (exactly one without groups).
#[derive(Debug, Clone, PartialEq)]
pub struct Aggregate {
    pub groups: Vec<String>,
    pub aggs: Vec<Agg>,
}

/// The fetched column of aggregate `i`; a `:` is in no mapped column's name.
pub fn agg_column(i: usize) -> String {
    format!("bw:a{i}")
}

/// The longest IN list an aggregate's filter may hold: one statement on both warehouses.
const AGG_IN_MAX: usize = 10_000;

/// Aggregate functions the translator emits besides the five it can push (`collect` is `list`;
/// a grouped node carries its other columns with `any_value`), and `unnest`, which multiplies
/// rows. Over grouped rows they would see one row per group.
const OTHER_AGGREGATES: [&str; 3] = ["list", "any_value", "unnest"];

/// What a table reference reads: a warehouse table directly, or a CTE that wraps one
/// (`SELECT * [REPLACE (bw_iso(c) AS c)] FROM t [WHERE acl]`, read exactly once).
struct Wrapper {
    scan: usize,
    /// Columns the CTE rewrites (temporal text): a predicate on them compares the text.
    replaced: BTreeSet<String>,
    filtered: bool,
}

struct Planner<'a> {
    tables: &'a BTreeSet<String>,
    types: &'a ColumnTypes,
    /// Per table, the columns the warehouse compares and aggregates like DuckDB; empty: no
    /// aggregate is pushed.
    exact: &'a BTreeMap<String, BTreeSet<String>>,
    /// Per table, the float columns known to be double precision.
    doubles: &'a BTreeMap<String, BTreeSet<String>>,
    /// Per table, the scale of each `DECIMAL` column with one (read as a float).
    decimals: &'a BTreeMap<String, BTreeMap<String, u32>>,
    binds: &'a [Value],
    keys: &'a [Value],
    scans: Vec<Scan>,
    wrappers: HashMap<String, Wrapper>,
    /// Wrapper CTEs an aggregate no longer reads (it reads the grouped rows instead).
    unused: Vec<String>,
    /// Scans a joined aggregate replaced: never fetched.
    dropped: BTreeSet<usize>,
    /// CTEs with no rows (`WHERE false`: a label the reader may not see).
    empty: BTreeSet<String>,
}

/// A scanned reference of a `SELECT`: its scan, alias, rewritten columns, whether its CTE
/// filters it (ACL), and the `ON` of a left join.
type Target = (usize, String, BTreeSet<String>, bool, Option<SqlExpr>);

const PLACEHOLDER: &str = "\u{0}scan";

fn conjuncts(e: &SqlExpr, out: &mut Vec<SqlExpr>) {
    match e {
        SqlExpr::Bin(BinOp::And, l, r) => {
            conjuncts(l, out);
            conjuncts(r, out);
        }
        // Always true: nothing to push, and nothing kept local.
        SqlExpr::Bool(true) => {}
        e => out.push(e.clone()),
    }
}

fn each_select(q: &mut SqlQuery, f: &mut dyn FnMut(&mut Select, Option<&str>)) {
    fn walk(s: &mut Select, cte: Option<&str>, f: &mut dyn FnMut(&mut Select, Option<&str>)) {
        f(s, cte);
        for j in &mut s.joins {
            if let JoinSource::Sub(sub, _) = &mut j.right {
                walk(sub, None, f);
            }
        }
    }
    for (name, selects) in &mut q.with {
        let one = selects.len() == 1;
        for s in selects {
            walk(s, one.then_some(name.as_str()), f);
        }
    }
    walk(&mut q.body, None, f);
    for (_, s) in &mut q.unions {
        walk(s, None, f);
    }
}

fn refs(s: &mut Select) -> Vec<&mut TableRef> {
    let mut out: Vec<&mut TableRef> = s.from.iter_mut().collect();
    for j in &mut s.joins {
        if let JoinSource::Table(t) = &mut j.right {
            out.push(t);
        }
    }
    out
}

/// Scalar functions the translator emits (labels, keys, properties, conversions): one value
/// per row. Any other name may aggregate or multiply rows.
const ROW_FUNCTIONS: [&str; 30] = [
    "abs",
    "bw_float_text",
    "bw_iso",
    "bw_utc",
    "bw_visible",
    "coalesce",
    "floor",
    "isnan",
    "json_array",
    "least",
    "len",
    "length",
    "list_concat",
    "list_extract",
    "list_filter",
    "list_position",
    "list_slice",
    "list_transform",
    "list_value",
    "lower",
    "map",
    "pow",
    "regexp_matches",
    "replace",
    "sqrt",
    "string_split",
    "struct_extract",
    "struct_pack",
    "substring",
    "trim",
];

/// One output row per input row: `e` calls only [`ROW_FUNCTIONS`] (a join's rows then only
/// grow with any one table's rows).
fn is_row_wise(e: &SqlExpr) -> bool {
    match e {
        SqlExpr::Func {
            name,
            distinct,
            args,
            filter,
        } => {
            !distinct
                && filter.is_none()
                && ROW_FUNCTIONS.contains(&name.as_str())
                && args.iter().all(is_row_wise)
        }
        SqlExpr::Bin(_, l, r) => is_row_wise(l) && is_row_wise(r),
        SqlExpr::Not(x)
        | SqlExpr::Neg(x)
        | SqlExpr::IsNull(x, _)
        | SqlExpr::Cast(x, _)
        | SqlExpr::TryCast(x, _)
        | SqlExpr::InKeys(x, _) => is_row_wise(x),
        SqlExpr::In(x, l) => is_row_wise(x) && l.iter().all(is_row_wise),
        SqlExpr::Case {
            operand,
            whens,
            else_,
        } => {
            operand.as_deref().is_none_or(is_row_wise)
                && whens.iter().all(|(w, t)| is_row_wise(w) && is_row_wise(t))
                && else_.as_deref().is_none_or(is_row_wise)
        }
        SqlExpr::Column(..)
        | SqlExpr::Bind(_)
        | SqlExpr::Null
        | SqlExpr::Bool(_)
        | SqlExpr::Text(_)
        | SqlExpr::Star => true,
    }
}

/// No function call anywhere in `e`: an aggregate inside arithmetic or a `CASE` still
/// aggregates every row, so a `LIMIT` must not cut the scan under it.
fn is_aggregate_free(e: &SqlExpr) -> bool {
    match e {
        SqlExpr::Func { .. } => false,
        SqlExpr::Bin(_, l, r) => is_aggregate_free(l) && is_aggregate_free(r),
        SqlExpr::Not(x)
        | SqlExpr::Neg(x)
        | SqlExpr::IsNull(x, _)
        | SqlExpr::Cast(x, _)
        | SqlExpr::TryCast(x, _)
        | SqlExpr::InKeys(x, _) => is_aggregate_free(x),
        SqlExpr::In(x, l) => is_aggregate_free(x) && l.iter().all(is_aggregate_free),
        SqlExpr::Case {
            operand,
            whens,
            else_,
        } => {
            operand.as_deref().is_none_or(is_aggregate_free)
                && whens
                    .iter()
                    .all(|(w, t)| is_aggregate_free(w) && is_aggregate_free(t))
                && else_.as_deref().is_none_or(is_aggregate_free)
        }
        SqlExpr::Column(..)
        | SqlExpr::Bind(_)
        | SqlExpr::Null
        | SqlExpr::Bool(_)
        | SqlExpr::Text(_)
        | SqlExpr::Star => true,
    }
}

/// The integer whose canonical text `text` is (`CAST(n AS VARCHAR)` in DuckDB).
fn canonical_int(text: &str) -> Option<i64> {
    let n: i64 = text.parse().ok()?;
    (n.to_string() == text).then_some(n)
}

impl Planner<'_> {
    fn value(&self, e: &SqlExpr) -> Option<Value> {
        match e {
            SqlExpr::Bind(n) => self.binds.get(n.checked_sub(1)?).cloned(),
            SqlExpr::Bool(b) => Some(Value::Bool(*b)),
            _ => None,
        }
    }

    fn kind(&self, table: &str, column: &str) -> Option<ScalarKind> {
        self.types.get(table)?.get(column).copied()
    }

    /// `f(column)` of a link's normalized stored-end key, `f` only `trim` and `lower`: the
    /// column and the functions, innermost first.
    fn normed<'e>(
        &self,
        e: &'e SqlExpr,
        alias: &str,
        replaced: &BTreeSet<String>,
    ) -> Option<(&'e str, Vec<String>)> {
        let mut functions = vec![];
        let mut x = e;
        while let SqlExpr::Func {
            name,
            distinct: false,
            args,
            filter: None,
        } = x
        {
            if !matches!(name.as_str(), "trim" | "lower") || args.len() != 1 {
                return None;
            }
            functions.push(name.clone());
            x = &args[0];
        }
        functions.reverse();
        let c = self.own(x, alias, replaced)?;
        (!functions.is_empty()).then_some((c, functions))
    }

    /// `column` of `alias` (or unqualified when the reference has no alias), not rewritten.
    fn own<'e>(&self, e: &'e SqlExpr, alias: &str, replaced: &BTreeSet<String>) -> Option<&'e str> {
        match e {
            SqlExpr::Column(t, c)
                if t.as_deref().unwrap_or("") == alias && !replaced.contains(c) =>
            {
                Some(c)
            }
            _ => None,
        }
    }

    /// A number compared with float column `c` exactly as DuckDB compares it. A DOUBLE column
    /// compares in float8 everywhere. A REAL (or a float column of unknown width) compares alike
    /// only with values exact in float4: DuckDB compares a REAL with an integer in float4 and
    /// with a float in float8, Redshift with one value in float8 and with an IN list (also sent
    /// as floats) in float4. A pushed aggregate (no local re-check) takes only such values; a
    /// scan takes any float (see `fits` and `widens`) but an integer only within this rule,
    /// since past 2^24 the warehouse drops rows DuckDB keeps.
    fn float_value(&self, table: &str, c: &str, v: &Value) -> bool {
        let double = self.doubles.get(table).is_some_and(|d| d.contains(c));
        match v {
            Value::Int(i) => double || i.unsigned_abs() <= 1 << 24,
            Value::Float(f) => f.is_finite() && (double || *f as f32 as f64 == *f),
            _ => false,
        }
    }

    /// A predicate a warehouse may match more rows with than DuckDB does, never fewer: a string
    /// equality or `IN` (blank-padded or case-insensitive comparison), and an `IN` list over a
    /// REAL holding a float a float4 does not hold exactly (PostgreSQL casts the list to float4;
    /// a value equal to a row in float8 is exact in float4, so the cast only adds rows). Pushed
    /// as a superset, so never with a `LIMIT`, and never under an aggregate (`exact_preds`).
    fn widens(&self, table: &str, p: &Pred) -> bool {
        match p {
            Pred::Cmp(_, _, v) => matches!(v, Value::Str(_)),
            Pred::In(c, vs) => vs.iter().any(|v| match v {
                Value::Str(_) => true,
                Value::Float(_) => !self.float_value(table, c, v),
                _ => false,
            }),
            // Strings, and the warehouse's own lower and trim.
            Pred::InNorm(..) => true,
            // A prefilter: a superset of the visible rows by construction.
            Pred::AclAny(_) => true,
            Pred::AclExact { .. } | Pred::Null(..) | Pred::NotNan(_) => false,
        }
    }

    /// A value a warehouse compares like DuckDB does against column `c` of `kind`.
    fn fits(&self, table: &str, c: &str, kind: ScalarKind, v: &Value, range: bool) -> bool {
        match (kind, v) {
            (ScalarKind::Integer, Value::Int(_)) => true,
            // Past 2^53 DuckDB compares in float8 (2^63-1 and 2^63 are one value) and a warehouse
            // may compare exactly, dropping rows for good.
            (ScalarKind::Integer, Value::Float(f)) => f.is_finite() && f.abs() < 2f64.powi(53),
            // One float compares in float8 on every engine, and a list of them is at worst a
            // superset (see `widens`); an integer past 2^24 compares narrower (`float_value`).
            (ScalarKind::Float, Value::Float(f)) => f.is_finite(),
            (ScalarKind::Float, v) => self.float_value(table, c, v),
            (ScalarKind::Boolean, Value::Bool(_)) => true,
            // String order depends on the warehouse collation: equality only (see `widens`).
            (ScalarKind::String, Value::Str(_)) => !range,
            _ => false,
        }
    }

    fn pred(&self, table: &str, e: &SqlExpr, alias: &str, rep: &BTreeSet<String>) -> Option<Pred> {
        match e {
            SqlExpr::Bin(op, l, r) => {
                let op = match op {
                    BinOp::Eq => Op::Eq,
                    BinOp::Ne => Op::Ne,
                    BinOp::Lt => Op::Lt,
                    BinOp::Le => Op::Le,
                    BinOp::Gt => Op::Gt,
                    BinOp::Ge => Op::Ge,
                    _ => return None,
                };
                let (c, v, op) = match (self.own(l, alias, rep), self.own(r, alias, rep)) {
                    (Some(c), None) => (c, r, op),
                    (None, Some(c)) => (c, l, op.flip()),
                    _ => return self.entity_anchor(table, op, l, r, alias, rep),
                };
                let v = self.value(v)?;
                let kind = self.kind(table, c)?;
                // `<>` on a string would drop rows a padded or case-insensitive warehouse
                // comparison calls equal: it stays local.
                if op == Op::Ne && kind == ScalarKind::String {
                    return None;
                }
                self.fits(table, c, kind, &v, !matches!(op, Op::Eq | Op::Ne))
                    .then(|| Pred::Cmp(c.to_string(), op, v))
            }
            SqlExpr::IsNull(x, not) => Some(Pred::Null(self.own(x, alias, rep)?.into(), *not)),
            SqlExpr::Not(x) => match x.as_ref() {
                SqlExpr::Func { name, args, .. } if name == "isnan" && args.len() == 1 => {
                    let c = self.own(&args[0], alias, rep)?;
                    (self.kind(table, c)? == ScalarKind::Float).then(|| Pred::NotNan(c.into()))
                }
                _ => None,
            },
            SqlExpr::In(x, items) => {
                if let SqlExpr::Cast(key, ty) = x.as_ref() {
                    if ty == "VARCHAR" {
                        return self.entity_in(table, key, items, alias, rep);
                    }
                }
                if let Some((c, functions)) = self.normed(x, alias, rep) {
                    let values = items
                        .iter()
                        .map(|i| self.value(i).filter(|v| matches!(v, Value::Str(_))))
                        .collect::<Option<Vec<_>>>()?;
                    return (self.kind(table, c)? == ScalarKind::String)
                        .then(|| Pred::InNorm(c.to_string(), functions, values));
                }
                let c = self.own(x, alias, rep)?;
                let kind = self.kind(table, c)?;
                let values = items
                    .iter()
                    .map(|i| {
                        self.value(i)
                            .filter(|v| self.fits(table, c, kind, v, false))
                    })
                    .collect::<Option<Vec<_>>>()?;
                Some(Pred::In(c.to_string(), values))
            }
            SqlExpr::InKeys(x, _) => {
                if let Some((c, functions)) = self.normed(x, alias, rep) {
                    let ok = !self.keys.is_empty()
                        && self.kind(table, c)? == ScalarKind::String
                        && self.keys.iter().all(|v| matches!(v, Value::Str(_)));
                    return ok.then(|| Pred::InNorm(c.to_string(), functions, self.keys.to_vec()));
                }
                let c = self.own(x, alias, rep)?;
                let kind = self.kind(table, c)?;
                let ok = !self.keys.is_empty()
                    && self
                        .keys
                        .iter()
                        .all(|v| self.fits(table, c, kind, v, false));
                ok.then(|| Pred::In(c.to_string(), self.keys.to_vec()))
            }
            _ => None,
        }
    }

    /// `CAST(key AS VARCHAR) = 'text'` (an `entity_id` anchor) as an equality on the key.
    fn entity_anchor(
        &self,
        table: &str,
        op: Op,
        l: &SqlExpr,
        r: &SqlExpr,
        alias: &str,
        rep: &BTreeSet<String>,
    ) -> Option<Pred> {
        if op != Op::Eq {
            return None;
        }
        let (cast, v) = match (l, r) {
            (SqlExpr::Cast(x, ty), v) | (v, SqlExpr::Cast(x, ty)) if ty == "VARCHAR" => (x, v),
            _ => return None,
        };
        let c = self.own(cast, alias, rep)?;
        let Value::Str(text) = self.value(v)? else {
            return None;
        };
        let v = match self.kind(table, c)? {
            ScalarKind::String => Value::Str(text),
            ScalarKind::Integer => Value::Int(canonical_int(&text)?),
            _ => return None,
        };
        Some(Pred::Cmp(c.to_string(), Op::Eq, v))
    }

    /// `CAST(key AS VARCHAR) IN ('text', ...)` (`entity_id IN $ids`) as an IN on the key, as
    /// [`Planner::entity_anchor`] does for one value: a string key gets the strings (a superset,
    /// see `widens`); an integer key the values that are an integer's canonical text, since no
    /// other text equals a cast integer (the rest could only match locally, and do not).
    fn entity_in(
        &self,
        table: &str,
        key: &SqlExpr,
        items: &[SqlExpr],
        alias: &str,
        rep: &BTreeSet<String>,
    ) -> Option<Pred> {
        let c = self.own(key, alias, rep)?;
        let texts = items
            .iter()
            .map(|i| match self.value(i)? {
                Value::Str(t) => Some(t),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        let values = match self.kind(table, c)? {
            ScalarKind::String => texts.into_iter().map(Value::Str).collect(),
            ScalarKind::Integer => texts
                .iter()
                .filter_map(|t| canonical_int(t))
                .map(Value::Int)
                .collect(),
            _ => return None,
        };
        Some(Pred::In(c.to_string(), values))
    }

    fn new_scan(&mut self, table: &str) -> usize {
        self.scans.push(Scan {
            table: table.to_string(),
            temp: format!("bw_scan_{}", self.scans.len()),
            columns: vec![],
            preds: vec![],
            limit: None,
            joins: vec![],
            aggregate: None,
            join: None,
            probe: None,
            visible: None,
        });
        self.scans.len() - 1
    }

    /// The scan's pushed filter is exact (no superset: nothing re-checks it once the aggregate
    /// is pushed) and fits one statement. Strings are out (a warehouse may call more strings
    /// equal); an integer column compares only with integers (a float literal compares as
    /// NUMERIC on Redshift, as DOUBLE in DuckDB); a float column as in [`Planner::float_value`].
    fn exact_preds(&self, table: &str, exact: &BTreeSet<String>, preds: &[Pred]) -> bool {
        let fits = |c: &str, v: &Value| match (self.kind(table, c), v) {
            (Some(ScalarKind::Integer), Value::Int(_))
            | (Some(ScalarKind::Boolean), Value::Bool(_)) => true,
            (Some(ScalarKind::Float), v) => self.float_value(table, c, v),
            _ => false,
        };
        preds.iter().all(|p| match p {
            Pred::Cmp(c, _, v) => exact.contains(c) && fits(c, v),
            Pred::In(c, vs) => {
                exact.contains(c)
                    && !vs.is_empty()
                    && vs.len() <= AGG_IN_MAX
                    && vs.iter().all(|v| fits(c, v))
            }
            // A warehouse's lower and trim are not DuckDB's: never under an aggregate.
            Pred::InNorm(..) | Pred::AclAny(_) => false,
            Pred::AclExact { .. } => true,
            Pred::Null(c, _) | Pred::NotNan(c) => exact.contains(c),
        })
    }

    /// Turns `s`, an aggregate over the one scanned reference `alias` whose filter went whole
    /// to scan `scan`, into a projection of the scan's grouped rows. Leaves `s` unchanged when
    /// any part of it is not exactly computable by the warehouse.
    fn aggregate(&mut self, s: &mut Select, scan: usize, alias: &str, replaced: &BTreeSet<String>) {
        let table = self.scans[scan].table.clone();
        let all = self.exact;
        let Some(exact) = all.get(&table) else {
            return;
        };
        if alias.is_empty()
            || s.having.is_some()
            || !self.exact_preds(&table, exact, &self.scans[scan].preds)
        {
            return;
        }
        // A column of the table that the warehouse reads like DuckDB, of one of `kinds`.
        let column = |e: &SqlExpr, kinds: &[ScalarKind]| match e {
            SqlExpr::Column(Some(t), c)
                if t == alias
                    && !replaced.contains(c)
                    && exact.contains(c)
                    && self.kind(&table, c).is_some_and(|k| kinds.contains(&k)) =>
            {
                Some(c.clone())
            }
            _ => None,
        };
        // String keys group, and strings compare, by the warehouse's collation: not pushed.
        let mut groups = vec![];
        for g in &s.group_by {
            let Some(c) = column(g, &[ScalarKind::Integer, ScalarKind::Boolean]) else {
                return;
            };
            if !groups.contains(&c) {
                groups.push(c);
            }
        }
        let mut rw = Rewrite {
            alias,
            groups: &groups,
            aggs: vec![],
            column: &column,
        };
        let mut items = s.items.clone();
        let mut order = s.order.clone();
        let ok = items.iter_mut().all(|i| match i {
            SelectItem::Expr(e, _) => rw.expr(e),
            SelectItem::Star(_) => false,
        }) && order.iter_mut().all(|(e, _)| rw.expr(e));
        if !ok || rw.aggs.is_empty() {
            return;
        }
        let aggs = rw.aggs;
        s.items = items;
        s.order = order;
        s.where_ = None;
        s.group_by.clear();
        if let Some(from) = &mut s.from {
            if self.wrappers.contains_key(&from.name) {
                self.unused.push(std::mem::replace(
                    &mut from.name,
                    format!("{PLACEHOLDER}{scan}"),
                ));
            }
        }
        let sc = &mut self.scans[scan];
        sc.limit = None;
        sc.aggregate = Some(Aggregate { groups, aggs });
    }

    /// Turns `s`, an aggregate over an inner join of `targets` (every reference it reads) whose
    /// conditions are `pool`, into a re-aggregation of one scan: the warehouse joins the tables,
    /// filters, and groups by every column the statement reads outside its aggregates, computing
    /// partial counts, sums, minimums and maximums. The local statement keeps every condition
    /// the warehouse may evaluate differently (over the grouped columns, which are exact: a
    /// string column also groups by its `md5`), and sums, re-counts or re-takes the partials.
    /// `false` (and `s` unchanged) when any part of it cannot be computed so.
    fn joined(&mut self, s: &mut Select, targets: &[Target], pool: &[SqlExpr]) -> bool {
        use ScalarKind::{Boolean, Integer, String as Str};
        let mut parts: HashMap<&str, usize> = HashMap::new();
        for (p, t) in targets.iter().enumerate() {
            if parts.insert(t.1.as_str(), p).is_some() {
                return false;
            }
        }
        let tables: Vec<String> = targets
            .iter()
            .map(|t| self.scans[t.0].table.clone())
            .collect();
        let all = self.exact;
        let Some(exact) = tables
            .iter()
            .map(|t| all.get(t))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        let col = |e: &SqlExpr| -> Option<(usize, String)> {
            let SqlExpr::Column(Some(a), c) = e else {
                return None;
            };
            let p = *parts.get(a.as_str())?;
            (!targets[p].2.contains(c) && exact[p].contains(c)).then(|| (p, c.clone()))
        };
        let kind = |(p, c): &(usize, String)| self.kind(&tables[*p], c);
        let writable = |v: &Value| match v {
            Value::Str(s) => !s.chars().any(|c| c == '\\' || c.is_control()),
            _ => true,
        };
        let qualify = |p: usize, pred: Pred| match pred {
            Pred::Cmp(c, op, v) => Pred::Cmp(part_column(p, &c), op, v),
            Pred::In(c, v) => Pred::In(part_column(p, &c), v),
            Pred::InNorm(c, f, v) => Pred::InNorm(part_column(p, &c), f, v),
            Pred::Null(c, n) => Pred::Null(part_column(p, &c), n),
            Pred::NotNan(c) => Pred::NotNan(part_column(p, &c)),
            Pred::AclAny(t) => Pred::AclAny(t),
            Pred::AclExact {
                column,
                principals,
                grants,
            } => Pred::AclExact {
                column: part_column(p, &column),
                principals,
                grants,
            },
        };
        let mut on = vec![];
        let mut preds = vec![];
        let mut local = vec![];
        let mut links: Vec<(usize, usize)> = vec![];
        for c in pool {
            if let SqlExpr::Bin(BinOp::Eq, l, r) = c {
                if let (Some(a), Some(b)) = (col(l), col(r)) {
                    let k = (kind(&a), kind(&b));
                    if a.0 != b.0 && k.0 == k.1 && matches!(k.0, Some(Integer | Boolean | Str)) {
                        // A string equality may hold for more pairs in the warehouse (padding,
                        // case): the local statement checks it again over the grouped columns.
                        if k.0 == Some(Str) {
                            local.push(c.clone());
                        }
                        links.push((a.0, b.0));
                        on.push((part_column(a.0, &a.1), part_column(b.0, &b.1)));
                        continue;
                    }
                }
            }
            let mut exactly = false;
            for (p, t) in targets.iter().enumerate() {
                let Some(pred) = self.pred(&tables[p], c, &t.1, &t.2) else {
                    continue;
                };
                let column = match &pred {
                    Pred::Cmp(c, ..)
                    | Pred::In(c, _)
                    | Pred::InNorm(c, ..)
                    | Pred::Null(c, _)
                    | Pred::NotNan(c) => c,
                    Pred::AclAny(_) | Pred::AclExact { .. } => break,
                };
                let values: &[Value] = match &pred {
                    Pred::Cmp(_, _, v) => std::slice::from_ref(v),
                    Pred::In(_, v) | Pred::InNorm(_, _, v) => v,
                    _ => &[],
                };
                let fits = exact[p].contains(column)
                    && values.len() <= AGG_IN_MAX
                    && values.iter().all(writable)
                    && !matches!(&pred, Pred::In(_, v) | Pred::InNorm(_, _, v) if v.is_empty());
                if !fits {
                    break;
                }
                if self.widens(&tables[p], &pred) {
                    preds.push(qualify(p, pred));
                } else if self.exact_preds(&tables[p], exact[p], std::slice::from_ref(&pred)) {
                    preds.push(qualify(p, pred));
                    exactly = true;
                }
                break;
            }
            if !exactly {
                local.push(c.clone());
            }
        }
        // Every table joins the others: no cross product goes to the warehouse.
        let mut reached = vec![false; targets.len()];
        reached[0] = true;
        let mut grew = true;
        while grew {
            grew = false;
            for &(a, b) in &links {
                if reached[a] != reached[b] {
                    reached[a] = true;
                    reached[b] = true;
                    grew = true;
                }
            }
        }
        if reached.contains(&false) {
            return false;
        }
        let alias = targets[0].1.clone();
        let mut rw = Regroup {
            alias: &alias,
            col: &col,
            kind: &kind,
            decimals: &|(p, c): &(usize, String)| {
                self.decimals
                    .get(&tables[*p])
                    .and_then(|d| d.get(c))
                    .copied()
            },
            groups: vec![],
            aggs: vec![],
            aggregated: false,
        };
        let mut items = s.items.clone();
        let mut order = s.order.clone();
        let mut group_by = s.group_by.clone();
        let mut having = s.having.clone();
        let ok = items.iter_mut().all(|i| match i {
            SelectItem::Expr(e, _) => rw.expr(e),
            SelectItem::Star(_) => false,
        }) && order.iter_mut().all(|(e, _)| rw.expr(e))
            && group_by.iter_mut().all(|e| rw.row(e))
            && having.iter_mut().all(|e| rw.expr(e))
            && local.iter_mut().all(|e| rw.row(e));
        if !ok || !(rw.aggregated || !s.group_by.is_empty()) {
            return false;
        }
        let (groups, aggs) = (rw.groups, rw.aggs);
        let hashed = groups
            .iter()
            .filter(|g| kind(g) == Some(Str))
            .map(|(p, c)| part_column(*p, c))
            .collect();
        // Each part's exact ACL filter (its reference is unfiltered only because of it).
        for (p, t) in targets.iter().enumerate() {
            for pred in &self.scans[t.0].preds {
                if matches!(pred, Pred::AclExact { .. }) {
                    preds.push(qualify(p, pred.clone()));
                }
            }
        }
        let j = self.new_scan(&tables[0]);
        let sc = &mut self.scans[j];
        sc.preds = preds;
        sc.join = Some(Joined {
            tables,
            on,
            hashed,
            remotes: vec![],
        });
        sc.aggregate = Some(Aggregate {
            groups: groups.iter().map(|(p, c)| part_column(*p, c)).collect(),
            aggs,
        });
        for t in targets {
            self.dropped.insert(t.0);
        }
        for r in refs(s) {
            if self.wrappers.contains_key(&r.name) {
                self.unused.push(r.name.clone());
            }
        }
        s.from = Some(TableRef {
            name: format!("{PLACEHOLDER}{j}"),
            alias,
            at_version: None,
        });
        s.joins.clear();
        s.items = items;
        s.order = order;
        s.group_by = group_by;
        s.having = having;
        s.where_ = local
            .into_iter()
            .reduce(|a, b| SqlExpr::Bin(BinOp::And, Box::new(a), Box::new(b)));
        true
    }

    /// `body`: `s` is the statement's own (the rows it returns are the statement's).
    fn select(&mut self, s: &mut Select, cte: Option<&str>, body: bool) {
        let mut pool = vec![];
        if let Some(w) = &s.where_ {
            conjuncts(w, &mut pool);
        }
        let where_count = pool.len();
        for j in &s.joins {
            if matches!(j.kind, JoinKind::Inner) {
                conjuncts(&j.on, &mut pool);
            }
        }
        let own_scan = cte.and_then(|n| self.wrappers.get(n)).map(|w| w.scan);
        let single = s.joins.is_empty();
        let plain = !s.distinct
            && s.group_by.is_empty()
            && s.having.is_none()
            && s.order.is_empty()
            && s.items.iter().all(|i| match i {
                SelectItem::Expr(e, _) => is_aggregate_free(e),
                SelectItem::Star(r) => r.is_empty(),
            });
        let limit = match (&s.limit, &s.offset) {
            (Some(l), o) => {
                let n = |e: &SqlExpr| match self.value(e)? {
                    Value::Int(n) if n >= 0 => Some(n as u64),
                    _ => None,
                };
                match o {
                    None => n(l),
                    Some(o) => n(l).zip(n(o)).map(|(l, o)| l.saturating_add(o)),
                }
            }
            _ => None,
        };
        let left_on: Vec<Option<SqlExpr>> = std::iter::once(None)
            .take(s.from.is_some() as usize)
            .chain(s.joins.iter().filter_map(|j| match (&j.kind, &j.right) {
                (JoinKind::Left, JoinSource::Table(_)) => Some(Some(j.on.clone())),
                (JoinKind::Inner, JoinSource::Table(_)) => Some(None),
                _ => None,
            }))
            .collect();
        let all_refs = refs(s).len();
        let mut targets: Vec<Target> = vec![];
        for (r, left) in refs(s).into_iter().zip(left_on) {
            let (scan, replaced, filtered) = if self.tables.contains(&r.name) {
                let scan = own_scan.unwrap_or_else(|| self.new_scan(&r.name));
                r.name = format!("{PLACEHOLDER}{scan}");
                (scan, BTreeSet::new(), false)
            } else if let Some(w) = self.wrappers.get(&r.name) {
                (w.scan, w.replaced.clone(), w.filtered)
            } else {
                continue;
            };
            targets.push((scan, r.alias.clone(), replaced, filtered, left));
        }
        let mut pushed_where = 0;
        for (scan, alias, replaced, filtered, left) in &targets {
            let table = self.scans[*scan].table.clone();
            let mut local = vec![];
            let candidates: &[SqlExpr] = match left {
                Some(on) => {
                    conjuncts(on, &mut local);
                    &local
                }
                None => &pool,
            };
            let mut preds = vec![];
            for (i, c) in candidates.iter().enumerate() {
                if let Some(p) = self.pred(&table, c, alias, replaced) {
                    preds.push(p);
                    if left.is_none() && i < where_count {
                        pushed_where += 1;
                    }
                }
            }
            let exact = !preds.iter().any(|p| self.widens(&table, p));
            self.scans[*scan].preds.extend(preds);
            if single && plain && exact && !filtered && left.is_none() && own_scan.is_none() {
                if let Some(n) = limit {
                    self.scans[*scan].limit = Some(n);
                }
            }
        }
        // A LIMIT is pushed only when every WHERE conjunct went with it.
        if pushed_where < where_count {
            for (scan, ..) in &targets {
                self.scans[*scan].limit = None;
            }
        }
        // An inner join with a relation that has no rows has none either: its scans read
        // nothing (a label the reader may not see, joined to its link table).
        let empty = s.from.iter().any(|f| self.empty.contains(&f.name))
            || s.joins.iter().any(|j| {
                matches!((&j.kind, &j.right), (JoinKind::Inner, JoinSource::Table(t)) if self.empty.contains(&t.name))
            });
        if empty {
            for t in &targets {
                self.scans[t.0].limit = Some(0);
            }
            return;
        }
        // A plain LIMIT over an inner join of warehouse tables (an edge sample): the first
        // table's scan fetches a first batch, the others only its partners (semi-joins). The
        // result rows only grow with the batch, so the loader stops at the first batch that
        // joins to the whole LIMIT, and otherwise fetches again, larger, then whole.
        if let Some(n) = limit.filter(|n| *n > 0) {
            let inner = s
                .joins
                .iter()
                .all(|j| matches!((&j.kind, &j.right), (JoinKind::Inner, JoinSource::Table(_))));
            let row_wise = !s.distinct
                && s.group_by.is_empty()
                && s.having.is_none()
                && s.order.is_empty()
                && s.items.iter().all(|i| match i {
                    SelectItem::Expr(e, _) => is_row_wise(e),
                    SelectItem::Star(r) => r.is_empty(),
                })
                && s.where_.as_ref().is_none_or(is_row_wise)
                && s.joins.iter().all(|j| is_row_wise(&j.on));
            if body
                && row_wise
                && inner
                && s.offset.is_none()
                && targets.len() >= 2
                && all_refs == targets.len()
                && own_scan.is_none()
                && self.keys.is_empty()
                && self.scans[targets[0].0].limit.is_none()
            {
                let driver = &mut self.scans[targets[0].0];
                driver.limit = Some(n.min(PROBE_MAX));
                driver.probe = Some(n);
            }
        }
        // An aggregate over an inner join of unfiltered references, all of them warehouse
        // tables: the warehouse joins and pre-aggregates, the local statement re-aggregates.
        if targets.len() >= 2
            && all_refs == targets.len()
            && own_scan.is_none()
            && self.keys.is_empty()
            && targets
                .iter()
                .all(|t| !t.3 && t.4.is_none() && !t.1.is_empty())
            && s.joins
                .iter()
                .all(|j| matches!((&j.kind, &j.right), (JoinKind::Inner, JoinSource::Table(_))))
            && self.joined(s, &targets, &pool)
        {
            return;
        }
        // An aggregate over one unfiltered reference whose whole WHERE went to its scan (not a
        // hybrid fragment: its key lists are batched).
        if let [(scan, alias, replaced, false, None)] = targets.as_slice() {
            if single && own_scan.is_none() && pushed_where == where_count && self.keys.is_empty() {
                let (scan, alias, replaced) = (*scan, alias.clone(), replaced.clone());
                self.aggregate(s, scan, &alias, &replaced);
            }
        }
        // Equality joins between two scanned references: the rows of an inner reference
        // restrict the other side (an inner one through WHERE or an inner ON, a left-joined one
        // through its own ON).
        let column =
            |e: &SqlExpr, t: &(usize, String, BTreeSet<String>, bool, Option<SqlExpr>)| match e {
                SqlExpr::Column(a, c) if a.as_deref().unwrap_or("") == t.1 && !t.2.contains(c) => {
                    Some(c.clone())
                }
                _ => None,
            };
        let mut edges = vec![];
        for (j, tj) in targets.iter().enumerate() {
            let mut on = vec![];
            let conds: &[SqlExpr] = match &tj.4 {
                Some(e) => {
                    conjuncts(e, &mut on);
                    &on
                }
                None => &pool,
            };
            for c in conds {
                let SqlExpr::Bin(BinOp::Eq, l, r) = c else {
                    continue;
                };
                for (i, ti) in targets.iter().enumerate() {
                    if i == j || ti.4.is_some() {
                        continue;
                    }
                    for (x, y) in [(l, r), (r, l)] {
                        if let (Some(cj), Some(ci)) = (column(x, tj), column(y, ti)) {
                            edges.push((tj.0, cj, ti.0, ci));
                        }
                    }
                }
            }
        }
        for (j, cj, i, ci) in edges {
            let e = (cj, i, ci);
            if j != i && !self.scans[j].joins.contains(&e) {
                self.scans[j].joins.push(e);
            }
        }
    }
}

/// Replaces the pushable aggregates of an expression by the scan's columns; `false` when the
/// expression needs anything else of the table's rows.
struct Rewrite<'r> {
    alias: &'r str,
    groups: &'r [String],
    aggs: Vec<Agg>,
    column: &'r dyn Fn(&SqlExpr, &[ScalarKind]) -> Option<String>,
}

impl Rewrite<'_> {
    fn slot(&mut self, a: Agg) -> SqlExpr {
        let i = match self.aggs.iter().position(|x| *x == a) {
            Some(i) => i,
            None => {
                self.aggs.push(a);
                self.aggs.len() - 1
            }
        };
        SqlExpr::Column(Some(self.alias.to_string()), agg_column(i))
    }

    /// The aggregate `name(distinct args)` as a column of the grouped rows, when the warehouse
    /// computes it exactly as DuckDB.
    fn pushed(&mut self, name: &str, distinct: bool, args: &[SqlExpr]) -> Option<SqlExpr> {
        use ScalarKind::{Boolean, Float, Integer, String as Str};
        let agg = |func, column| Agg {
            func,
            distinct,
            column,
        };
        Some(match (name, args) {
            ("count", [SqlExpr::Star]) if !distinct => self.slot(agg(AggFn::Count, None)),
            // NULL-ness does not depend on the collation; distinctness of strings and floats
            // (case, trailing blanks, -0.0, NaN) may.
            ("count", [x]) => {
                let kinds: &[ScalarKind] = if distinct {
                    &[Integer, Boolean]
                } else {
                    &[Integer, Float, Boolean, Str]
                };
                let c = (self.column)(x, kinds)?;
                self.slot(agg(AggFn::Count, Some(c)))
            }
            // A float sum depends on the order of the additions: only integers.
            ("sum", [x]) => {
                let c = (self.column)(x, &[Integer])?;
                self.slot(agg(AggFn::Sum, Some(c)))
            }
            // DuckDB's avg of an integer is its exact sum over its count, as a DOUBLE (a
            // warehouse's own avg may truncate to an integer).
            ("avg", [x]) => {
                let c = (self.column)(x, &[Integer])?;
                let sum = self.slot(agg(AggFn::Sum, Some(c.clone())));
                let n = self.slot(agg(AggFn::Count, Some(c)));
                let double = |e| SqlExpr::Cast(Box::new(e), "DOUBLE".into());
                SqlExpr::Bin(BinOp::Div, Box::new(double(sum)), Box::new(double(n)))
            }
            // String order is the warehouse's collation: only numbers.
            ("min" | "max", [x]) => {
                let c = (self.column)(x, &[Integer, Float])?;
                let f = if name == "min" {
                    AggFn::Min
                } else {
                    AggFn::Max
                };
                self.slot(Agg {
                    func: f,
                    distinct: false,
                    column: Some(c),
                })
            }
            _ => return None,
        })
    }

    fn expr(&mut self, e: &mut SqlExpr) -> bool {
        match e {
            SqlExpr::Func {
                name,
                distinct,
                args,
                filter,
            } => {
                if matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
                    if filter.is_some() {
                        return false;
                    }
                    match self.pushed(name, *distinct, args) {
                        Some(x) => {
                            *e = x;
                            true
                        }
                        None => false,
                    }
                } else {
                    !OTHER_AGGREGATES.contains(&name.as_str())
                        && filter.is_none()
                        && !*distinct
                        && args.iter_mut().all(|a| self.expr(a))
                }
            }
            // Over grouped rows, only a group column of the table is still there.
            SqlExpr::Column(Some(t), c) if t == self.alias => self.groups.contains(c),
            SqlExpr::Column(..)
            | SqlExpr::Bind(_)
            | SqlExpr::Null
            | SqlExpr::Bool(_)
            | SqlExpr::Text(_)
            | SqlExpr::Star => true,
            SqlExpr::Bin(_, l, r) => self.expr(l) && self.expr(r),
            SqlExpr::Not(x)
            | SqlExpr::Neg(x)
            | SqlExpr::IsNull(x, _)
            | SqlExpr::Cast(x, _)
            | SqlExpr::TryCast(x, _) => self.expr(x),
            SqlExpr::In(x, l) => self.expr(x) && l.iter_mut().all(|i| self.expr(i)),
            SqlExpr::InKeys(..) => false,
            SqlExpr::Case {
                operand,
                whens,
                else_,
            } => {
                operand.as_deref_mut().is_none_or(|o| self.expr(o))
                    && whens.iter_mut().all(|(w, t)| self.expr(w) && self.expr(t))
                    && else_.as_deref_mut().is_none_or(|x| self.expr(x))
            }
        }
    }
}

/// Rewrites a statement over a join into one over the grouped rows of a joined scan: a column
/// becomes a group column, a count, sum, average, minimum or maximum a re-aggregation of the
/// warehouse's partials, and a `DISTINCT` aggregate stays as it is over group columns.
struct Regroup<'r> {
    alias: &'r str,
    col: &'r dyn Fn(&SqlExpr) -> Option<(usize, String)>,
    kind: &'r dyn Fn(&(usize, String)) -> Option<ScalarKind>,
    decimals: &'r dyn Fn(&(usize, String)) -> Option<u32>,
    groups: Vec<(usize, String)>,
    aggs: Vec<Agg>,
    /// An aggregate was seen.
    aggregated: bool,
}

impl Regroup<'_> {
    fn column(&self, name: String) -> SqlExpr {
        SqlExpr::Column(Some(self.alias.to_string()), name)
    }

    /// A column the grouped rows carry exactly: integers, booleans and strings.
    fn group(&mut self, e: &SqlExpr) -> Option<SqlExpr> {
        let c = (self.col)(e)?;
        if !matches!(
            (self.kind)(&c),
            Some(ScalarKind::Integer | ScalarKind::Boolean | ScalarKind::String)
        ) {
            return None;
        }
        let i = match self.groups.iter().position(|g| *g == c) {
            Some(i) => i,
            None => {
                self.groups.push(c);
                self.groups.len() - 1
            }
        };
        Some(self.column(group_column(i)))
    }

    fn partial(&mut self, func: AggFn, column: Option<(usize, String)>) -> SqlExpr {
        let a = Agg {
            func,
            distinct: false,
            column: column.map(|(p, c)| part_column(p, &c)),
        };
        let i = match self.aggs.iter().position(|x| *x == a) {
            Some(i) => i,
            None => {
                self.aggs.push(a);
                self.aggs.len() - 1
            }
        };
        self.column(agg_column(i))
    }

    /// The re-aggregation of a non-`DISTINCT` aggregate over the warehouse's partials.
    fn reaggregate(&mut self, name: &str, args: &[SqlExpr]) -> Option<SqlExpr> {
        use ScalarKind::{Float, Integer};
        let f = |name: &str, x: SqlExpr| SqlExpr::Func {
            name: name.into(),
            distinct: false,
            args: vec![x],
            filter: None,
        };
        // Counts add up, as a BIGINT (no group: no row, a count of 0).
        let bigint = |x: SqlExpr| SqlExpr::Cast(Box::new(x), "BIGINT".into());
        let count = |x: SqlExpr| {
            let zero = bigint(SqlExpr::Text("0".into()));
            crate::translate::call("coalesce", vec![bigint(f("sum", x)), zero])
        };
        Some(match (name, args) {
            ("count", [SqlExpr::Star]) => count(self.partial(AggFn::Count, None)),
            // NULL-ness does not depend on the collation.
            ("count", [x]) => {
                let c = (self.col)(x)?;
                count(self.partial(AggFn::Count, Some(c)))
            }
            ("sum", [x]) => {
                let c = (self.col)(x)?;
                let func = match (self.kind)(&c)? {
                    Integer => AggFn::Sum,
                    // A decimal adds up exactly in any order; a double does not.
                    Float => AggFn::SumScaled((self.decimals)(&c)?),
                    _ => return None,
                };
                f("sum", self.partial(func, Some(c)))
            }
            ("avg", [x]) => {
                let c = (self.col)(x)?;
                if (self.kind)(&c)? != Integer {
                    return None;
                }
                let sum = f("sum", self.partial(AggFn::Sum, Some(c.clone())));
                let n = f("sum", self.partial(AggFn::Count, Some(c)));
                let double = |e| SqlExpr::Cast(Box::new(e), "DOUBLE".into());
                SqlExpr::Bin(BinOp::Div, Box::new(double(sum)), Box::new(double(n)))
            }
            ("min" | "max", [x]) => {
                let c = (self.col)(x)?;
                if !matches!((self.kind)(&c)?, Integer | Float) {
                    return None;
                }
                let func = if name == "min" {
                    AggFn::Min
                } else {
                    AggFn::Max
                };
                f(name, self.partial(func, Some(c)))
            }
            _ => return None,
        })
    }

    /// An expression evaluated per row (a condition, a group key): only group columns.
    fn row(&mut self, e: &mut SqlExpr) -> bool {
        self.walk(e, false)
    }

    /// An expression of the `SELECT` list, `ORDER BY` or `HAVING`: aggregates allowed.
    fn expr(&mut self, e: &mut SqlExpr) -> bool {
        self.walk(e, true)
    }

    fn walk(&mut self, e: &mut SqlExpr, aggregates: bool) -> bool {
        match e {
            SqlExpr::Func {
                name,
                distinct,
                args,
                filter,
            } => {
                if filter.is_some() {
                    return false;
                }
                let is_agg = matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max");
                if is_agg && !*distinct {
                    if !aggregates {
                        return false;
                    }
                    self.aggregated = true;
                    match self.reaggregate(&name.clone(), args) {
                        Some(x) => {
                            *e = x;
                            true
                        }
                        None => false,
                    }
                } else if is_agg {
                    // DISTINCT over group columns: as many groups as distinct values.
                    if !aggregates {
                        return false;
                    }
                    self.aggregated = true;
                    args.iter_mut().all(|a| match self.group(a) {
                        Some(g) => {
                            *a = g;
                            true
                        }
                        None => false,
                    })
                } else {
                    !OTHER_AGGREGATES.contains(&name.as_str())
                        && !matches!(name.as_str(), "stdev" | "stddev_samp" | "stddev_pop")
                        && !*distinct
                        && args.iter_mut().all(|a| self.walk(a, aggregates))
                }
            }
            // An output name (`ORDER BY "c0"`): unchanged over the grouped rows.
            SqlExpr::Column(None, _) => aggregates,
            SqlExpr::Column(..) => match self.group(e) {
                Some(g) => {
                    *e = g;
                    true
                }
                None => false,
            },
            SqlExpr::Bind(_) | SqlExpr::Null | SqlExpr::Bool(_) | SqlExpr::Text(_) => true,
            SqlExpr::Star => false,
            SqlExpr::Bin(_, l, r) => self.walk(l, aggregates) && self.walk(r, aggregates),
            SqlExpr::Not(x)
            | SqlExpr::Neg(x)
            | SqlExpr::IsNull(x, _)
            | SqlExpr::Cast(x, _)
            | SqlExpr::TryCast(x, _) => self.walk(x, aggregates),
            SqlExpr::In(x, l) => {
                self.walk(x, aggregates) && l.iter_mut().all(|i| self.walk(i, aggregates))
            }
            SqlExpr::InKeys(..) => false,
            SqlExpr::Case {
                operand,
                whens,
                else_,
            } => {
                operand
                    .as_deref_mut()
                    .is_none_or(|o| self.walk(o, aggregates))
                    && whens
                        .iter_mut()
                        .all(|(w, t)| self.walk(w, aggregates) && self.walk(t, aggregates))
                    && else_
                        .as_deref_mut()
                        .is_none_or(|x| self.walk(x, aggregates))
            }
        }
    }
}

/// Calls `f` on every bind number in `e`.
fn binds_in(e: &mut SqlExpr, f: &mut dyn FnMut(&mut usize)) {
    match e {
        SqlExpr::Bind(n) => f(n),
        SqlExpr::Column(..)
        | SqlExpr::Null
        | SqlExpr::Bool(_)
        | SqlExpr::Text(_)
        | SqlExpr::Star => {}
        SqlExpr::Bin(_, l, r) => {
            binds_in(l, f);
            binds_in(r, f);
        }
        SqlExpr::Not(x)
        | SqlExpr::Neg(x)
        | SqlExpr::IsNull(x, _)
        | SqlExpr::Cast(x, _)
        | SqlExpr::TryCast(x, _)
        | SqlExpr::InKeys(x, _) => binds_in(x, f),
        SqlExpr::In(x, l) => {
            binds_in(x, f);
            l.iter_mut().for_each(|i| binds_in(i, f));
        }
        SqlExpr::Func { args, filter, .. } => {
            args.iter_mut().for_each(|a| binds_in(a, f));
            if let Some(x) = filter {
                binds_in(x, f);
            }
        }
        SqlExpr::Case {
            operand,
            whens,
            else_,
        } => {
            for x in operand.iter_mut().chain(else_.iter_mut()) {
                binds_in(x, f);
            }
            for (w, t) in whens {
                binds_in(w, f);
                binds_in(t, f);
            }
        }
    }
}

fn select_binds(s: &mut Select, f: &mut dyn FnMut(&mut usize)) {
    for i in &mut s.items {
        match i {
            SelectItem::Expr(e, _) => binds_in(e, f),
            SelectItem::Star(r) => r.iter_mut().for_each(|(e, _)| binds_in(e, f)),
        }
    }
    for j in &mut s.joins {
        binds_in(&mut j.on, f);
        if let JoinSource::Sub(sub, _) = &mut j.right {
            select_binds(sub, f);
        }
    }
    let order = s.order.iter_mut().map(|(e, _)| e);
    for e in s
        .where_
        .iter_mut()
        .chain(&mut s.group_by)
        .chain(s.having.iter_mut())
        .chain(order)
        .chain(s.limit.iter_mut())
        .chain(s.offset.iter_mut())
    {
        binds_in(e, f);
    }
}

/// Renumbers the binds `q` still reads to `1..=n` and returns their values: an aggregate the
/// warehouse computes drops its `WHERE` from the local statement, and DuckDB refuses a
/// parameter no `$n` reads.
pub(crate) fn compact_binds(q: &mut SqlQuery, binds: &[Value]) -> Vec<Value> {
    let mut each = |f: &mut dyn FnMut(&mut usize)| {
        for (_, selects) in &mut q.with {
            selects.iter_mut().for_each(|s| select_binds(s, f));
        }
        select_binds(&mut q.body, f);
        q.unions.iter_mut().for_each(|(_, s)| select_binds(s, f));
    };
    let mut used = BTreeSet::new();
    each(&mut |n| {
        used.insert(*n);
    });
    let new: BTreeMap<usize, usize> = used.iter().enumerate().map(|(i, n)| (*n, i + 1)).collect();
    each(&mut |n| *n = new[n]);
    used.iter().map(|n| binds[n - 1].clone()).collect()
}

/// Columns the mapping reads from `table`, in a stable order.
fn mapped_columns(m: &VirtualMapping, table: &str) -> Vec<String> {
    let mut cols = BTreeSet::new();
    for n in m.nodes.iter().filter(|n| n.table == table) {
        cols.extend(n.key.iter().chain(n.properties.values()).cloned());
        if let Some(a) = &n.acl {
            cols.extend(a.columns().cloned());
        }
    }
    for e in m.edges.iter().filter(|e| e.table == table) {
        cols.extend(
            e.key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .cloned()
                .chain(
                    e.properties
                        .values()
                        .filter_map(|c| crate::mapping::source_column(c).map(str::to_string)),
                ),
        );
    }
    cols.into_iter().collect()
}

/// Rewrites every reference to a table of `tables` in `q` and returns the scans that fill them.
/// `keys` are the values of a hybrid fragment's key table.
/// `exact`: per table, the columns an aggregate may be pushed over (empty: none is pushed);
/// `doubles`: the float columns known to be double precision (any other is taken as REAL).
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan(
    q: &mut SqlQuery,
    m: &VirtualMapping,
    tables: &BTreeSet<String>,
    types: &ColumnTypes,
    exact: &BTreeMap<String, BTreeSet<String>>,
    arrays: &BTreeMap<String, BTreeSet<String>>,
    doubles: &BTreeMap<String, BTreeSet<String>>,
    decimals: &BTreeMap<String, BTreeMap<String, u32>>,
    binds: &[Value],
    keys: &[Value],
    visibility: Option<&ReadVisibility>,
) -> Vec<Scan> {
    let mut used: BTreeMap<String, usize> = BTreeMap::new();
    each_select(q, &mut |s, _| {
        for r in refs(s) {
            *used.entry(r.name.clone()).or_default() += 1;
        }
    });
    let mut p = Planner {
        tables,
        types,
        exact,
        doubles,
        decimals,
        binds,
        keys,
        scans: vec![],
        wrappers: HashMap::new(),
        unused: vec![],
        dropped: BTreeSet::new(),
        empty: q
            .with
            .iter()
            .filter(|(_, s)| matches!(s.as_slice(), [one] if matches!(one.where_, Some(SqlExpr::Bool(false)))))
            .map(|(n, _)| n.clone())
            .collect(),
    };
    for (name, selects) in &q.with {
        let [s] = selects.as_slice() else { continue };
        let Some(from) = &s.from else { continue };
        let replaced = match s.items.as_slice() {
            [SelectItem::Star(r)] => r.iter().map(|(_, c)| c.clone()).collect(),
            _ => continue,
        };
        let wraps = tables.contains(&from.name)
            && s.joins.is_empty()
            && s.group_by.is_empty()
            && s.limit.is_none()
            && used.get(name) == Some(&1);
        if wraps {
            let scan = p.new_scan(&from.name);
            let mut filtered = s.where_.is_some();
            // The ACL filter (`bw_visible`) narrows the fetch too: exactly when it can be
            // written so (the reference then counts as unfiltered: aggregates and a LIMIT go
            // to the warehouse), else as a superset prefilter.
            if let (Some(v), Some(SqlExpr::Func { name, args, .. })) = (visibility, &s.where_) {
                if name == "bw_visible" {
                    let none = BTreeSet::new();
                    let arrays = arrays.get(&from.name).unwrap_or(&none);
                    if let Some(pred) = acl_exact(v, args, arrays) {
                        p.scans[scan].preds.push(pred);
                        filtered = false;
                    } else {
                        p.scans[scan].preds.extend(acl_prefilter(v, args, binds));
                        let args = args.iter().map(|a| literal(a, binds)).collect();
                        p.scans[scan].visible =
                            Some(crate::sql::render_expr(&crate::translate::call(name, args)));
                    }
                }
            }
            p.wrappers.insert(
                name.clone(),
                Wrapper {
                    scan,
                    replaced,
                    filtered,
                },
            );
        }
    }
    // Only the body's LIMIT bounds the statement's rows (not a union branch's).
    let body: *const Select = &q.body;
    let single = q.unions.is_empty();
    each_select(q, &mut |s, cte| {
        let own = single && std::ptr::eq(s, body);
        p.select(s, cte, own)
    });
    // Scans a joined aggregate replaced are not fetched: the rest are renumbered.
    let index: BTreeMap<usize, usize> = (0..p.scans.len())
        .filter(|i| !p.dropped.contains(i))
        .enumerate()
        .map(|(new, old)| (old, new))
        .collect();
    let mut kept = vec![];
    for (old, mut s) in std::mem::take(&mut p.scans).into_iter().enumerate() {
        if p.dropped.contains(&old) {
            continue;
        }
        s.temp = format!("bw_scan_{}", index[&old]);
        s.joins = s
            .joins
            .into_iter()
            .filter_map(|(c, i, o)| Some((c, *index.get(&i)?, o)))
            .collect();
        s.columns = mapped_columns(m, &s.table);
        kept.push(s);
    }
    p.scans = kept;
    // Wrapper CTEs nothing reads (their scan may be one a join replaced).
    q.with.retain(|(n, _)| !p.unused.contains(n));
    q.materialized.retain(|n| !p.unused.contains(n));
    let scans = &p.scans;
    each_select(q, &mut |s, _| {
        let mut fetched = None;
        for r in refs(s) {
            if let Some(i) = r.name.strip_prefix(PLACEHOLDER) {
                let i = index[&i.parse::<usize>().expect("placeholder index")];
                r.name = format!("bw_scan_{i}");
                fetched = Some(i);
            }
        }
        // A temporal column the mapping does not use is not fetched: drop its `bw_iso` rewrite.
        if let (Some(i), [SelectItem::Star(replace)]) = (fetched, s.items.as_mut_slice()) {
            replace.retain(|(_, c)| scans[i].columns.contains(c));
        }
    });
    p.scans
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reader(principals: &[&str], allowed: Option<&[&str]>, open: &[&str]) -> ReadVisibility {
        let s = |l: &[&str]| l.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        ReadVisibility {
            principals: s(principals),
            allowed_connectors: allowed.map(s),
            open_connectors: s(open),
            ..ReadVisibility::default()
        }
    }

    fn args(allow: SqlExpr, cids: SqlExpr) -> Vec<SqlExpr> {
        vec![
            allow,
            SqlExpr::Null,
            cids,
            SqlExpr::Null,
            SqlExpr::Null,
            SqlExpr::Bool(false),
        ]
    }

    fn col(c: &str) -> SqlExpr {
        SqlExpr::Column(None, c.into())
    }

    fn needles(p: Option<Pred>) -> Vec<(String, Vec<String>)> {
        match p {
            Some(Pred::AclAny(t)) => t.into_iter().map(|t| (t.column, t.needles)).collect(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_prefilter_is_a_superset_of_the_visibility_rule() {
        let s = |l: &[&str]| l.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // Principals in `allow`.
        let p = acl_prefilter(
            &reader(&["user:i:a", "group:i:g"], None, &[]),
            &args(col("al"), col("c")),
            &[],
        );
        assert_eq!(
            needles(p),
            [("al".to_string(), s(&["user:i:a", "group:i:g"]))]
        );
        // Open connectors add their column: a row they open needs no principal.
        let v = reader(&["user:i:a"], Some(&["c1", "c2"]), &["c2"]);
        let p = acl_prefilter(&v, &args(col("al"), col("c")), &[]);
        assert_eq!(
            needles(p),
            [
                ("al".to_string(), s(&["user:i:a"])),
                ("c".to_string(), s(&["c2"]))
            ]
        );
        // A constant connector list the reader holds open: every row passes, nothing to push.
        let consts = SqlExpr::Cast(
            Box::new(crate::translate::call("list_value", vec![SqlExpr::Bind(1)])),
            "VARCHAR[]".into(),
        );
        assert!(acl_prefilter(
            &v,
            &args(col("al"), consts.clone()),
            &[Value::Str("c2".into())]
        )
        .is_none());
        // One it does not hold open: principals only.
        let p = acl_prefilter(&v, &args(col("al"), consts), &[Value::Str("c1".into())]);
        assert_eq!(needles(p), [("al".to_string(), s(&["user:i:a"]))]);
        // Not pushed: a needle a JSON writer may escape, document grants, a constant allow,
        // too many principals, no principal.
        for bad in [
            reader(&["user:i:a\"x"], None, &[]),
            reader(&["user:i:a/b"], None, &[]),
            reader(&["user:i:é"], None, &[]),
            reader(&[], None, &[]),
            ReadVisibility {
                knowledge_grants: Some(vec![]),
                ..reader(&["a"], None, &[])
            },
        ] {
            assert!(
                acl_prefilter(&bad, &args(col("al"), SqlExpr::Null), &[]).is_none(),
                "{bad:?}"
            );
        }
        let many: Vec<String> = (0..=ACL_NEEDLES_MAX).map(|i| format!("u{i}")).collect();
        let v = ReadVisibility {
            principals: many,
            ..ReadVisibility::default()
        };
        assert!(acl_prefilter(&v, &args(col("al"), SqlExpr::Null), &[]).is_none());
        assert!(acl_prefilter(
            &reader(&["a"], None, &[]),
            &args(SqlExpr::Null, SqlExpr::Null),
            &[]
        )
        .is_none());
    }
}
