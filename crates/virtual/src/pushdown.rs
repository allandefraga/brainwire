//! Scan-level pushdown for warehouse sources (docs/design/2026-12-07-warehouse-sources.md).
//!
//! Every reference to a warehouse table in the translated statement becomes a [`Scan`]: the
//! table's mapped columns, the conjuncts over its own columns that a warehouse evaluates the
//! same way, and a `LIMIT` when nothing else can drop rows. The reference is renamed to the
//! DuckDB temp table the scan fills. The local statement keeps every predicate, so a scan only
//! narrows what is fetched: a conjunct that cannot be pushed is evaluated locally.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use brainwire_core::value::Value;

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
    /// `true`: `IS NOT NULL`.
    Null(String, bool),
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
}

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
    binds: &'a [Value],
    keys: &'a [Value],
    scans: Vec<Scan>,
    wrappers: HashMap<String, Wrapper>,
}

const PLACEHOLDER: &str = "\u{0}scan";

fn conjuncts(e: &SqlExpr, out: &mut Vec<SqlExpr>) {
    match e {
        SqlExpr::Bin(BinOp::And, l, r) => {
            conjuncts(l, out);
            conjuncts(r, out);
        }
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
        | SqlExpr::Star => true,
    }
}

/// A string equality or `IN`: a warehouse may match more rows than DuckDB does (blank-padded
/// or case-insensitive comparison), never fewer. Pushed as a superset, so never with a `LIMIT`.
fn widens(p: &Pred) -> bool {
    match p {
        Pred::Cmp(_, _, v) => matches!(v, Value::Str(_)),
        Pred::In(_, vs) => vs.iter().any(|v| matches!(v, Value::Str(_))),
        Pred::Null(..) => false,
    }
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

    /// A value a warehouse compares like DuckDB does against a column of `kind`.
    fn fits(kind: ScalarKind, v: &Value, range: bool) -> bool {
        match (kind, v) {
            (ScalarKind::Integer | ScalarKind::Float, Value::Int(_)) => true,
            (ScalarKind::Integer | ScalarKind::Float, Value::Float(f)) => f.is_finite(),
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
                Self::fits(kind, &v, !matches!(op, Op::Eq | Op::Ne))
                    .then(|| Pred::Cmp(c.to_string(), op, v))
            }
            SqlExpr::IsNull(x, not) => Some(Pred::Null(self.own(x, alias, rep)?.into(), *not)),
            SqlExpr::In(x, items) => {
                let c = self.own(x, alias, rep)?;
                let kind = self.kind(table, c)?;
                let values = items
                    .iter()
                    .map(|i| self.value(i).filter(|v| Self::fits(kind, v, false)))
                    .collect::<Option<Vec<_>>>()?;
                Some(Pred::In(c.to_string(), values))
            }
            SqlExpr::InKeys(x, _) => {
                let c = self.own(x, alias, rep)?;
                let kind = self.kind(table, c)?;
                let ok =
                    !self.keys.is_empty() && self.keys.iter().all(|v| Self::fits(kind, v, false));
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
            ScalarKind::Integer => {
                let n: i64 = text.parse().ok()?;
                (n.to_string() == text).then_some(Value::Int(n))?
            }
            _ => return None,
        };
        Some(Pred::Cmp(c.to_string(), Op::Eq, v))
    }

    fn new_scan(&mut self, table: &str) -> usize {
        self.scans.push(Scan {
            table: table.to_string(),
            temp: format!("bw_scan_{}", self.scans.len()),
            columns: vec![],
            preds: vec![],
            limit: None,
            joins: vec![],
        });
        self.scans.len() - 1
    }

    fn select(&mut self, s: &mut Select, cte: Option<&str>) {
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
        let mut targets = vec![];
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
            let exact = !preds.iter().any(widens);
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

/// Columns the mapping reads from `table`, in a stable order.
fn mapped_columns(m: &VirtualMapping, table: &str) -> Vec<String> {
    let mut cols = BTreeSet::new();
    for n in m.nodes.iter().filter(|n| n.table == table) {
        cols.extend(n.key.iter().chain(n.properties.values()).cloned());
        if let Some(a) = &n.acl {
            cols.insert(a.allow.clone());
            cols.extend(
                [
                    &a.deny,
                    &a.connector_ids,
                    &a.source_table,
                    &a.sources,
                    &a.document_id,
                ]
                .into_iter()
                .flatten()
                .cloned(),
            );
        }
    }
    for e in m.edges.iter().filter(|e| e.table == table) {
        cols.extend(
            e.key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .chain(e.properties.values())
                .cloned(),
        );
    }
    cols.into_iter().collect()
}

/// Rewrites every reference to a table of `tables` in `q` and returns the scans that fill them.
/// `keys` are the values of a hybrid fragment's key table.
pub(crate) fn plan(
    q: &mut SqlQuery,
    m: &VirtualMapping,
    tables: &BTreeSet<String>,
    types: &ColumnTypes,
    binds: &[Value],
    keys: &[Value],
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
        binds,
        keys,
        scans: vec![],
        wrappers: HashMap::new(),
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
            let filtered = s.where_.is_some();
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
    each_select(q, &mut |s, cte| p.select(s, cte));
    for s in &mut p.scans {
        s.columns = mapped_columns(m, &s.table);
    }
    let scans = &p.scans;
    each_select(q, &mut |s, _| {
        let mut fetched = None;
        for r in refs(s) {
            if let Some(i) = r.name.strip_prefix(PLACEHOLDER) {
                let i: usize = i.parse().expect("placeholder index");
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
