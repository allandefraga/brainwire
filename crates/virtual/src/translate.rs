//! Translates a fixed-length Cypher query into one DuckDB statement.
//!
//! Every value (literals, parameters, constants taken from the mapping) is a bind. Identifiers
//! come only from the validated mapping. Each `WITH` becomes a CTE whose columns are positional
//! (`w0`, `w1`, …): DuckDB resolves identifiers case-insensitively, so Cypher names that differ
//! only by case must never become SQL names. A node or relationship carried through it keeps a
//! map from table column to CTE column. `OPTIONAL MATCH` is a
//! `LEFT JOIN` to a sub-select that holds the whole pattern and its own `WHERE`, correlated on
//! the keys of the variables it reuses. `UNION` branches are translated independently and share
//! the bind list.
//!
//! A `MATCH` binds each table combination its patterns allow (`expand`). When there are several
//! (untyped or multi-type relationships, unlabeled nodes, undirected hops between unknown
//! labels) the clause is a CTE with one select per combination (`UNION ALL`), and a variable
//! whose table differs between them is a union: a label (type) column, the entity id text and
//! one column group per table, NULL in rows of another table.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::ast::{
    ArithOp, Clause, CmpOp, Expr, MapItem, NodePat, Pattern, Projection, Quantifier, Query, TextOp,
    AGGREGATES,
};

use crate::expand::{combinations, Combo, Hop, MAX_UNION_TABLE_REFS, TOO_MANY};
use crate::mapping::{computed, AclColumns, Computed, EdgeTable, VertexTable, VirtualMapping};
use crate::sql::{
    render, BinOp, Join, JoinKind, JoinSource, Select, SelectItem, SqlExpr, SqlQuery, TableRef,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarKind {
    Boolean,
    Integer,
    Float,
    String,
    StringList,
}

/// `table -> column -> kind`, as declared by the source schema.
pub type ColumnTypes = BTreeMap<String, BTreeMap<String, ScalarKind>>;

#[derive(Debug, Clone, Default)]
pub struct TranslateOptions {
    /// A restricted reader: every vertex reference reads only visible nodes (`bw_visible`), and
    /// node output of a table with ACL columns carries the six of them for the caller's recheck.
    /// A table without ACL columns filters as `bw_visible(NULL, …)`: nothing for a restricted
    /// reader, like a stored node without ACL metadata.
    pub visibility_filter: bool,
    /// The restricted reader's policy, when known. A label whose ACL fields are all constants
    /// is decided once: visible, it reads as for an unrestricted reader (no filter, so its
    /// aggregates, `LIMIT` and key lookups push down); hidden, it is an empty relation that
    /// reads nothing. Without it such a label is filtered per row like any other.
    pub visibility: Option<ReadVisibility>,
    /// `AT (VERSION => n)` on every table reference.
    pub snapshot: Option<u64>,
    /// `snapshot` is an earlier one than the source's latest, `now`: a restricted reader sees a
    /// node only when its row lets them in at both. `now` is absent in an `EXPLAIN` that hides
    /// versions.
    pub then_and_now: bool,
    pub now: Option<u64>,
    /// A column missing here compares plainly (no type-compatibility folding).
    pub column_types: ColumnTypes,
    /// `table -> DATE / TIMESTAMP / TIMESTAMPTZ columns`. Each is read through `bw_iso` at the
    /// table reference, so it is the ISO-8601 text a stored graph holds (`ScalarKind::String`
    /// in `column_types`) for every comparison, function, key and entity id.
    pub temporal: BTreeMap<String, BTreeSet<String>>,
    // (keyed by the cache table instead of the source table when `cache` is set)
    /// The attached cache database this transaction reads (`bwcache_<generation>`), built from
    /// exactly its snapshot; `None` reads the source. Cache references carry no `AT (VERSION)`.
    pub cache: Option<String>,
    /// Hybrid graphs: tables read from the source even when a cache is in use (link tables,
    /// which the cache does not copy).
    pub uncached: BTreeSet<String>,
    /// Hybrid graphs: the keys a stored endpoint ([`STORED_TABLE`]) is restricted to.
    pub stored_keys: Option<StoredKeys>,
    /// Hybrid graphs: the variable of the stored endpoint `stored_keys` restricts (a fragment
    /// may reach another stored endpoint, which stays open); `None`: every one.
    pub stored_var: Option<String>,
    /// Warehouse sources: every reference to one of these tables becomes a scan (`pushdown`).
    pub warehouse: BTreeSet<String>,
    /// The values of a hybrid fragment's key table, pushed to a warehouse as `IN` lists.
    pub key_values: Vec<Value>,
    /// Warehouse sources: per table, the columns the warehouse compares and aggregates like
    /// DuckDB (not SUPER, json, uuid or a list). An aggregate over one such table, unfiltered by
    /// ACL, is computed by the warehouse; empty: none is.
    pub aggregate_columns: BTreeMap<String, BTreeSet<String>>,
    /// Warehouse sources: per table, the list columns held as native string arrays. A
    /// restricted reader's ACL over one may be evaluated exactly by the warehouse, so an
    /// aggregate under it is pushed too ([`crate::pushdown::Pred::AclExact`]).
    pub array_columns: BTreeMap<String, BTreeSet<String>>,
    /// Warehouse sources: per table, the float columns known to be double precision. Any other
    /// float column is taken as single precision (REAL), whose filters are pushed only with
    /// values exact in float4.
    pub double_columns: BTreeMap<String, BTreeSet<String>>,
    /// Warehouse sources: per table, the scale of each `DECIMAL` column with one (read as a
    /// float): its sum is exact in any order, so it may be added up in parts.
    pub decimal_columns: BTreeMap<String, BTreeMap<String, u32>>,
    /// Hybrid graphs: per link type, the functions its stored-end column goes through before
    /// it is compared with stored values (`lower`, `trim`), innermost first.
    pub normalize: BTreeMap<String, Vec<String>>,
}

/// The table of a stored label's pseudo vertex in a hybrid fragment: it has no table; its key
/// is the link's columns, and it is neither joined nor filtered by ACL (the stored side checks
/// it).
pub const STORED_TABLE: &str = "bw:stored";

/// How a bind join's keys reach SQL.
#[derive(Debug, Clone)]
pub enum StoredKeys {
    /// Few keys, each a bind.
    Binds(Vec<Value>),
    /// More keys, in a temporary table with one `key` column.
    Table(String),
}

/// The cache table holding a vertex table's mapped columns sorted by key. The mapped name may
/// be `file.schema.table`; `/` (never in a mapped name) replaces the dots, so it stays one part.
pub fn cache_node_table(table: &str) -> String {
    format!("n:{}", table.replace('.', "/"))
}

/// The copy of an edge table sorted by its source columns, or by its target columns.
pub fn cache_edge_table(e: &EdgeTable, by_target: bool) -> String {
    let side = if by_target { "t" } else { "s" };
    format!("{side}:{}:{}", e.rel_type, e.table.replace('.', "/"))
}

/// Ordered SQL result columns per output field. A node is `key..., props..., [acl x6]` (the ACL
/// columns, present only when `acl` is set, are `allow, deny, connector_ids, source_table,
/// sources, document_id`, `NULL` where the mapping declares none); a relationship is `edge key..., source key..., target key..., props...`.
#[derive(Debug, Clone, PartialEq)]
pub enum OutputColumn {
    Scalar {
        name: String,
    },
    Node {
        name: String,
        label: String,
        key_width: usize,
        props: Vec<String>,
        acl: bool,
    },
    Rel {
        name: String,
        rel_type: String,
        key_width: usize,
        props: Vec<String>,
        source_label: String,
        target_label: String,
    },
    /// A node or relationship whose label (type) differs per row: the label (type), the entity
    /// id text, then the columns of each slice (a `Node` or `Rel` column, named like the
    /// field). Only the slice of the row's own label is non-null.
    Union {
        name: String,
        slices: Vec<OutputColumn>,
    },
}

impl OutputColumn {
    pub fn name(&self) -> &str {
        match self {
            OutputColumn::Scalar { name }
            | OutputColumn::Node { name, .. }
            | OutputColumn::Rel { name, .. }
            | OutputColumn::Union { name, .. } => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Translation {
    pub sql: String,
    pub binds: Vec<Value>,
    pub columns: Vec<OutputColumn>,
    /// Warehouse sources: the scans that fill the temp tables `sql` reads.
    pub scans: Vec<crate::pushdown::Scan>,
    /// A local reduction can collapse many warehouse rows into a small result.
    pub reduce_locally: bool,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum TranslateError {
    #[error("{construct} is not supported on virtual graphs; {}", hint(construct))]
    Unsupported { construct: &'static str },
    #[error("{0}")]
    Semantic(String),
    #[error("missing parameter ${0}")]
    MissingParameter(String),
}

type Res<T> = Result<T, TranslateError>;

/// What to do instead of an unsupported construct: the supported rewrite when there is one,
/// otherwise SQL on the source. Every refusal carries one, so an agent can retry with intent.
pub fn hint(construct: &str) -> &'static str {
    const SQL: &str = "run it as SQL on the source tables, or rewrite it with the supported \
         subset (MATCH, OPTIONAL MATCH, WITH, WHERE, RETURN, ORDER BY, SKIP, LIMIT)";
    match construct {
        "aggregate function" => {
            "supported aggregates are count, sum, avg, min, max, collect, stDev and stDevP; \
             for other or very large aggregates, run SQL on the source tables"
        }
        "CALL" => {
            "only catalog procedures run on a virtual graph (db.schema, db.labels, \
             db.relationshipTypes, db.propertyKeys, db.indexes, SHOW INDEXES)"
        }
        "write clause" => "virtual graphs are read-only; write to the source instead",
        "id()" => "use elementId(n) or n.entity_id",
        "EXISTS" => "use OPTIONAL MATCH and test the variable with IS NOT NULL, or count(*)",
        "regular expression" => "use STARTS WITH, ENDS WITH or CONTAINS",
        "reduce" => "return the list with collect() and process it in the client, or use SQL",
        "list of values of different types" => {
            "a list whose items differ in type (such as [name, count]) can be returned, \
             collected, sized and read at a literal position; to iterate, unwind or index it \
             by an expression, build it from one type (toString(), toFloat())"
        }
        "comparison of lists or maps" => "compare their items (l[0] = x), or test x IN l",
        "ordering of lists or maps" => "ORDER BY an item (l[0]) or size(l)",
        "list or map arithmetic" => {
            "add two lists whose items share one type, or a list and one item of that type"
        }
        "UNWIND of a value of unknown type" | "list function on a value of unknown type" => {
            "build the list from typed values (properties, collect() or a literal)"
        }
        "map projection of a value" => {
            "project a node or relationship (n{.name}) or build a map literal ({k: v})"
        }
        "property access on a value" => {
            "only nodes and relationships have properties here; return the map and read its \
             keys in the client"
        }
        "range() over floats" => "convert the bounds and step with toInteger()",
        "coalesce of lists or maps of different types" => "give every argument the same type",
        "ordering of nodes or relationships" => "ORDER BY a property, for example n.entity_id",
        "index or slice" => {
            "index a list with an integer; a list whose items differ in type takes only a \
             literal position"
        }
        "multiple labels" => "match one label per pattern; combine the results with UNION",
        "variable-length relationship" | "path variable" => {
            "write each hop as its own pattern, or run the recursive query as SQL"
        }
        "ambiguous pattern (too many table combinations)" => {
            "add labels and relationship types to the pattern, or run the join as SQL"
        }
        "IN over a non-literal list" => "pass the list as a parameter or a literal",
        "mixed-type arithmetic" => "convert one side with toFloat() or toInteger()",
        _ => SQL,
    }
}

/// The one-row CTE an `OPTIONAL MATCH` without a preceding `MATCH` joins to (see `Cx::cte`).
const DUAL: &str = "bw:dual";

fn unsup<T>(construct: &'static str) -> Res<T> {
    Err(TranslateError::Unsupported { construct })
}

/// `Unsupported` carries a `&'static str`; names are interned (and capped) so a client cannot
/// grow memory by sending ever-new function names.
fn unknown_function(name: &str) -> &'static str {
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<BTreeMap<String, &'static str>>> = OnceLock::new();
    let mut seen = SEEN.get_or_init(Default::default).lock().unwrap();
    if let Some(s) = seen.get(name) {
        return s;
    }
    if seen.len() >= 256 || name.len() > 64 {
        return "function (unknown)";
    }
    let s: &'static str = Box::leak(format!("function {name}").into_boxed_str());
    seen.insert(name.to_string(), s);
    s
}

fn semantic<T>(msg: String) -> Res<T> {
    Err(TranslateError::Semantic(msg))
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Ty {
    Null,
    Known(ScalarKind),
    Unknown,
    /// A DuckDB LIST: every item has one SQL type.
    List(Elem),
    /// A list whose items differ in type: a STRUCT of positional fields (`tuple_field`), of
    /// this many items. Only its length and literal positions are known.
    Tuple(usize),
    /// A map: a STRUCT of encoded keys (`map_field`), or DuckDB's empty `map()`.
    Map,
}

/// The items of a `Ty::List`.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Elem {
    Unknown,
    Kind(ScalarKind),
    Tuple(usize),
    List,
    Map,
}

impl Ty {
    /// A list, map or positional list built here (a source's string list column is a
    /// `Known(StringList)` and keeps the scalar paths it always had).
    fn composite(self) -> bool {
        matches!(self, Ty::List(_) | Ty::Tuple(_) | Ty::Map)
    }

    /// The item type of a DuckDB LIST value.
    fn list_elem(self) -> Option<Elem> {
        match self {
            Ty::List(e) => Some(e),
            Ty::Known(ScalarKind::StringList) => Some(Elem::Kind(ScalarKind::String)),
            _ => None,
        }
    }

    fn as_elem(self) -> Elem {
        match self {
            Ty::Known(ScalarKind::StringList) | Ty::List(_) => Elem::List,
            Ty::Known(k) => Elem::Kind(k),
            Ty::Tuple(n) => Elem::Tuple(n),
            Ty::Map => Elem::Map,
            Ty::Null | Ty::Unknown => Elem::Unknown,
        }
    }
}

impl Elem {
    fn ty(self) -> Ty {
        match self {
            Elem::Unknown => Ty::Unknown,
            Elem::Kind(k) => Ty::Known(k),
            Elem::Tuple(n) => Ty::Tuple(n),
            Elem::List => Ty::List(Elem::Unknown),
            Elem::Map => Ty::Map,
        }
    }
}

/// The STRUCT field of a positional list's item `i`.
fn tuple_field(i: usize) -> String {
    format!("l{i}")
}

/// The STRUCT field of a map key: its UTF-8 bytes in lowercase hex, so keys that differ only
/// by case (DuckDB field names do not) stay apart. `optional` (`n{.*}`): dropped when null, as
/// a stored node holds no null property.
fn map_field(key: &str, optional: bool) -> String {
    let mut out = String::from(if optional { "o" } else { "m" });
    for b in key.bytes() {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// A STRUCT this translator built (`tuple_field`, `map_field`), as the list or map it stands
/// for; `None` for any other STRUCT.
#[cfg_attr(not(feature = "duckdb-engine"), allow(dead_code))]
pub(crate) fn decode_struct(fields: Vec<(String, Value)>) -> Option<Value> {
    let positional = fields
        .iter()
        .enumerate()
        .all(|(i, (f, _))| *f == tuple_field(i));
    if positional && !fields.is_empty() {
        return Some(Value::List(fields.into_iter().map(|(_, v)| v).collect()));
    }
    let mut out = BTreeMap::new();
    for (f, v) in fields {
        let optional = match f.as_bytes().first() {
            Some(b'm') => false,
            Some(b'o') => true,
            _ => return None,
        };
        let hex = &f[1..];
        if hex.len() % 2 != 0 {
            return None;
        }
        let bytes: Option<Vec<u8>> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
            .collect();
        let key = String::from_utf8(bytes?).ok()?;
        if !(optional && v == Value::Null) {
            out.insert(key, v);
        }
    }
    Some(Value::Map(out))
}

/// A value not yet bound (so a dropped value never leaves an unused bind) or SQL.
#[derive(Clone)]
enum E {
    Val(Value),
    Sql(SqlExpr),
}

struct Tx {
    e: E,
    ty: Ty,
    nullable: bool,
}

impl Tx {
    fn sql(e: SqlExpr, ty: Ty, nullable: bool) -> Self {
        Tx {
            e: E::Sql(e),
            ty,
            nullable,
        }
    }
    fn boolean(e: SqlExpr) -> Self {
        Self::sql(e, Ty::Known(ScalarKind::Boolean), true)
    }
    fn null() -> Self {
        Self::sql(SqlExpr::Null, Ty::Null, true)
    }
    fn val(v: &Value) -> Res<Self> {
        let ty = match v {
            Value::Null => return Ok(Self::null()),
            Value::Bool(_) => ScalarKind::Boolean,
            Value::Int(_) => ScalarKind::Integer,
            Value::Float(_) => ScalarKind::Float,
            Value::Str(_) => ScalarKind::String,
            Value::List(_) | Value::Map(_) => return unsup("list or map value"),
            Value::Bytes(_) => return unsup("bytes value"),
            Value::Temporal(_) => return unsup("temporal value"),
        };
        Ok(Tx {
            e: E::Val(v.clone()),
            ty: Ty::Known(ty),
            nullable: false,
        })
    }
}

/// `e` with each variable named in `aliases` replaced by its expression (one level: the
/// replacement is not searched again). Variables bound by a comprehension are left alone by
/// leaving those constructs as they are; the virtual path does not translate them anyway.
fn with_aliases(e: &Expr, aliases: &[(&str, &Expr)]) -> Expr {
    let w = |x: &Expr| Box::new(with_aliases(x, aliases));
    match e {
        Expr::Var(v) => aliases
            .iter()
            .find(|(n, _)| n == v)
            .map_or_else(|| e.clone(), |(_, x)| (*x).clone()),
        Expr::Prop(x, k) => Expr::Prop(w(x), k.clone()),
        Expr::Call {
            name,
            distinct,
            args,
        } => Expr::Call {
            name: name.clone(),
            distinct: *distinct,
            args: args.iter().map(|a| with_aliases(a, aliases)).collect(),
        },
        Expr::List(xs) => Expr::List(xs.iter().map(|a| with_aliases(a, aliases)).collect()),
        Expr::Cmp(a, op, b) => Expr::Cmp(w(a), *op, w(b)),
        Expr::Chain(a, rest) => {
            Expr::Chain(w(a), rest.iter().map(|(op, b)| (*op, *w(b))).collect())
        }
        Expr::Arith(a, op, b) => Expr::Arith(w(a), *op, w(b)),
        Expr::Text(a, op, b) => Expr::Text(w(a), *op, w(b)),
        Expr::Neg(x) => Expr::Neg(w(x)),
        Expr::Not(x) => Expr::Not(w(x)),
        Expr::IsNull(x, b) => Expr::IsNull(w(x), *b),
        Expr::In(a, b) => Expr::In(w(a), w(b)),
        Expr::And(a, b) => Expr::And(w(a), w(b)),
        Expr::Or(a, b) => Expr::Or(w(a), w(b)),
        Expr::Xor(a, b) => Expr::Xor(w(a), w(b)),
        Expr::Case {
            operand,
            whens,
            otherwise,
        } => Expr::Case {
            operand: operand.as_deref().map(w),
            whens: whens
                .iter()
                .map(|(a, b)| (with_aliases(a, aliases), with_aliases(b, aliases)))
                .collect(),
            otherwise: otherwise.as_deref().map(w),
        },
        _ => e.clone(),
    }
}

/// The conjuncts of `e` (itself when it is no `AND`).
fn and_parts<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
    match e {
        Expr::And(a, b) => {
            and_parts(a, out);
            and_parts(b, out);
        }
        _ => out.push(e),
    }
}

/// The stored engine's name of a value type.
fn kind_name(k: ScalarKind) -> &'static str {
    match k {
        ScalarKind::Boolean => "boolean",
        ScalarKind::Integer => "integer",
        ScalarKind::Float => "float",
        ScalarKind::String => "string",
        ScalarKind::StringList => "list",
    }
}

fn numeric(k: ScalarKind) -> bool {
    matches!(k, ScalarKind::Integer | ScalarKind::Float)
}

fn compatible(a: Ty, b: Ty) -> bool {
    match (a, b) {
        (Ty::Known(x), Ty::Known(y)) => x == y || (numeric(x) && numeric(y)),
        _ => true,
    }
}

/// An integer literal, possibly negated.
fn int_literal(e: &Expr) -> Option<i64> {
    match e {
        Expr::Literal(Value::Int(n)) => Some(*n),
        Expr::Neg(inner) => int_literal(inner).and_then(i64::checked_neg),
        _ => None,
    }
}

pub(crate) fn bx(e: SqlExpr) -> Box<SqlExpr> {
    Box::new(e)
}

fn bin(op: BinOp, l: SqlExpr, r: SqlExpr) -> SqlExpr {
    SqlExpr::Bin(op, bx(l), bx(r))
}

/// The characters the stored engine's `trim` removes: the whitespace of Java, without the
/// no-break spaces and with the four ASCII separators.
fn trim_whitespace() -> String {
    unicode_whitespace()
        .chars()
        .filter(|c| !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}'))
        .chain('\u{1c}'..='\u{1f}')
        .collect()
}

/// The characters Rust's `str::trim` removes (Unicode `White_Space`), as one string.
fn unicode_whitespace() -> String {
    ('\u{9}'..='\u{d}')
        .chain(['\u{20}', '\u{85}', '\u{a0}', '\u{1680}'])
        .chain('\u{2000}'..='\u{200a}')
        .chain(['\u{2028}', '\u{2029}', '\u{202f}', '\u{205f}', '\u{3000}'])
        .collect()
}

pub(crate) fn call(name: &str, args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Func {
        name: name.into(),
        distinct: false,
        args,
        filter: None,
    }
}

/// The stored engine's message for a negative `substring`, `left` or `right` bound.
fn bounds_message(name: &str) -> String {
    if name == "substring" {
        "substring bounds must be nonnegative".into()
    } else {
        format!("{name} length must be nonnegative")
    }
}

fn fold(op: BinOp, empty: bool, parts: Vec<SqlExpr>) -> SqlExpr {
    parts
        .into_iter()
        .reduce(|a, b| bin(op, a, b))
        .unwrap_or(SqlExpr::Bool(empty))
}

pub(crate) fn select_of(items: Vec<SelectItem>, from: Option<TableRef>) -> Select {
    Select {
        distinct: false,
        items,
        from,
        joins: vec![],
        where_: None,
        group_by: vec![],
        having: None,
        order: vec![],
        limit: None,
        offset: None,
    }
}

pub(crate) fn col(alias: &str, c: &str) -> SqlExpr {
    SqlExpr::Column(Some(alias.into()), c.into())
}

/// `(name, column)` of every readable property: the declared ones, then key columns not already
/// exposed under their own name (key columns are ordinary properties).
fn props_of(props: &BTreeMap<String, String>, key: &[String]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> =
        props.iter().map(|(n, c)| (n.clone(), c.clone())).collect();
    for k in key {
        if !props.contains_key(k) {
            out.push((k.clone(), k.clone()));
        }
    }
    out
}

/// The six ACL output columns; `None` (a NULL placeholder) where the field is absent or a
/// constant, which the caller's recheck takes from the mapping.
fn acl_columns(a: &AclColumns) -> [Option<&String>; 6] {
    let [allow, deny, cids, table, sources] = a.node_columns();
    [allow, deny, cids, table, sources, a.document_id.as_ref()]
}

/// A filter that cannot raise an error, whatever row it reads: comparisons and boolean
/// connectives of columns and values (see `Cx::guarded`).
fn cannot_fail(e: &SqlExpr) -> bool {
    use SqlExpr as S;
    match e {
        S::Column(..) | S::Bind(_) | S::Null | S::Bool(_) | S::Text(_) => true,
        S::Bin(op, a, b) => {
            matches!(
                op,
                BinOp::Eq
                    | BinOp::Ne
                    | BinOp::Lt
                    | BinOp::Le
                    | BinOp::Gt
                    | BinOp::Ge
                    | BinOp::And
                    | BinOp::Or
                    | BinOp::Xor
            ) && cannot_fail(a)
                && cannot_fail(b)
        }
        S::Not(a) | S::IsNull(a, _) | S::InKeys(a, _) => cannot_fail(a),
        S::In(a, items) => cannot_fail(a) && items.iter().all(cannot_fail),
        _ => false,
    }
}

/// See `Cx::label_visible`.
fn label_visible(v: &VertexTable, opts: &TranslateOptions) -> Option<bool> {
    if !opts.visibility_filter {
        return Some(true);
    }
    let acl = v.acl.as_ref()?.constant()?;
    Some(opts.visibility.as_ref()?.is_visible(Some(&acl), false))
}

/// The ACL a node of `v` carries per row: none when every field is a constant (decided per
/// label) or the table has no ACL.
fn row_acl(v: &VertexTable) -> Option<&AclColumns> {
    v.acl.as_ref().filter(|a| a.constant().is_none())
}

/// Table column -> positional column, for a variable carried through a `WITH` or out of an
/// `OPTIONAL MATCH` sub-select.
type Carried = std::rc::Rc<BTreeMap<String, String>>;

/// Column `c` of a variable: `alias.c`, or the positional column it was carried as. A link's
/// computed column (`mapping::computed`) is its expression over the row.
fn vcol(alias: &str, carried: Option<&Carried>, c: &str) -> SqlExpr {
    match carried.and_then(|m| m.get(c)) {
        Some(name) => col(alias, name),
        None => match computed(c) {
            Some(Computed::Const(v)) => const_sql(&v),
            Some(Computed::Utc(inner)) => call("bw_utc", vec![col(alias, inner)]),
            None => col(alias, c),
        },
    }
}

/// A link constant (a string, number or boolean) as SQL.
fn const_sql(v: &serde_json::Value) -> SqlExpr {
    match v {
        serde_json::Value::Bool(b) => SqlExpr::Bool(*b),
        serde_json::Value::String(t) => SqlExpr::Text(t.clone()),
        serde_json::Value::Number(n) if n.is_i64() => {
            SqlExpr::Cast(bx(SqlExpr::Text(n.to_string())), "BIGINT".into())
        }
        serde_json::Value::Number(n) => {
            SqlExpr::Cast(bx(SqlExpr::Text(n.to_string())), "DOUBLE".into())
        }
        _ => SqlExpr::Null,
    }
}

/// The kind of a computed column; `None` for a plain one.
fn computed_kind(c: &str) -> Option<ScalarKind> {
    Some(match computed(c)? {
        Computed::Utc(_) => ScalarKind::String,
        Computed::Const(serde_json::Value::Bool(_)) => ScalarKind::Boolean,
        Computed::Const(serde_json::Value::String(_)) => ScalarKind::String,
        Computed::Const(serde_json::Value::Number(n)) if n.is_i64() => ScalarKind::Integer,
        Computed::Const(serde_json::Value::Number(_)) => ScalarKind::Float,
        Computed::Const(_) => return None,
    })
}

/// `NULL` when `first` (a key column) is NULL, i.e. the variable is an unmatched `OPTIONAL
/// MATCH` one, else `e`. Key columns of a matched node or relationship are never NULL.
fn null_if_absent(first: SqlExpr, e: SqlExpr) -> SqlExpr {
    SqlExpr::Case {
        operand: None,
        whens: vec![(SqlExpr::IsNull(bx(first), false), SqlExpr::Null)],
        else_: Some(bx(e)),
    }
}

/// The SQL text of `mapping::entity_id` over the key columns; NULL for an absent variable.
pub(crate) fn entity_id_sql(cols: Vec<SqlExpr>) -> SqlExpr {
    match <[SqlExpr; 1]>::try_from(cols) {
        Ok([c]) => SqlExpr::Cast(bx(c), "VARCHAR".into()),
        // `json_array(NULL, NULL)` is the text `[null,null]`, not NULL.
        Err(cols) => null_if_absent(
            cols[0].clone(),
            SqlExpr::Cast(bx(call("json_array", cols)), "VARCHAR".into()),
        ),
    }
}

/// A vertex or edge table: what a union variable can be in a row.
#[derive(Clone, Copy)]
enum Tbl<'a> {
    V(&'a VertexTable),
    E(&'a EdgeTable),
}

impl<'a> Tbl<'a> {
    /// The label or relationship type.
    fn name(self) -> &'a str {
        match self {
            Tbl::V(v) => &v.label,
            Tbl::E(e) => &e.rel_type,
        }
    }
    fn table(self) -> &'a str {
        match self {
            Tbl::V(v) => &v.table,
            Tbl::E(e) => &e.table,
        }
    }
    fn key(self) -> &'a [String] {
        match self {
            Tbl::V(v) => &v.key,
            Tbl::E(e) => &e.key,
        }
    }
    fn props(self) -> &'a BTreeMap<String, String> {
        match self {
            Tbl::V(v) => &v.properties,
            Tbl::E(e) => &e.properties,
        }
    }
    fn same(self, o: Tbl) -> bool {
        matches!((self, o), (Tbl::V(_), Tbl::V(_)) | (Tbl::E(_), Tbl::E(_)))
            && self.name() == o.name()
    }
}

/// A node or relationship variable whose label (type) differs per row: the rows of a `UNION
/// ALL` over table combinations.
struct Union<'a> {
    /// The row's label or type; NULL exactly when the variable is absent.
    disc: SqlExpr,
    /// The row's entity id text.
    eid: SqlExpr,
    /// Each table the variable can be, with the alias and carried columns it is read from; the
    /// columns of every other table are NULL in a row.
    slices: Vec<(Tbl<'a>, String, Carried)>,
    rel: bool,
}

/// Carried-column names of a union's label and entity id; `:` keeps them apart from table
/// columns.
const DISC: &str = "bw:disc";
const EID: &str = "bw:eid";

#[derive(Clone)]
enum Var<'a> {
    /// `carried` maps table columns to the columns of a CTE or sub-select; `None` is a plain
    /// table alias.
    Node {
        v: &'a VertexTable,
        alias: String,
        carried: Option<Carried>,
    },
    Rel {
        e: &'a EdgeTable,
        alias: String,
        carried: Option<Carried>,
    },
    Scalar {
        alias: String,
        column: String,
        ty: Ty,
        nullable: bool,
    },
    Union(Rc<Union<'a>>),
}

impl<'a> Var<'a> {
    /// The alias and carried columns of table `t`, when the variable can be of it.
    fn source(&self, t: Tbl<'a>) -> Option<(String, Option<Carried>)> {
        match self {
            Var::Node { v, alias, carried } if t.same(Tbl::V(v)) => {
                Some((alias.clone(), carried.clone()))
            }
            Var::Rel { e, alias, carried } if t.same(Tbl::E(e)) => {
                Some((alias.clone(), carried.clone()))
            }
            Var::Union(u) => u
                .slices
                .iter()
                .find(|(x, ..)| x.same(t))
                .map(|(_, a, c)| (a.clone(), Some(c.clone()))),
            _ => None,
        }
    }
}

/// How a clause's result carries a variable: a scalar, the columns of one table, or a union.
#[derive(Clone)]
enum Slot<'a> {
    Scalar,
    Tables {
        tables: Vec<Tbl<'a>>,
        union: bool,
        rel: bool,
    },
}

fn slot_of<'a>(var: &Var<'a>) -> Slot<'a> {
    let one = |t, rel| Slot::Tables {
        tables: vec![t],
        union: false,
        rel,
    };
    match var {
        Var::Scalar { .. } => Slot::Scalar,
        Var::Node { v, .. } => one(Tbl::V(v), false),
        Var::Rel { e, .. } => one(Tbl::E(e), true),
        Var::Union(u) => Slot::Tables {
            tables: u.slices.iter().map(|s| s.0).collect(),
            union: true,
            rel: u.rel,
        },
    }
}

/// A variable no combination can bind: absent in every row.
fn absent<'a>(rel: bool) -> Var<'a> {
    Var::Union(Rc::new(Union {
        disc: SqlExpr::Null,
        eid: SqlExpr::Null,
        slices: vec![],
        rel,
    }))
}

/// The one label of a node variable (a constant, or a union's label column) and an expression
/// that is NULL exactly when the variable is absent.
fn node_label(var: &Var) -> Option<(E, SqlExpr)> {
    let label = match var {
        Var::Node { v, .. } => E::Val(Value::Str(v.label.clone())),
        Var::Union(u) if !u.rel => E::Sql(u.disc.clone()),
        _ => return None,
    };
    Some((label, first_key(var)?))
}

/// The node patterns of a pattern, in order.
fn node_pats(p: &Pattern) -> impl Iterator<Item = &NodePat> {
    std::iter::once(&p.start).chain(p.hops.iter().map(|(_, n)| n))
}

/// `(table column, SQL, is key)` of a node, in output order: key, properties, then the six ACL
/// columns (a `None` column is a NULL placeholder).
fn node_entries(
    v: &VertexTable,
    alias: &str,
    carried: Option<&Carried>,
    with_acl: bool,
) -> Vec<(Option<String>, SqlExpr, bool)> {
    let mut out: Vec<_> = v
        .key
        .iter()
        .map(|k| (Some(k.clone()), vcol(alias, carried, k), true))
        .collect();
    for (_, c) in props_of(&v.properties, &v.key) {
        out.push((Some(c.clone()), vcol(alias, carried, &c), false));
    }
    if let (true, Some(a)) = (with_acl, row_acl(v)) {
        for c in acl_columns(a) {
            out.push((
                c.cloned(),
                c.map_or(SqlExpr::Null, |c| vcol(alias, carried, c)),
                false,
            ));
        }
    }
    out
}

/// Like `node_entries` for a relationship: key, source key, target key, properties.
fn rel_entries(
    e: &EdgeTable,
    alias: &str,
    carried: Option<&Carried>,
) -> Vec<(Option<String>, SqlExpr, bool)> {
    let mut out: Vec<_> = e
        .key
        .iter()
        .map(|k| (Some(k.clone()), vcol(alias, carried, k), true))
        .collect();
    let plain = e.source.columns.iter().chain(&e.target.columns).cloned();
    let props = props_of(&e.properties, &e.key).into_iter().map(|(_, c)| c);
    for c in plain.chain(props) {
        out.push((Some(c.clone()), vcol(alias, carried, &c), false));
    }
    out
}

fn entries(
    t: Tbl,
    alias: &str,
    carried: Option<&Carried>,
    with_acl: bool,
) -> Vec<(Option<String>, SqlExpr, bool)> {
    match t {
        Tbl::V(v) => node_entries(v, alias, carried, with_acl),
        Tbl::E(e) => rel_entries(e, alias, carried),
    }
}

/// The first key column of a node or relationship variable (a union's label): NULL exactly
/// when it is absent.
fn first_key(var: &Var) -> Option<SqlExpr> {
    match var {
        Var::Node { v, alias, carried } => Some(vcol(alias, carried.as_ref(), &v.key[0])),
        Var::Rel { e, alias, carried } => Some(vcol(alias, carried.as_ref(), &e.key[0])),
        Var::Union(u) => Some(u.disc.clone()),
        Var::Scalar { .. } => None,
    }
}

/// A projected field; in a `WITH`, a node or relationship carries its column map and a scalar
/// its positional column.
enum PField<'a> {
    Node(String, &'a VertexTable, Carried),
    Rel(String, &'a EdgeTable, Carried),
    Scalar(String, Ty, bool, String),
    /// The label (type) and entity id columns, and each table's carried columns.
    Union {
        name: String,
        disc: String,
        eid: String,
        slices: Vec<(Tbl<'a>, Carried)>,
        rel: bool,
    },
}

/// The variables of projected fields, read through `alias`.
fn bind_fields<'a>(fields: Vec<PField<'a>>, alias: &str) -> Vec<(String, Var<'a>)> {
    let alias = alias.to_string();
    fields
        .into_iter()
        .map(|f| match f {
            PField::Node(n, v, c) => (
                n,
                Var::Node {
                    v,
                    alias: alias.clone(),
                    carried: Some(c),
                },
            ),
            PField::Rel(n, e, c) => (
                n,
                Var::Rel {
                    e,
                    alias: alias.clone(),
                    carried: Some(c),
                },
            ),
            PField::Scalar(n, ty, nullable, column) => (
                n,
                Var::Scalar {
                    alias: alias.clone(),
                    column,
                    ty,
                    nullable,
                },
            ),
            PField::Union {
                name,
                disc,
                eid,
                slices,
                rel,
            } => (
                name,
                Var::Union(Rc::new(Union {
                    disc: col(&alias, &disc),
                    eid: col(&alias, &eid),
                    slices: slices
                        .into_iter()
                        .map(|(t, c)| (t, alias.clone(), c))
                        .collect(),
                    rel,
                })),
            ),
        })
        .collect()
}

struct Proj<'a> {
    select: Select,
    fields: Vec<PField<'a>>,
}

/// Appends a node's or relationship's columns to a projection and returns where each table
/// column went. In a `WITH` each table column is carried once, as `w<position>`; a `RETURN`
/// keeps the positional layout (`c<position>`). When grouping, the key is the grouping key and
/// every other column rides along with `any_value`.
fn push_entries(
    entries: Vec<(Option<String>, SqlExpr, bool)>,
    with: bool,
    grouping: bool,
    items: &mut Vec<SelectItem>,
    group_by: &mut Vec<SqlExpr>,
) -> Carried {
    let mut carried = BTreeMap::new();
    for (c, e, is_key) in entries {
        let name = if with {
            let Some(c) = &c else { continue };
            if carried.contains_key(c) {
                continue;
            }
            let name = format!("w{}", items.len());
            carried.insert(c.clone(), name.clone());
            name
        } else {
            format!("c{}", items.len())
        };
        let e = if grouping && is_key {
            if !matches!(e, SqlExpr::Null) {
                group_by.push(e.clone());
            }
            e
        } else if grouping && c.is_some() {
            call("any_value", vec![e])
        } else {
            e
        };
        items.push(SelectItem::Expr(e, Some(name)));
    }
    Carried::new(carried)
}

struct Cx<'a> {
    m: &'a VirtualMapping,
    params: &'a BTreeMap<String, Value>,
    opts: &'a TranslateOptions,
    binds: Vec<Value>,
    vars: Vec<(String, Var<'a>)>,
    counter: usize,
    /// Table references in the selects of the query's unions so far (`MAX_UNION_TABLE_REFS`).
    union_refs: usize,
    from: Option<TableRef>,
    joins: Vec<Join>,
    wh: Vec<SqlExpr>,
    /// Relationships already matched in the current `MATCH`: `(type, alias, table)`.
    clause_rels: Vec<(&'a str, String, &'a EdgeTable)>,
    /// One CTE per `WITH` (and the one-row `dual`, and each union of table combinations),
    /// shared by every `UNION` branch.
    ctes: Vec<(String, Vec<Select>)>,
    /// Per vertex table, the CTE of the keys the reader may read now (`then_and_now`).
    now_keys: BTreeMap<&'a str, String>,
    /// CTEs read more than once whose rows must be the same each time (`late_fetch`).
    materialized: Vec<String>,
    dual: bool,
    /// While translating an `OPTIONAL MATCH` sub-select: the enclosing scope, and the outer
    /// variables the pattern reused as `(name, alias of the inner copy)`.
    outer: Vec<(String, Var<'a>)>,
    corr: Vec<(String, String)>,
    reduce_locally: bool,
    agg_allowed: bool,
    in_agg: bool,
    /// Quantifier variables bound to the one label of `labels(n)` (`any(l IN labels(n) WHERE
    /// …)`), a constant or a union's label column, and the lambda parameters of list
    /// comprehensions and quantifiers; innermost last.
    consts: Vec<(String, E, Ty)>,
    /// Per link alias whose stored end is matched normalized: the functions (`lower`, `trim`).
    stored_norm: BTreeMap<String, &'a [String]>,
    /// The sort keys of a `WITH … ORDER BY` the current block reads directly, as its columns:
    /// `collect` keeps that order (DuckDB's `list` follows no input order at scale).
    input_order: Vec<(SqlExpr, bool)>,
}

/// The edge a node is reached through: its alias, its columns for that end, and the functions
/// a link's stored-end column goes through (`stored_key`).
type LinkCols<'s, 'a> = (&'s str, &'s [String], Option<&'a [String]>);

/// `e` through `functions`, innermost first.
fn normalized(e: SqlExpr, functions: Option<&[String]>) -> SqlExpr {
    functions
        .unwrap_or_default()
        .iter()
        .fold(e, |e, f| call(f, vec![e]))
}

fn table_column(name: &str, t: Tbl, with_acl: bool) -> OutputColumn {
    let props = props_of(t.props(), t.key())
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    match t {
        Tbl::V(v) => OutputColumn::Node {
            name: name.into(),
            label: v.label.clone(),
            key_width: v.key.len(),
            props,
            acl: with_acl && row_acl(v).is_some(),
        },
        Tbl::E(e) => OutputColumn::Rel {
            name: name.into(),
            rel_type: e.rel_type.clone(),
            key_width: e.key.len(),
            props,
            source_label: e.source.label.clone(),
            target_label: e.target.label.clone(),
        },
    }
}

fn output_column(f: &PField, with_acl: bool) -> OutputColumn {
    match f {
        PField::Node(name, v, _) => table_column(name, Tbl::V(v), with_acl),
        PField::Rel(name, e, _) => table_column(name, Tbl::E(e), with_acl),
        PField::Scalar(name, ..) => OutputColumn::Scalar { name: name.clone() },
        PField::Union { name, slices, .. } => OutputColumn::Union {
            name: name.clone(),
            slices: slices
                .iter()
                .map(|(t, _)| table_column(name, *t, with_acl))
                .collect(),
        },
    }
}

/// Bounds of one part of a query (between `UNION`s). DuckDB plans the SQL without looking at the
/// deadline, at a cost that grows with the square of the patterns and relationships, and refuses
/// deeper nesting only after planning it.
const MAX_CLAUSES: usize = 1000;
const MAX_PATTERNS: usize = 128;
const MAX_RELATIONSHIPS: usize = 64;

fn check_size(query: &Query) -> Res<()> {
    for clauses in std::iter::once(&query.clauses).chain(query.unions.iter().map(|(_, c)| c)) {
        let (mut patterns, mut relationships) = (0, 0);
        for clause in clauses {
            if let Clause::Match { patterns: p, .. } = clause {
                if p.iter().any(|p| p.shortest.is_some()) {
                    return unsup("shortestPath");
                }
                patterns += p.len();
                relationships += p.iter().map(|p| p.hops.len()).sum::<usize>();
            }
        }
        if clauses.len() > MAX_CLAUSES
            || patterns > MAX_PATTERNS
            || relationships > MAX_RELATIONSHIPS
        {
            return unsup("more than 1000 clauses, 128 patterns or 64 relationships in one query");
        }
    }
    Ok(())
}

pub fn translate(
    query: &Query,
    mapping: &VirtualMapping,
    params: &BTreeMap<String, Value>,
    options: &TranslateOptions,
) -> Result<Translation, TranslateError> {
    check_size(query)?;
    let mut cx = Cx {
        m: mapping,
        params,
        opts: options,
        binds: vec![],
        vars: vec![],
        counter: 0,
        union_refs: 0,
        from: None,
        joins: vec![],
        wh: vec![],
        clause_rels: vec![],
        ctes: vec![],
        now_keys: BTreeMap::new(),
        materialized: vec![],
        dual: false,
        outer: vec![],
        corr: vec![],
        reduce_locally: false,
        agg_allowed: false,
        in_agg: false,
        consts: vec![],
        stored_norm: BTreeMap::new(),
        input_order: vec![],
    };
    let (body, columns) = cx.branch(&query.clauses)?;
    let mut unions = vec![];
    for (all, clauses) in &query.unions {
        if query.unions.iter().any(|(a, _)| a != all) {
            return semantic("UNION and UNION ALL cannot be mixed".into());
        }
        let (select, cols) = cx.branch(clauses)?;
        let names = |c: &[OutputColumn]| -> Vec<String> {
            c.iter().map(|c| c.name().to_string()).collect()
        };
        if names(&cols) != names(&columns) {
            return semantic("all sub queries in a UNION must have the same field names".into());
        }
        if cols != columns {
            return unsup("UNION of differently shaped results");
        }
        unions.push((*all, select));
    }
    let mut query = SqlQuery {
        with: std::mem::take(&mut cx.ctes),
        materialized: std::mem::take(&mut cx.materialized),
        body,
        unions,
    };
    let scans = if options.warehouse.is_empty() {
        vec![]
    } else {
        // Under an ACL filter, a reference read through `bw_visible` is aggregated by the
        // warehouse only when its filter is pushed exactly (`Pred::AclExact`); the planner
        // never aggregates a reference whose filter stays local.
        crate::pushdown::plan(
            &mut query,
            mapping,
            &options.warehouse,
            &options.column_types,
            &options.aggregate_columns,
            &options.array_columns,
            &options.double_columns,
            &options.decimal_columns,
            &cx.binds,
            &options.key_values,
            options
                .visibility
                .as_ref()
                .filter(|_| options.visibility_filter),
        )
    };
    let mut binds = cx.binds;
    if scans.iter().any(|s| s.aggregate.is_some()) {
        binds = crate::pushdown::compact_binds(&mut query, &binds);
    }
    let sql = render(&query, &binds);
    Ok(Translation {
        sql,
        binds,
        columns,
        reduce_locally: cx.reduce_locally && !scans.is_empty(),
        scans,
    })
}

impl<'a> Cx<'a> {
    /// Translates one clause chain (a whole query, or one `UNION` part) into a `Select`.
    fn branch(&mut self, clauses: &[Clause]) -> Res<(Select, Vec<OutputColumn>)> {
        self.input_order.clear();
        self.from = None;
        self.joins.clear();
        self.wh.clear();
        self.vars.clear();
        self.clause_rels.clear();
        for (i, clause) in clauses.iter().enumerate() {
            match clause {
                Clause::Match {
                    optional: true,
                    patterns,
                    where_,
                } => self.optional_match(patterns, where_.as_ref())?,
                Clause::Match {
                    patterns, where_, ..
                } => self.match_clause(patterns, where_.as_ref())?,
                Clause::With(p) => self.with_clause(p)?,
                Clause::Call { .. } | Clause::Subquery { .. } => return unsup("CALL"),
                Clause::Unwind { expr, var } => self.unwind(expr, var)?,
                Clause::Merge { .. }
                | Clause::Create(_)
                | Clause::Set(_)
                | Clause::Remove(_)
                | Clause::Delete { .. } => return unsup("write clause"),
                Clause::Return(p) if i + 1 == clauses.len() => {
                    let pr = self.projection(p, false)?;
                    let columns = pr
                        .fields
                        .iter()
                        .map(|f| output_column(f, self.acl_on()))
                        .collect();
                    let select = self.late_fetch(pr.select, &pr.fields);
                    return Ok((select, columns));
                }
                Clause::Return(_) => return semantic("RETURN must be the last clause".into()),
            }
        }
        semantic("query must end with RETURN".into())
    }

    /// Late property fetch for a `RETURN … LIMIT` of whole nodes or relationships: the query
    /// runs as before but keeps only each entity's key columns (a materialised CTE, so every
    /// read of it sees the same rows), and the limited rows are joined back to their tables
    /// for every other column. Joins and sorts then never carry wide rows, which a full-table
    /// hash join with every column would (and run out of memory without spilling). The join
    /// is `LEFT` on the key, so an absent `OPTIONAL MATCH` entity (NULL key) and the slices of
    /// a union's other tables (NULL there) stay NULL. Keys are unique per table by the mapping
    /// contract (checked at `vgraph create`, but the source is live): a duplicate key violates
    /// it and may then return another row's properties, and the outer select repeats the
    /// LIMIT so it stays an upper bound. A vertex table is fetched through the same visibility
    /// filter as the CTE (`vertex_ref`), so a hidden duplicate is never read; snapshot and
    /// temporal text apply as to every table reference. The outer select re-sorts by the same
    /// sort keys, carried out of the CTE. Anything else keeps its SQL unchanged.
    // ponytail: DISTINCT and grouped RETURNs keep the wide form; add them if they show up at scale.
    fn late_fetch(&mut self, select: Select, fields: &[PField<'a>]) -> Select {
        // A warehouse scan joined back by key alone would fetch the whole table.
        if select.limit.is_none()
            || select.distinct
            || !select.group_by.is_empty()
            || !self.opts.warehouse.is_empty()
        {
            return select;
        }
        let acl = self.acl_on();
        let key_null = |i: usize| matches!(&select.items[i], SelectItem::Expr(SqlExpr::Null, _));
        // Per item: kept in the CTE (`None`), or read from fetch `i` as a column (or NULL).
        let mut plan: Vec<Option<(usize, Option<String>)>> = vec![];
        // Each fetch: the table and the item positions of its key.
        let mut fetch: Vec<(Tbl<'a>, Vec<usize>)> = vec![];
        for f in fields {
            let tables = match f {
                PField::Scalar(..) => {
                    plan.push(None);
                    continue;
                }
                PField::Node(_, v, _) => vec![Tbl::V(v)],
                PField::Rel(_, e, _) => vec![Tbl::E(e)],
                PField::Union { slices, .. } => {
                    plan.extend([None, None]);
                    slices.iter().map(|s| s.0).collect()
                }
            };
            for t in tables {
                let (start, es) = (plan.len(), entries(t, "", None, acl));
                if key_null(start) {
                    // A union slice the variable is never of: NULL columns, nothing to read.
                    plan.extend(es.iter().map(|_| None));
                    continue;
                }
                fetch.push((t, (start..start + t.key().len()).collect()));
                for (c, _, is_key) in es {
                    plan.push((!is_key).then(|| (fetch.len() - 1, c)));
                }
            }
        }
        if plan.iter().all(Option::is_none) {
            return select;
        }
        let names: Vec<String> = select
            .items
            .iter()
            .map(|i| match i {
                SelectItem::Expr(_, Some(a)) => a.clone(),
                _ => unreachable!("RETURN items are named"),
            })
            .collect();
        let (cte, k) = (self.cte("l"), self.alias("k"));
        let mut inner = select;
        let mut keep = vec![];
        for (item, p) in std::mem::take(&mut inner.items).into_iter().zip(&plan) {
            if p.is_none() {
                keep.push(item);
            }
        }
        let mut order = vec![];
        for (i, (e, desc)) in inner.order.iter().enumerate() {
            let carried = match e {
                SqlExpr::Column(None, a) => a.clone(),
                _ => {
                    let a = format!("bw:o{i}");
                    keep.push(SelectItem::Expr(e.clone(), Some(a.clone())));
                    a
                }
            };
            order.push((col(&k, &carried), *desc));
        }
        inner.items = keep;
        let limit = inner.limit.clone();
        self.ctes.push((cte.clone(), vec![inner]));
        self.materialized.push(cte.clone());
        let mut joins = vec![];
        let mut aliases = vec![];
        for (t, keys) in &fetch {
            let (f, x, d) = (self.alias("f"), self.alias("x"), self.alias("d"));
            // The table rows of the CTE's distinct keys, then a LEFT JOIN onto the CTE. DuckDB
            // estimates a LEFT JOIN as large as its bigger side and could build its hash table
            // over a whole table; the inner join over the few keys keeps both sides small.
            let dk = |j: usize| format!("bw:d{j}");
            let distinct = Select {
                distinct: true,
                ..select_of(
                    keys.iter()
                        .enumerate()
                        .map(|(j, &i)| SelectItem::Expr(col(&k, &names[i]), Some(dk(j))))
                        .collect(),
                    Some(TableRef {
                        name: cte.clone(),
                        alias: k.clone(),
                        at_version: None,
                    }),
                )
            };
            let (on, back): (Vec<_>, Vec<_>) = t
                .key()
                .iter()
                .zip(keys)
                .enumerate()
                .map(|(j, (c, &i))| {
                    (
                        bin(BinOp::Eq, col(&x, c), col(&d, &dk(j))),
                        bin(BinOp::Eq, col(&f, c), col(&k, &names[i])),
                    )
                })
                .unzip();
            let rows = Select {
                joins: vec![Join {
                    kind: JoinKind::Inner,
                    right: JoinSource::Sub(Box::new(distinct), d),
                    on: fold(BinOp::And, true, on),
                }],
                ..select_of(
                    vec![SelectItem::Star(vec![])],
                    Some(match t {
                        Tbl::V(v) => self.vertex_ref(v, &x),
                        Tbl::E(e) => self.edge_ref(e, cache_edge_table(e, false), &x),
                    }),
                )
            };
            joins.push(Join {
                kind: JoinKind::Left,
                right: JoinSource::Sub(Box::new(rows), f.clone()),
                on: fold(BinOp::And, true, back),
            });
            aliases.push(f);
        }
        let items = names
            .into_iter()
            .zip(plan)
            .map(|(n, p)| {
                let e = match p {
                    None => col(&k, &n),
                    Some((i, Some(c))) => col(&aliases[i], &c),
                    Some((_, None)) => SqlExpr::Null,
                };
                SelectItem::Expr(e, Some(n))
            })
            .collect();
        let from = TableRef {
            name: cte,
            alias: k,
            at_version: None,
        };
        Select {
            joins,
            order,
            limit,
            ..select_of(items, Some(from))
        }
    }

    /// `WITH` closes the current block as a CTE and opens a new one over it.
    fn with_clause(&mut self, p: &Projection) -> Res<()> {
        let Proj { mut select, fields } = self.projection(p, true)?;
        // Each sort key as a column of the CTE: an output column, or a hidden one.
        let mut keys = vec![];
        for (i, (e, desc)) in select.order.clone().into_iter().enumerate() {
            let column = match e {
                SqlExpr::Column(None, a) => a,
                e => {
                    let a = format!("bw:o{i}");
                    select.items.push(SelectItem::Expr(e, Some(a.clone())));
                    a
                }
            };
            keys.push((column, desc));
        }
        let w = self.open_cte(select, fields);
        self.input_order = keys.into_iter().map(|(c, d)| (col(&w, &c), d)).collect();
        // Cypher filters after ORDER BY / SKIP / LIMIT, i.e. on the projected rows.
        self.filter(p.where_.as_ref())
    }

    /// `UNWIND list AS var`: `WITH *, list AS var` whose `var` column is `unnest(list)`, one row
    /// per item (DuckDB's `unnest` in a select list drops the row of a null or empty list, as
    /// Cypher does). A value that is not a list is one row of itself.
    fn unwind(&mut self, expr: &Expr, var: &str) -> Res<()> {
        if expr.has_aggregate() {
            return semantic("aggregate functions are only allowed in WITH and RETURN".into());
        }
        if self.vars.iter().any(|(n, _)| n == var) {
            return semantic(format!("variable {var} already declared"));
        }
        self.ensure_from();
        let p = Projection {
            distinct: false,
            star: true,
            items: vec![brainwire_cypher::ast::ReturnItem {
                expr: expr.clone(),
                alias: Some(var.to_string()),
                text: var.to_string(),
            }],
            order: vec![],
            skip: None,
            limit: None,
            where_: None,
        };
        let Proj {
            mut select,
            mut fields,
        } = self.projection(&p, true)?;
        let (Some(PField::Scalar(_, ty, nullable, _)), Some(SelectItem::Expr(e, _))) =
            (fields.last_mut(), select.items.last_mut())
        else {
            return unsup("node or relationship used as a value");
        };
        let item = match *ty {
            Ty::Null => Some(Elem::Unknown),
            Ty::Tuple(_) => return unsup("list of values of different types"),
            Ty::Unknown => return unsup("UNWIND of a value of unknown type"),
            t => t.list_elem(),
        };
        if let Some(item) = item {
            *e = call("unnest", vec![std::mem::replace(e, SqlExpr::Null)]);
            *ty = item.ty();
            *nullable = true;
        }
        self.open_cte(select, fields);
        self.input_order.clear();
        Ok(())
    }

    /// The projected block as a CTE, and a new block over it (read as the returned alias).
    fn open_cte(&mut self, select: Select, fields: Vec<PField<'a>>) -> String {
        let (cte, w) = (self.cte("s"), self.alias("w"));
        self.ctes.push((cte.clone(), vec![select]));
        self.from = Some(TableRef {
            name: cte,
            alias: w.clone(),
            at_version: None,
        });
        self.joins.clear();
        self.wh.clear();
        self.clause_rels.clear();
        self.vars = bind_fields(fields, &w);
        w
    }

    fn filter(&mut self, where_: Option<&Expr>) -> Res<()> {
        let Some(w) = where_ else { return Ok(()) };
        // Each conjunct on its own: where false and null both drop the row, a float comparison
        // keeps the plain form a source can take.
        let mut parts = vec![];
        and_parts(w, &mut parts);
        for c in parts {
            let t = match c {
                Expr::Cmp(a, op, b)
                    if self.entity_var(a)?.is_none() && self.entity_var(b)?.is_none() =>
                {
                    let (a, b) = (self.expr(a)?, self.expr(b)?);
                    self.compare(*op, a, b, true)?
                }
                _ => self.expr(c)?,
            };
            // As the stored engine: a WHERE is a boolean or null (DuckDB would cast or fail).
            if let Ty::Known(k) = t.ty {
                if k != ScalarKind::Boolean {
                    return semantic(format!("expected boolean or null, found {}", kind_name(k)));
                }
            }
            if t.ty.composite() {
                return semantic("expected boolean or null, found a list or map".into());
            }
            let e = self.sx(t.e);
            let e = self.guarded(e, false);
            self.wh.push(e);
        }
        Ok(())
    }

    /// A block needs a source: the one-row `dual` CTE when no `MATCH` came before.
    fn ensure_from(&mut self) {
        if self.from.is_some() {
            return;
        }
        if !self.dual {
            self.dual = true;
            let one = SelectItem::Expr(SqlExpr::Bool(true), Some("d".into()));
            self.ctes
                .push((DUAL.into(), vec![select_of(vec![one], None)]));
        }
        let u = self.alias("u");
        self.from = Some(TableRef {
            name: DUAL.into(),
            alias: u,
            at_version: None,
        });
    }

    /// The current block as a select of `items`.
    fn close(&mut self, items: Vec<SelectItem>) -> Select {
        let wh = std::mem::take(&mut self.wh);
        Select {
            joins: std::mem::take(&mut self.joins),
            where_: (!wh.is_empty()).then(|| fold(BinOp::And, true, wh)),
            ..select_of(items, self.from.take())
        }
    }

    /// The pattern and its own `WHERE` become a sub-select that is `LEFT JOIN`ed on the
    /// identity of the variables it reuses; no match leaves the new variables NULL.
    fn optional_match(&mut self, patterns: &[Pattern], where_: Option<&Expr>) -> Res<()> {
        self.input_order.clear();
        self.ensure_from();
        let oalias = self.alias("o");
        self.outer = self.vars.clone();
        let saved = (
            std::mem::take(&mut self.from),
            std::mem::take(&mut self.joins),
            std::mem::take(&mut self.wh),
            std::mem::take(&mut self.vars),
            std::mem::take(&mut self.clause_rels),
        );
        let sub = self.optional_sub(patterns, where_, &oalias);
        (self.from, self.joins, self.wh, self.vars, self.clause_rels) = saved;
        self.outer.clear();
        self.corr.clear();
        let (right, on, new_vars) = sub?;
        self.joins.push(Join {
            kind: JoinKind::Left,
            right,
            on,
        });
        self.vars.extend(new_vars);
        Ok(())
    }

    /// One select per table combination (a CTE of their `UNION ALL` when there are several),
    /// each with the reused variables' identity for the join: the key of a node of one label,
    /// the label and entity id of a union.
    #[allow(clippy::type_complexity)]
    fn optional_sub(
        &mut self,
        patterns: &[Pattern],
        where_: Option<&Expr>,
        oalias: &str,
    ) -> Res<(JoinSource, SqlExpr, Vec<(String, Var<'a>)>)> {
        let combos = self.combos(patterns)?;
        let outer = self.outer.clone();
        if combos.is_empty() {
            // Joined on FALSE; the WHERE stays in the sub-select so its binds are used.
            let absent = self.absent(patterns, &outer);
            self.vars.extend(absent.clone());
            self.filter(where_)?;
            let one = SelectItem::Expr(SqlExpr::Bool(true), Some("present".into()));
            let sub = JoinSource::Sub(Box::new(self.close(vec![one])), oalias.into());
            return Ok((sub, SqlExpr::Bool(false), absent));
        }
        let slots = self.slots(patterns, &combos, &[], &outer);
        let (mut selects, mut on, mut fields) = (vec![], vec![], vec![]);
        for c in &combos {
            self.from = None;
            self.joins.clear();
            self.wh.clear();
            self.vars.clear();
            self.corr.clear();
            self.match_branch(patterns, where_, c)?;
            let mut items = vec![SelectItem::Expr(
                SqlExpr::Bool(true),
                Some("present".into()),
            )];
            on.clear();
            for (i, (name, inner)) in self.corr.clone().into_iter().enumerate() {
                let found = |vars: &[(String, Var<'a>)]| {
                    vars.iter()
                        .find(|(n, _)| *n == name)
                        .map(|(_, v)| v.clone())
                };
                let (Some(outer), Some(Var::Node { v, .. })) = (found(&outer), found(&self.vars))
                else {
                    continue;
                };
                match outer {
                    Var::Union(u) => {
                        let keys = v.key.iter().map(|k| col(&inner, k)).collect();
                        let label = self.bind(Value::Str(v.label.clone()));
                        let (jd, je) = (format!("jd{i}"), format!("je{i}"));
                        let label = SqlExpr::Cast(bx(label), "VARCHAR".into());
                        items.push(SelectItem::Expr(label, Some(jd.clone())));
                        items.push(SelectItem::Expr(entity_id_sql(keys), Some(je.clone())));
                        on.push(bin(BinOp::Eq, col(oalias, &jd), u.disc.clone()));
                        on.push(bin(BinOp::Eq, col(oalias, &je), u.eid.clone()));
                    }
                    Var::Node { v, alias, carried } => {
                        for (j, k) in v.key.iter().enumerate() {
                            let jk = format!("jk{i}_{j}");
                            items.push(SelectItem::Expr(col(&inner, k), Some(jk.clone())));
                            on.push(bin(
                                BinOp::Eq,
                                col(oalias, &jk),
                                vcol(&alias, carried.as_ref(), k),
                            ));
                        }
                    }
                    _ => {}
                }
            }
            fields = self.project_slots(&slots, &mut items)?;
            selects.push(self.close(items));
        }
        let right = if selects.len() == 1 {
            JoinSource::Sub(Box::new(selects.remove(0)), oalias.into())
        } else {
            self.charge_union(&selects)?;
            let name = self.cte("u");
            self.ctes.push((name.clone(), selects));
            JoinSource::Table(TableRef {
                name,
                alias: oalias.into(),
                at_version: None,
            })
        };
        Ok((
            right,
            fold(BinOp::And, true, on),
            bind_fields(fields, oalias),
        ))
    }

    fn alias(&mut self, prefix: &str) -> String {
        let a = format!("{prefix}{}", self.counter);
        self.counter += 1;
        a
    }

    /// A CTE name. The `:` keeps it out of the source's table names (mapping identifiers are
    /// `[A-Za-z0-9_]`), which a CTE of the same name would otherwise shadow.
    fn cte(&mut self, prefix: &str) -> String {
        format!("bw:{}", self.alias(prefix))
    }

    fn bind(&mut self, v: Value) -> SqlExpr {
        self.binds.push(v);
        SqlExpr::Bind(self.binds.len())
    }

    /// Materialises an expression, turning a pending value into a bind.
    fn sx(&mut self, e: E) -> SqlExpr {
        match e {
            E::Sql(s) => s,
            E::Val(Value::Null) => SqlExpr::Null,
            E::Val(v) => self.bind(v),
        }
    }

    /// The source table, or its `cached` copy when the transaction reads a cache.
    fn table_ref(&self, table: &str, cached: &str, alias: &str) -> TableRef {
        match &self.opts.cache {
            Some(db) if !self.opts.uncached.contains(table) => TableRef {
                name: format!("{db}.main.{cached}"),
                alias: alias.into(),
                at_version: None,
            },
            _ => TableRef {
                name: table.into(),
                alias: alias.into(),
                at_version: self.opts.snapshot,
            },
        }
    }

    /// The filter (and the ACL columns of a governed table) apply whenever the reader is
    /// restricted, governed graph or not.
    fn acl_on(&self) -> bool {
        self.opts.visibility_filter
    }

    /// `Some(true)`: every row of `v` is visible to the reader (unrestricted, or a constant ACL
    /// it passes); `Some(false)`: none is (a constant ACL it fails); `None`: decided per row.
    fn label_visible(&self, v: &VertexTable) -> Option<bool> {
        label_visible(v, self.opts)
    }

    /// The columns of `v` with no row, reading no table: a label the reader cannot see costs no
    /// scan, so neither its size nor a source error can reach the reader.
    fn empty_ref(&mut self, v: &VertexTable, alias: &str) -> TableRef {
        let types = self.opts.column_types.get(&v.table);
        let cols: BTreeSet<&String> = v.key.iter().chain(v.properties.values()).collect();
        let items = cols
            .into_iter()
            .map(|c| {
                let ty = match types.and_then(|t| t.get(c)) {
                    Some(ScalarKind::Boolean) => Some("BOOLEAN"),
                    Some(ScalarKind::Integer) => Some("BIGINT"),
                    Some(ScalarKind::Float) => Some("DOUBLE"),
                    Some(ScalarKind::String) => Some("VARCHAR"),
                    Some(ScalarKind::StringList) => Some("VARCHAR[]"),
                    None => None,
                };
                let e = match ty {
                    Some(t) => SqlExpr::Cast(bx(SqlExpr::Null), t.into()),
                    None => SqlExpr::Null,
                };
                SelectItem::Expr(e, Some(c.clone()))
            })
            .collect();
        let name = self.cte("e");
        let select = Select {
            where_: Some(SqlExpr::Bool(false)),
            ..select_of(items, None)
        };
        self.ctes.push((name.clone(), vec![select]));
        TableRef {
            name,
            alias: alias.into(),
            at_version: None,
        }
    }

    /// A table reference. Temporal columns read as their ISO-8601 text (`bw_iso`) and `filter`
    /// keeps only some rows; either makes it a CTE over the table, else it is the table itself.
    /// `cached` names the cache table read instead when the transaction has a cache.
    fn source_ref(
        &mut self,
        table: &str,
        cached: String,
        alias: &str,
        filter: Option<SqlExpr>,
    ) -> TableRef {
        // With a cache the map is keyed by the cache table (each copy holds its own columns).
        let key = if self.opts.cache.is_some() && !self.opts.uncached.contains(table) {
            &cached
        } else {
            table
        };
        let replace: Vec<(SqlExpr, String)> = self
            .opts
            .temporal
            .get(key)
            .into_iter()
            .flatten()
            .map(|c| {
                (
                    call("bw_iso", vec![SqlExpr::Column(None, c.clone())]),
                    c.clone(),
                )
            })
            .collect();
        if replace.is_empty() && filter.is_none() {
            return self.table_ref(table, &cached, alias);
        }
        let name = self.cte(if filter.is_some() { "v" } else { "t" });
        let from = Some(self.table_ref(table, &cached, ""));
        let select = Select {
            where_: filter,
            ..select_of(vec![SelectItem::Star(replace)], from)
        };
        self.ctes.push((name.clone(), vec![select]));
        TableRef {
            name,
            alias: alias.into(),
            at_version: None,
        }
    }

    /// An edge table reference. A link with `datetime_utc` properties keeps the rows where each
    /// is an instant: a row without one is no relationship, as a stored timeline writes none.
    fn edge_ref(&mut self, e: &EdgeTable, cached: String, alias: &str) -> TableRef {
        let instants: Vec<SqlExpr> = e
            .properties
            .values()
            .filter_map(|c| match computed(c) {
                Some(Computed::Utc(inner)) => Some(SqlExpr::IsNull(
                    bx(call(
                        "bw_utc",
                        vec![SqlExpr::Column(None, inner.to_string())],
                    )),
                    true,
                )),
                _ => None,
            })
            .collect();
        let mut filter = (!instants.is_empty()).then(|| fold(BinOp::And, true, instants));
        // H2: relationships from a table the reader may not read are none.
        if self.edge_blocked(e) {
            filter = Some(SqlExpr::Bool(false));
        }
        self.source_ref(&e.table, cached, alias, filter)
    }

    /// The reader may read none of the tables the relationship declares.
    fn edge_blocked(&self, e: &EdgeTable) -> bool {
        match (self.acl_on(), &e.sources, &self.opts.visibility) {
            (true, Some(sources), Some(v)) => !v.reads_tables(sources),
            _ => false,
        }
    }

    /// A vertex table reference. Under the filter it keeps only visible rows, so every join,
    /// `OPTIONAL MATCH`, count and aggregate sees visible nodes alone, and an edge survives only
    /// when both endpoints are visible.
    fn vertex_ref(&mut self, v: &'a VertexTable, alias: &str) -> TableRef {
        match self.label_visible(v) {
            None => {}
            Some(true) => {
                return self.source_ref(&v.table, cache_node_table(&v.table), alias, None);
            }
            Some(false) => return self.empty_ref(v, alias),
        }
        let column = |n: &str| SqlExpr::Column(None, n.to_string());
        let args = self.visible_args(v, &column);
        let visible = self.visible(v, args, true, &column);
        let cached = cache_node_table(&v.table);
        self.source_ref(&v.table, cached, alias, Some(visible))
    }

    /// Whether the reader may read a row of `v`, its columns read through `column` and `args` its
    /// [`Self::visible_args`]: at the
    /// snapshot read, and now too when that is an earlier one. `raw`: `column` reads the table
    /// itself, whose temporal columns are not text yet.
    fn visible(
        &mut self,
        v: &'a VertexTable,
        args: Vec<SqlExpr>,
        raw: bool,
        column: &dyn Fn(&str) -> SqlExpr,
    ) -> SqlExpr {
        let then = call("bw_visible", args);
        if !self.opts.then_and_now {
            return then;
        }
        let temporal = &self.opts.temporal;
        let dates = temporal
            .get(&v.table)
            .or_else(|| temporal.get(&cache_node_table(&v.table)));
        let key = |column: &dyn Fn(&str) -> SqlExpr, raw: bool| {
            let mut parts: Vec<SqlExpr> = v
                .key
                .iter()
                .map(|k| match raw && dates.is_some_and(|d| d.contains(k)) {
                    true => call("bw_iso", vec![column(k)]),
                    false => column(k),
                })
                .collect();
            match parts.len() {
                1 => parts.remove(0),
                _ => call("row", parts),
            }
        };
        let keys = match self.now_keys.get(v.table.as_str()) {
            Some(cte) => cte.clone(),
            None => {
                let col = |n: &str| SqlExpr::Column(None, n.to_string());
                // The source, never the cache: that holds the earlier snapshot.
                let from = TableRef {
                    name: v.table.clone(),
                    alias: String::new(),
                    at_version: self.opts.now,
                };
                let args = self.visible_args(v, &col);
                let select = Select {
                    where_: Some(call("bw_visible", args)),
                    ..select_of(
                        vec![SelectItem::Expr(key(&col, true), Some("key".into()))],
                        Some(from),
                    )
                };
                let cte = self.cte("n");
                self.ctes.push((cte.clone(), vec![select]));
                self.now_keys.insert(&v.table, cte.clone());
                cte
            }
        };
        bin(
            BinOp::And,
            then,
            SqlExpr::InKeys(bx(key(column, raw)), keys),
        )
    }

    /// The `bw_visible` arguments of a row of `v`, its columns read through `column`.
    fn visible_args(&mut self, v: &VertexTable, column: &dyn Fn(&str) -> SqlExpr) -> Vec<SqlExpr> {
        let c = |n: Option<&String>| n.map_or(SqlExpr::Null, |n| column(n));
        // No ACL columns: every argument is NULL, i.e. a row without ACL metadata.
        match &v.acl {
            Some(a) => {
                let mut args: Vec<SqlExpr> = a.node_columns().into_iter().map(c).collect();
                // A constant field is the same literal on every row.
                for (arg, k) in args.iter_mut().zip(a.constants()) {
                    match k {
                        Some(Value::List(l)) => {
                            let items = l.into_iter().map(|s| self.bind(s)).collect();
                            *arg = SqlExpr::Cast(bx(call("list_value", items)), "VARCHAR[]".into());
                        }
                        Some(s) => *arg = self.bind(s),
                        None => {}
                    }
                }
                args.push(match &a.document_id {
                    Some(d) => SqlExpr::IsNull(bx(c(Some(d))), true),
                    None => SqlExpr::Bool(false),
                });
                args
            }
            None => {
                let mut args = vec![SqlExpr::Null; 5];
                args.push(SqlExpr::Bool(false));
                args
            }
        }
    }

    /// H1. The visibility of every row-governed node in scope, as one condition, for
    /// [`Self::guarded`]; `None` when nothing in scope is filtered per row.
    fn guard(&mut self) -> Option<SqlExpr> {
        if !self.acl_on() {
            return None;
        }
        let nodes: Vec<(&'a VertexTable, String, Option<Carried>)> = self
            .vars
            .iter()
            .filter_map(|(_, var)| match var {
                Var::Node { v, alias, carried } => Some((*v, alias.clone(), carried.clone())),
                _ => None,
            })
            .collect();
        let mut parts = vec![];
        for (v, alias, carried) in nodes {
            // A stored endpoint has no ACL columns here: the stored engine judges it.
            if v.table == STORED_TABLE {
                continue;
            }
            if self.label_visible(v).is_none() {
                let args = self.visible_args(v, &|n| vcol(&alias, carried.as_ref(), n));
                // The absent node of an `OPTIONAL MATCH` hides nothing, and `n.x IS NULL` holds on
                // it: a row whose key and ACL columns are all NULL.
                let absent = carried.is_some().then(|| {
                    let key = vcol(&alias, carried.as_ref(), &v.key[0]);
                    let columns = args
                        .iter()
                        .filter(|a| matches!(a, SqlExpr::Column(..)))
                        .cloned();
                    let nulls = std::iter::once(key).chain(columns);
                    let nulls = nulls.map(|c| SqlExpr::IsNull(bx(c), false)).collect();
                    fold(BinOp::And, true, nulls)
                });
                let visible = self.visible(v, args, false, &|n| vcol(&alias, carried.as_ref(), n));
                parts.push(match absent {
                    Some(absent) => bin(BinOp::Or, visible, absent),
                    None => visible,
                });
            }
        }
        (!parts.is_empty()).then(|| fold(BinOp::And, true, parts))
    }

    /// H1. `e` evaluated only on visible rows. DuckDB pushes a filter down next to the
    /// visibility filter and reorders the conjuncts by cost, so a user expression would run on
    /// hidden rows first, and its overflow or conversion error quotes their values. `CASE`
    /// evaluates its result only where its condition holds, whatever the plan. A plain
    /// comparison of columns and values cannot fail and keeps its pushdown.
    fn guarded(&mut self, e: SqlExpr, always: bool) -> SqlExpr {
        if !always && cannot_fail(&e) {
            return e;
        }
        match self.guard() {
            Some(g) => SqlExpr::Case {
                operand: None,
                whens: vec![(g, e)],
                else_: None,
            },
            None => e,
        }
    }

    fn column_ty(&self, table: &str, column: &str) -> Ty {
        if let Some(k) = computed_kind(column) {
            return Ty::Known(k);
        }
        self.opts
            .column_types
            .get(table)
            .and_then(|t| t.get(column))
            .map_or(Ty::Unknown, |k| Ty::Known(*k))
    }

    fn var(&self, name: &str) -> Res<Var<'a>> {
        match self.vars.iter().find(|(n, _)| n == name) {
            Some((_, v)) => Ok(v.clone()),
            None if self.outer.iter().any(|(n, _)| n == name) => {
                unsup("variable outside the pattern in OPTIONAL MATCH")
            }
            None => semantic(format!("unknown variable {name}")),
        }
    }

    // ---- patterns -------------------------------------------------------------------------

    /// A clause binds each table combination its patterns allow (`expand`): one is a plain
    /// join on the current block; none matches nothing; several are a CTE with one select per
    /// combination (`UNION ALL`), each over a copy of the block, that the next clauses read.
    fn match_clause(&mut self, patterns: &[Pattern], where_: Option<&Expr>) -> Res<()> {
        self.input_order.clear();
        let combos = self.combos(patterns)?;
        match combos.as_slice() {
            [c] => return self.match_branch(patterns, where_, c),
            [] => {
                self.ensure_from();
                self.wh.push(SqlExpr::Bool(false));
                let absent = self.absent(patterns, &self.vars);
                self.vars.extend(absent);
                return self.filter(where_);
            }
            _ => {}
        }
        let block = (
            self.from.clone(),
            self.joins.clone(),
            self.wh.clone(),
            self.vars.clone(),
        );
        let slots = self.slots(patterns, &combos, &block.3, &[]);
        let (mut selects, mut fields) = (vec![], vec![]);
        for c in &combos {
            (self.from, self.joins, self.wh, self.vars) = block.clone();
            self.match_branch(patterns, where_, c)?;
            let mut items = vec![];
            fields = self.project_slots(&slots, &mut items)?;
            if items.is_empty() {
                // No named variable: the rows still count.
                items.push(SelectItem::Expr(SqlExpr::Bool(true), Some("bw:row".into())));
            }
            selects.push(self.close(items));
        }
        self.charge_union(&selects)?;
        let (name, w) = (self.cte("u"), self.alias("w"));
        self.ctes.push((name.clone(), selects));
        self.from = Some(TableRef {
            name,
            alias: w.clone(),
            at_version: None,
        });
        self.joins.clear();
        self.wh.clear();
        self.vars = bind_fields(fields, &w);
        Ok(())
    }

    /// Counts a union's table references against `MAX_UNION_TABLE_REFS`: DuckDB's memory for
    /// such a plan grows with them even over tiny tables.
    fn charge_union(&mut self, selects: &[Select]) -> Res<()> {
        fn refs(s: &Select) -> usize {
            let joined = s.joins.iter().map(|j| match &j.right {
                JoinSource::Table(_) => 1,
                JoinSource::Sub(sub, _) => refs(sub),
            });
            usize::from(s.from.is_some()) + joined.sum::<usize>()
        }
        self.union_refs += selects.iter().map(refs).sum::<usize>();
        if self.union_refs > MAX_UNION_TABLE_REFS {
            return Err(TOO_MANY);
        }
        Ok(())
    }

    /// One combination of a clause, joined onto the current block.
    fn match_branch(
        &mut self,
        patterns: &[Pattern],
        where_: Option<&Expr>,
        c: &Combo<'a>,
    ) -> Res<()> {
        self.clause_rels.clear();
        self.restrict(patterns, c);
        for (i, p) in patterns.iter().enumerate() {
            self.pattern(p, &c.nodes[i], &c.hops[i])?;
        }
        self.filter(where_)
    }

    fn combos(&self, patterns: &[Pattern]) -> Res<Vec<Combo<'a>>> {
        // The tables each node variable already has, from earlier clauses or the scope
        // enclosing an OPTIONAL MATCH.
        let mut bound = BTreeMap::new();
        for np in patterns.iter().flat_map(node_pats) {
            let Some(name) = &np.var else { continue };
            let Some((_, var)) = self.vars.iter().chain(&self.outer).find(|(n, _)| n == name)
            else {
                continue;
            };
            let tables = match var {
                Var::Node { v, .. } => vec![*v],
                Var::Union(u) if !u.rel => u
                    .slices
                    .iter()
                    .filter_map(|(t, ..)| match t {
                        Tbl::V(v) => Some(*v),
                        Tbl::E(_) => None,
                    })
                    .collect(),
                Var::Rel { .. } | Var::Union(_) => {
                    return semantic(format!("variable {name} is a relationship"))
                }
                Var::Scalar { .. } => return semantic(format!("variable {name} is not a node")),
            };
            bound.insert(name.clone(), tables);
        }
        combinations(self.m, patterns, &bound)
    }

    /// In one combination a union variable the patterns reuse is of one table: keep the rows of
    /// that label and read the variable as that table.
    fn restrict(&mut self, patterns: &[Pattern], c: &Combo<'a>) {
        for (p, pat) in patterns.iter().enumerate() {
            for (np, v) in node_pats(pat).zip(&c.nodes[p]) {
                let Some(name) = &np.var else { continue };
                let Some(at) = self.vars.iter().position(|(n, _)| n == name) else {
                    continue;
                };
                let Var::Union(u) = &self.vars[at].1 else {
                    continue;
                };
                let disc = u.disc.clone();
                let Some((alias, carried)) = self.vars[at].1.source(Tbl::V(v)) else {
                    continue;
                };
                self.vars[at].1 = Var::Node { v, alias, carried };
                let label = self.bind(Value::Str(v.label.clone()));
                self.wh.push(bin(BinOp::Eq, disc, label));
            }
        }
    }

    /// The named variables of `patterns` outside `scope`, bound as absent.
    fn absent(&self, patterns: &[Pattern], scope: &[(String, Var<'a>)]) -> Vec<(String, Var<'a>)> {
        let mut out: Vec<(String, Var<'a>)> = vec![];
        for p in patterns {
            let rels = p.hops.iter().map(|(r, _)| (&r.var, true));
            for (name, rel) in node_pats(p).map(|n| (&n.var, false)).chain(rels) {
                let Some(name) = name else { continue };
                if !scope.iter().chain(&out).any(|(n, _)| n == name) {
                    out.push((name.clone(), absent(rel)));
                }
            }
        }
        out
    }

    /// The layout of the variables a clause leaves bound: those of `base` keep theirs, those the
    /// patterns bind (except the ones in `outer`) take the tables of every combination, a union
    /// when there are several.
    fn slots(
        &self,
        patterns: &[Pattern],
        combos: &[Combo<'a>],
        base: &[(String, Var<'a>)],
        outer: &[(String, Var<'a>)],
    ) -> Vec<(String, Slot<'a>)> {
        let mut out: Vec<(String, Slot<'a>)> =
            base.iter().map(|(n, v)| (n.clone(), slot_of(v))).collect();
        let order = |t: &Tbl| match t {
            Tbl::V(v) => self.m.nodes.iter().position(|x| x.label == v.label),
            Tbl::E(e) => self.m.edges.iter().position(|x| x.rel_type == e.rel_type),
        };
        let mut add = |name: &Option<String>, rel: bool, found: Vec<Tbl<'a>>| {
            let Some(name) = name else { return };
            if outer.iter().any(|(n, _)| n == name) {
                return;
            }
            let mut tables: Vec<Tbl<'a>> = vec![];
            for t in found {
                if !tables.iter().any(|x| x.same(t)) {
                    tables.push(t);
                }
            }
            tables.sort_by_key(order);
            let slot = Slot::Tables {
                union: tables.len() > 1,
                tables,
                rel,
            };
            match out.iter_mut().find(|(n, _)| n == name) {
                Some(s) => s.1 = slot,
                None => out.push((name.clone(), slot)),
            }
        };
        for (p, pat) in patterns.iter().enumerate() {
            for (i, np) in node_pats(pat).enumerate() {
                add(
                    &np.var,
                    false,
                    combos.iter().map(|c| Tbl::V(c.nodes[p][i])).collect(),
                );
                if let Some((rel, _)) = pat.hops.get(i) {
                    add(
                        &rel.var,
                        true,
                        combos.iter().map(|c| Tbl::E(c.hops[p][i].edge)).collect(),
                    );
                }
            }
        }
        out
    }

    /// Projects every slot's variable, in a `WITH`-style carried layout.
    fn project_slots(
        &mut self,
        slots: &[(String, Slot<'a>)],
        items: &mut Vec<SelectItem>,
    ) -> Res<Vec<PField<'a>>> {
        let mut fields = vec![];
        for (name, slot) in slots {
            let var = self.var(name)?;
            fields.push(self.project(name, &var, slot, true, false, items, &mut vec![])?);
        }
        Ok(fields)
    }

    /// Appends variable `var` to a projection as `slot`: a scalar's column, the columns of the
    /// variable's one table, or a union: label (type) and entity id, then one column group per
    /// table, NULL where the variable is not of it. Grouping keeps one row per key (per label
    /// and entity id for a union) and carries every other column along.
    #[allow(clippy::too_many_arguments)]
    fn project(
        &mut self,
        name: &str,
        var: &Var<'a>,
        slot: &Slot<'a>,
        with: bool,
        grouping: bool,
        items: &mut Vec<SelectItem>,
        group_by: &mut Vec<SqlExpr>,
    ) -> Res<PField<'a>> {
        let acl = self.acl_on();
        let tables = match (slot, var) {
            (
                Slot::Scalar,
                Var::Scalar {
                    alias,
                    column,
                    ty,
                    nullable,
                },
            ) => {
                let w = format!("w{}", items.len());
                items.push(SelectItem::Expr(col(alias, column), Some(w.clone())));
                return Ok(PField::Scalar(name.into(), *ty, *nullable, w));
            }
            (Slot::Tables { tables, union, rel }, _) => (tables, *union, *rel),
            _ => return semantic(format!("variable {name} changed kind")),
        };
        let (tables, union, rel) = tables;
        if !union {
            let t = tables[0];
            let Some((alias, carried)) = var.source(t) else {
                return semantic(format!("variable {name} is not a {}", t.name()));
            };
            let c = push_entries(
                entries(t, &alias, carried.as_ref(), acl),
                with,
                grouping,
                items,
                group_by,
            );
            return Ok(match t {
                Tbl::V(v) => PField::Node(name.into(), v, c),
                Tbl::E(e) => PField::Rel(name.into(), e, c),
            });
        }
        let (disc, eid) = self.identity(var);
        let head = vec![
            (Some(DISC.into()), disc, true),
            (Some(EID.into()), eid, true),
        ];
        let head = push_entries(head, with, grouping, items, group_by);
        let mut slices = vec![];
        for &t in tables {
            let cols = match var.source(t) {
                Some((alias, carried)) => entries(t, &alias, carried.as_ref(), acl)
                    .into_iter()
                    .map(|(c, e, _)| (c, e, false))
                    .collect(),
                None => entries(t, "", None, acl)
                    .into_iter()
                    .map(|(c, _, _)| (c, SqlExpr::Null, false))
                    .collect(),
            };
            slices.push((t, push_entries(cols, with, grouping, items, group_by)));
        }
        let pos = |k: &str| head.get(k).cloned().unwrap_or_default();
        Ok(PField::Union {
            name: name.into(),
            disc: pos(DISC),
            eid: pos(EID),
            slices,
            rel,
        })
    }

    /// The label (type) and entity id text of a node or relationship variable.
    fn identity(&mut self, var: &Var<'a>) -> (SqlExpr, SqlExpr) {
        let (t, alias, carried) = match var {
            Var::Union(u) => return (u.disc.clone(), u.eid.clone()),
            Var::Node { v, alias, carried } => (Tbl::V(v), alias, carried),
            Var::Rel { e, alias, carried } => (Tbl::E(e), alias, carried),
            Var::Scalar { .. } => return (SqlExpr::Null, SqlExpr::Null),
        };
        let keys: Vec<SqlExpr> = t
            .key()
            .iter()
            .map(|k| vcol(alias, carried.as_ref(), k))
            .collect();
        let label = self.bind(Value::Str(t.name().into()));
        let label = SqlExpr::Cast(bx(label), "VARCHAR".into());
        (null_if_absent(keys[0].clone(), label), entity_id_sql(keys))
    }

    /// What a node or relationship counts as in `count(x)`: its key (a union's label and entity
    /// id), NULL when it is absent.
    fn ident(&mut self, var: &Var<'a>) -> Option<SqlExpr> {
        if let Var::Union(u) = var {
            // A label has no `:`, so `label:id` is one value per node.
            let sep = self.bind(Value::Str(":".into()));
            let head = bin(BinOp::Concat, u.disc.clone(), sep);
            return Some(bin(BinOp::Concat, head, u.eid.clone()));
        }
        let (alias, carried, key) = match var {
            Var::Node { v, alias, carried } => (alias, carried, &v.key),
            Var::Rel { e, alias, carried } => (alias, carried, &e.key),
            _ => return None,
        };
        let keys: Vec<SqlExpr> = key
            .iter()
            .map(|k| vcol(alias, carried.as_ref(), k))
            .collect();
        if keys.len() == 1 {
            return keys.into_iter().next();
        }
        Some(entity_id_sql(keys))
    }

    /// `labels(n)` of a node variable: its one label (a constant, or a union's label column),
    /// and an expression that is NULL exactly when the variable is an unmatched `OPTIONAL
    /// MATCH` one.
    fn label_list(&self, e: &Expr) -> Res<Option<(E, SqlExpr)>> {
        let Expr::Call { name, args, .. } = e else {
            return Ok(None);
        };
        let (true, [Expr::Var(v)]) = (name.eq_ignore_ascii_case("labels"), args.as_slice()) else {
            return Ok(None);
        };
        Ok(node_label(&self.var(v)?))
    }

    /// An edge table read in both orientations, for an undirected hop over a self-typed edge:
    /// `bw:s<i>` / `bw:t<i>` are the near and far endpoint columns of each orientation, the
    /// table's own columns (and so the relationship's source, target and properties) stay as
    /// stored; no mapped column can take these names (a `:` is not an identifier character). A self-loop is one row, like the stored graph returns it. The two orientations
    /// are the rows of the table paired with 0 and 1 (`UNNEST`), then filtered.
    fn symmetric_edge(&mut self, e: &'a EdgeTable) -> String {
        let table = self.edge_ref(e, cache_edge_table(e, false), "");
        let ints = [0, 1].map(|i| SqlExpr::Cast(bx(self.bind(Value::Int(i))), "BIGINT".into()));
        let both = self.cte("x");
        let items = vec![
            SelectItem::Star(vec![]),
            SelectItem::Expr(
                call("unnest", vec![call("list_value", ints.to_vec())]),
                Some("bw:o".into()),
            ),
        ];
        self.ctes
            .push((both.clone(), vec![select_of(items, Some(table))]));
        let column = |c: &String| SqlExpr::Column(None, c.clone());
        let forward = bin(
            BinOp::Eq,
            SqlExpr::Column(None, "bw:o".into()),
            self.bind(Value::Int(0)),
        );
        let pick = |a: &String, b: &String| SqlExpr::Case {
            operand: None,
            whens: vec![(forward.clone(), column(a))],
            else_: Some(bx(column(b))),
        };
        let mut items = vec![SelectItem::Star(vec![])];
        let mut apart = vec![];
        for (i, (s, t)) in e.source.columns.iter().zip(&e.target.columns).enumerate() {
            items.push(SelectItem::Expr(pick(s, t), Some(format!("bw:s{i}"))));
            items.push(SelectItem::Expr(pick(t, s), Some(format!("bw:t{i}"))));
            apart.push(bin(BinOp::Ne, column(s), column(t)));
        }
        let name = self.cte("y");
        let from = TableRef {
            name: both,
            alias: String::new(),
            at_version: None,
        };
        let select = Select {
            where_: Some(bin(
                BinOp::Or,
                forward.clone(),
                fold(BinOp::Or, false, apart),
            )),
            ..select_of(items, Some(from))
        };
        self.ctes.push((name.clone(), vec![select]));
        name
    }

    fn pattern(&mut self, p: &Pattern, nodes: &[&'a VertexTable], hops: &[Hop<'a>]) -> Res<()> {
        let (mut cur, mut near_alias) = self.node(&p.start, nodes[0], None)?;
        for (i, (((rel, to), h), v)) in p.hops.iter().zip(hops).zip(&nodes[1..]).enumerate() {
            let e = h.edge;
            // A link's stored-end column, normalized when its `stored_key` says so.
            let norm = self.opts.normalize.get(&e.rel_type).map(Vec::as_slice);
            let near_norm = norm.filter(|_| nodes[i].table == STORED_TABLE);
            let far_norm = norm.filter(|_| v.table == STORED_TABLE);
            let (n, f) = (h.near(), h.far());
            // The relationship is read from the row of its near node itself: same table, keyed
            // by the node's key, read whole (no cache copy, which holds only the node's
            // columns, and no edge filter). Joining the table to itself on its key would read
            // the source twice (a warehouse scan or a remote Delta table each time).
            let same_row = near_alias.take().filter(|_| {
                !h.both
                    && e.table == nodes[i].table
                    && n.columns == nodes[i].key
                    && near_norm.is_none()
                    // A label the reader cannot see is an empty stand-in of the node's columns.
                    && self.label_visible(nodes[i]) != Some(false)
                    && !self.edge_blocked(e)
                    && (self.opts.cache.is_none() || self.opts.uncached.contains(&e.table))
                    // A warehouse reads the self-join as one grouped statement (`pushdown`);
                    // a single scan of the row would fetch every row to aggregate locally.
                    && !self.opts.warehouse.contains(&e.table)
                    && !e
                        .properties
                        .values()
                        .any(|c| matches!(computed(c), Some(Computed::Utc(_))))
            });
            let ralias = same_row.clone().unwrap_or_else(|| self.alias("r"));
            let (ncols, fcols, edges) = if let Some(alias) = &same_row {
                let t = TableRef {
                    name: alias.clone(),
                    alias: alias.clone(),
                    at_version: None,
                };
                (n.columns.clone(), f.columns.clone(), t)
            } else if h.both {
                let cte = self.symmetric_edge(e);
                let name = |p: &str| -> Vec<String> {
                    (0..n.columns.len()).map(|i| format!("bw:{p}{i}")).collect()
                };
                let t = TableRef {
                    name: cte,
                    alias: ralias.clone(),
                    at_version: None,
                };
                (name("s"), name("t"), t)
            } else {
                // The copy sorted by the endpoint the join reads: its row groups prune.
                let cached = cache_edge_table(e, std::ptr::eq(n, &e.target));
                let t = self.edge_ref(e, cached, &ralias);
                (n.columns.clone(), f.columns.clone(), t)
            };
            let on = fold(
                BinOp::And,
                true,
                ncols
                    .iter()
                    .zip(&cur)
                    .map(|(ec, kc)| {
                        bin(
                            BinOp::Eq,
                            normalized(col(&ralias, ec), near_norm),
                            kc.clone(),
                        )
                    })
                    .collect(),
            );
            if same_row.is_none() {
                self.joins.push(Join {
                    kind: JoinKind::Inner,
                    right: JoinSource::Table(edges),
                    on,
                });
            }
            for k in &e.key {
                self.wh.push(SqlExpr::IsNull(bx(col(&ralias, k)), true));
            }
            // Relationships of one type inside one MATCH are pairwise distinct by key.
            for (ty, other, oe) in &self.clause_rels {
                if *ty == e.rel_type {
                    let differs = e
                        .key
                        .iter()
                        .zip(&oe.key)
                        .map(|(a, b)| bin(BinOp::Ne, col(&ralias, a), col(other, b)))
                        .collect();
                    self.wh.push(fold(BinOp::Or, false, differs));
                }
            }
            self.clause_rels.push((&e.rel_type, ralias.clone(), e));
            if let Some(name) = &rel.var {
                if self.vars.iter().chain(&self.outer).any(|(n, _)| n == name) {
                    return semantic(format!("variable {name} is already bound"));
                }
                self.vars.push((
                    name.clone(),
                    Var::Rel {
                        e,
                        alias: ralias.clone(),
                        carried: None,
                    },
                ));
            }
            let var = Var::Rel {
                e,
                alias: ralias.clone(),
                carried: None,
            };
            for (k, v) in &rel.props {
                let lhs = self.prop_tx(&var, k)?;
                let rhs = self.expr(v)?;
                let c = self.cmp(CmpOp::Eq, lhs, rhs)?;
                let c = self.sx(c.e);
                self.wh.push(c);
            }
            (cur, near_alias) = self.node(to, v, Some((&ralias, &fcols, far_norm)))?;
        }
        Ok(())
    }

    /// Introduces (or reuses) the node `np` as table `v`, which its combination chose; `link`
    /// ties its key to the columns of an edge alias. Returns its key columns as SQL, and the
    /// alias of the table reference it introduced (`None` for a bound or stored node).
    fn node(
        &mut self,
        np: &NodePat,
        v: &'a VertexTable,
        link: Option<LinkCols<'_, 'a>>,
    ) -> Res<(Vec<SqlExpr>, Option<String>)> {
        let mut fresh = None;
        let bound = np
            .var
            .as_ref()
            .and_then(|n| self.vars.iter().find(|(x, _)| x == n))
            .map(|(_, v)| v.clone());
        let (alias, carried) = match bound {
            Some(Var::Node { alias, carried, .. }) => {
                if let Some((ea, cols, norm)) = link {
                    let bound = self.stored_norm.get(&alias).copied();
                    for (kc, ec) in v.key.iter().zip(cols) {
                        self.wh.push(bin(
                            BinOp::Eq,
                            normalized(vcol(&alias, carried.as_ref(), kc), bound),
                            normalized(col(ea, ec), norm),
                        ));
                    }
                }
                (alias, carried)
            }
            // `combos` refused relationships and scalars, and `restrict` resolved unions.
            Some(_) => {
                return semantic(format!(
                    "variable {} is not a node",
                    np.var.as_deref().unwrap_or("")
                ))
            }
            None if v.table == STORED_TABLE => {
                let Some((ea, cols, norm)) = link else {
                    return unsup("a stored node outside a link");
                };
                if let Some(f) = norm {
                    self.stored_norm.insert(ea.to_string(), f);
                }
                let carried: Carried =
                    std::rc::Rc::new(v.key.iter().cloned().zip(cols.iter().cloned()).collect());
                for c in cols {
                    self.wh.push(SqlExpr::IsNull(bx(col(ea, c)), true));
                }
                let keyed = self
                    .opts
                    .stored_var
                    .as_ref()
                    .is_none_or(|v| np.var.as_ref() == Some(v));
                match self.opts.stored_keys.as_ref().filter(|_| keyed) {
                    Some(StoredKeys::Binds(keys)) => {
                        let list = keys.iter().map(|k| self.bind(k.clone())).collect();
                        let key = normalized(col(ea, &cols[0]), norm);
                        self.wh.push(SqlExpr::In(bx(key), list));
                    }
                    Some(StoredKeys::Table(t)) => {
                        let key = normalized(col(ea, &cols[0]), norm);
                        self.wh.push(SqlExpr::InKeys(bx(key), t.clone()));
                    }
                    None => {}
                }
                if let Some(n) = &np.var {
                    self.vars.push((
                        n.clone(),
                        Var::Node {
                            v,
                            alias: ea.to_string(),
                            carried: Some(carried.clone()),
                        },
                    ));
                }
                (ea.to_string(), Some(carried))
            }
            None => {
                let alias = self.alias("n");
                let t = self.vertex_ref(v, &alias);
                if self.from.is_none() {
                    self.from = Some(t);
                } else {
                    let on = match link {
                        Some((ea, cols, _)) => fold(
                            BinOp::And,
                            true,
                            v.key
                                .iter()
                                .zip(cols)
                                .map(|(kc, ec)| bin(BinOp::Eq, col(&alias, kc), col(ea, ec)))
                                .collect(),
                        ),
                        None => SqlExpr::Bool(true),
                    };
                    self.joins.push(Join {
                        kind: JoinKind::Inner,
                        right: JoinSource::Table(t),
                        on,
                    });
                }
                for k in &v.key {
                    self.wh.push(SqlExpr::IsNull(bx(col(&alias, k)), true));
                }
                if let Some(n) = &np.var {
                    // In an OPTIONAL MATCH sub-select a reused outer node is scanned again and
                    // correlated.
                    if self.outer.iter().any(|(x, _)| x == n) {
                        self.corr.push((n.clone(), alias.clone()));
                    }
                    self.vars.push((
                        n.clone(),
                        Var::Node {
                            v,
                            alias: alias.clone(),
                            carried: None,
                        },
                    ));
                }
                fresh = Some(alias.clone());
                (alias, None)
            }
        };
        let var = Var::Node {
            v,
            alias: alias.clone(),
            carried: carried.clone(),
        };
        for (k, e) in &np.props {
            let lhs = self.prop_tx(&var, k)?;
            let rhs = self.expr(e)?;
            let c = self.cmp(CmpOp::Eq, lhs, rhs)?;
            let c = self.sx(c.e);
            self.wh.push(c);
        }
        let norm = self.stored_norm.get(&alias).copied();
        let key = v
            .key
            .iter()
            .map(|k| normalized(vcol(&alias, carried.as_ref(), k), norm))
            .collect();
        Ok((key, fresh))
    }

    // ---- expressions ----------------------------------------------------------------------

    fn prop_tx(&self, var: &Var<'a>, name: &str) -> Res<Tx> {
        let string = Ty::Known(ScalarKind::String);
        let (alias, carried, table, key, props) = match var {
            Var::Node { v, alias, carried } => {
                (alias, carried.as_ref(), &v.table, &v.key, &v.properties)
            }
            Var::Rel { e, alias, carried } => {
                (alias, carried.as_ref(), &e.table, &e.key, &e.properties)
            }
            Var::Scalar { .. } => return Ok(Tx::null()),
            Var::Union(u) if name == "entity_id" => {
                return Ok(Tx::sql(u.eid.clone(), string, true))
            }
            // Only the row's own table has non-NULL columns: the first non-NULL one is it.
            Var::Union(u) => {
                let (mut parts, mut ty) = (vec![], Ty::Unknown);
                for (t, alias, carried) in &u.slices {
                    let found = props_of(t.props(), t.key())
                        .into_iter()
                        .find(|(n, _)| n == name);
                    let Some((_, c)) = found else { continue };
                    let cty = self.column_ty(t.table(), &c);
                    if let (Ty::Known(a), Ty::Known(b)) = (ty, cty) {
                        if a != b {
                            return unsup("property with different types across labels");
                        }
                    }
                    if cty != Ty::Unknown {
                        ty = cty;
                    }
                    parts.push(vcol(alias, Some(carried), &c));
                }
                return Ok(match parts.len() {
                    0 => Tx::null(),
                    1 => Tx::sql(parts.remove(0), ty, true),
                    _ => Tx::sql(call("coalesce", parts), ty, true),
                });
            }
        };
        if name == "entity_id" {
            // A link's stored end matched by a normalized property: its key is the normalized
            // column (an edge alias, so no virtual node shares the entry).
            let stored = matches!(var, Var::Node { v, .. } if v.table == STORED_TABLE);
            let norm = self
                .stored_norm
                .get(alias.as_str())
                .copied()
                .filter(|_| stored);
            let keys = key
                .iter()
                .map(|k| normalized(vcol(alias, carried, k), norm))
                .collect();
            return Ok(Tx::sql(entity_id_sql(keys), string, true));
        }
        Ok(
            match props_of(props, key).into_iter().find(|(n, _)| n == name) {
                Some((_, c)) => Tx::sql(vcol(alias, carried, &c), self.column_ty(table, &c), true),
                None => Tx::null(),
            },
        )
    }

    /// `null` when a nullable operand is null, else `tail`.
    fn null_or(&mut self, ops: Vec<Tx>, tail: SqlExpr) -> SqlExpr {
        let checks: Vec<SqlExpr> = ops
            .into_iter()
            .filter(|t| t.nullable)
            .filter_map(|t| match t.e {
                E::Sql(s) => Some(SqlExpr::IsNull(bx(s), false)),
                E::Val(_) => None,
            })
            .collect();
        if checks.is_empty() {
            return tail;
        }
        SqlExpr::Case {
            operand: None,
            whens: vec![(fold(BinOp::Or, false, checks), SqlExpr::Null)],
            else_: Some(bx(tail)),
        }
    }

    fn cmp(&mut self, op: CmpOp, a: Tx, b: Tx) -> Res<Tx> {
        self.compare(op, a, b, false)
    }

    /// `filter`: a WHERE conjunct, where false stands for null.
    fn compare(&mut self, op: CmpOp, a: Tx, b: Tx, filter: bool) -> Res<Tx> {
        if a.ty == Ty::Null || b.ty == Ty::Null {
            return Ok(Tx::null());
        }
        // DuckDB compares lists with a null item as known, and structs field by field.
        if a.ty.composite() || b.ty.composite() {
            return unsup("comparison of lists or maps");
        }
        Ok(self.compare_scalar(op, a, b, filter))
    }

    fn compare_scalar(&mut self, op: CmpOp, a: Tx, b: Tx, filter: bool) -> Tx {
        if !compatible(a.ty, b.ty) {
            let tail = match op {
                CmpOp::Eq => SqlExpr::Bool(false),
                CmpOp::Ne => SqlExpr::Bool(true),
                _ => return Tx::null(),
            };
            return Tx::boolean(self.null_or(vec![a, b], tail));
        }
        let o = match op {
            CmpOp::Eq => BinOp::Eq,
            CmpOp::Ne => BinOp::Ne,
            CmpOp::Lt => BinOp::Lt,
            CmpOp::Le => BinOp::Le,
            CmpOp::Gt => BinOp::Gt,
            CmpOp::Ge => BinOp::Ge,
        };
        let number = |t: Ty| matches!(t, Ty::Known(k) if numeric(k));
        // A side that may be NaN: a float that is not a literal number.
        let may_nan = |t: &Tx| {
            t.ty == Ty::Known(ScalarKind::Float)
                && !matches!(&t.e, E::Val(Value::Float(f)) if !f.is_nan())
        };
        let (na, nb) = (may_nan(&a), may_nan(&b));
        let plain = !(number(a.ty) && number(b.ty))
            || !(na || nb)
            // NaN against a number that is not NaN: DuckDB is already right (unequal).
            || (matches!(op, CmpOp::Eq | CmpOp::Ne) && !(na && nb));
        let (l, r) = (self.sx(a.e), self.sx(b.e));
        if plain {
            return Tx::boolean(bin(o, l, r));
        }
        // NaN equals nothing, itself included, and orders against no number: false, as in the
        // stored engine (DuckDB takes it as equal to itself and above every number). A null
        // operand still gives null. The comparison stays a conjunct a source can still use.
        let isnan = |x: &SqlExpr| call("isnan", vec![x.clone()]);
        let mut nans = vec![];
        if na {
            nans.push(isnan(&l));
        }
        if nb {
            nans.push(isnan(&r));
        }
        let not_nans: Vec<SqlExpr> = nans.iter().map(|n| SqlExpr::Not(bx(n.clone()))).collect();
        let any_nan = fold(BinOp::Or, false, nans);
        Tx::boolean(match op {
            // Both sides may be NaN: only NaN against NaN differs.
            CmpOp::Eq => bin(
                BinOp::And,
                bin(o, l.clone(), r.clone()),
                bin(
                    BinOp::Or,
                    SqlExpr::Not(bx(isnan(&l))),
                    SqlExpr::IsNull(bx(r), false),
                ),
            ),
            CmpOp::Ne => bin(
                BinOp::Or,
                bin(o, l.clone(), r.clone()),
                bin(BinOp::And, isnan(&l), SqlExpr::IsNull(bx(r), true)),
            ),
            // In a filter (false drops the row as null does), a conjunct a source can take.
            _ if filter => fold(
                BinOp::And,
                true,
                std::iter::once(bin(o, l, r)).chain(not_nans).collect(),
            ),
            _ => {
                let known = [
                    any_nan,
                    SqlExpr::IsNull(bx(l.clone()), true),
                    SqlExpr::IsNull(bx(r.clone()), true),
                ];
                SqlExpr::Case {
                    operand: None,
                    whens: vec![(fold(BinOp::And, true, known.into()), SqlExpr::Bool(false))],
                    else_: Some(bx(bin(o, l, r))),
                }
            }
        })
    }

    fn arg(&mut self, args: &[Expr], i: usize) -> Res<Tx> {
        match args.get(i) {
            Some(a) => self.expr(a),
            None => semantic("wrong number of arguments".into()),
        }
    }

    /// The stored engine refuses a non-string argument of a string function with a semantic
    /// error; DuckDB would cast it or fail with a source error, so check what is known here.
    fn want_string(name: &str, t: &Tx) -> Res<()> {
        match t.ty {
            Ty::Known(ScalarKind::String) | Ty::Null | Ty::Unknown => Ok(()),
            _ => semantic(format!("{name} does not accept a non-string argument")),
        }
    }

    /// As `want_string`, for the numeric functions: DuckDB would answer with a binder error
    /// that lists its candidate functions and quotes the generated SQL.
    fn want_number(name: &str, t: &Tx) -> Res<()> {
        match t.ty {
            Ty::Known(k) if !numeric(k) => {
                semantic(format!("{name} does not accept a non-numeric argument"))
            }
            t if t.composite() => {
                semantic(format!("{name} does not accept a non-numeric argument"))
            }
            _ => Ok(()),
        }
    }

    fn function(&mut self, name: &str, args: &[Expr]) -> Res<Tx> {
        if AGGREGATES.contains(&name) {
            return unsup("aggregate function");
        }
        use ScalarKind::{Float, Integer, String as Str, StringList};
        let k = |s| Ty::Known(s);
        match name {
            "tolower" | "toupper" | "lower" | "upper" => {
                let a = self.arg(args, 0)?;
                Self::want_string(name, &a)?;
                let f = if matches!(name, "tolower" | "lower") {
                    "lower"
                } else {
                    "upper"
                };
                let n = a.nullable;
                let e = self.sx(a.e);
                Ok(Tx::sql(call(f, vec![e]), k(Str), n))
            }
            // The stored engine trims Unicode White_Space; DuckDB's one-argument trim strips
            // only the space character, so name the characters.
            "trim" | "ltrim" | "rtrim" => {
                let a = self.arg(args, 0)?;
                Self::want_string(name, &a)?;
                let n = a.nullable;
                let e = self.sx(a.e);
                let chars = self.bind(Value::Str(trim_whitespace()));
                Ok(Tx::sql(call(name, vec![e, chars]), k(Str), n))
            }
            "replace" => {
                if args.len() != 3 {
                    return semantic("replace() takes three arguments".into());
                }
                let (a, from, to) = (self.arg(args, 0)?, self.arg(args, 1)?, self.arg(args, 2)?);
                for t in [&a, &from, &to] {
                    Self::want_string(name, t)?;
                }
                let n = a.nullable || from.nullable || to.nullable;
                let (a, from, to) = (self.sx(a.e), self.sx(from.e), self.sx(to.e));
                // An empty search string matches between every character in the stored engine
                // (`str::replace`); DuckDB's replace leaves the text alone. An empty regex
                // matches at the same positions, with `\` doubled in the replacement.
                let empty = self.bind(Value::Str(String::new()));
                let (bs, bs2) = (
                    self.bind(Value::Str("\\".into())),
                    self.bind(Value::Str("\\\\".into())),
                );
                let escaped = call("replace", vec![to.clone(), bs, bs2]);
                let flags = self.bind(Value::Str("g".into()));
                let between = call(
                    "regexp_replace",
                    vec![a.clone(), empty.clone(), escaped, flags],
                );
                let e = SqlExpr::Case {
                    operand: None,
                    whens: vec![(bin(BinOp::Eq, from.clone(), empty), between)],
                    else_: Some(bx(call("replace", vec![a, from, to]))),
                };
                Ok(Tx::sql(e, k(Str), n))
            }
            // In characters (code points), 0-based, as the stored engine. A null argument gives
            // null before the bounds are checked; DuckDB refuses offsets past 2^32, so they
            // are clamped to the length.
            "substring" | "left" | "right" => {
                let (min, max) = if name == "substring" { (2, 3) } else { (2, 2) };
                if !(min..=max).contains(&args.len()) {
                    return semantic(format!("{name}() takes {min} to {max} arguments"));
                }
                let a = self.arg(args, 0)?;
                Self::want_string(name, &a)?;
                let mut ints = vec![];
                for i in 1..args.len() {
                    let t = self.arg(args, i)?;
                    if matches!(t.ty, Ty::Known(k) if k != Integer) {
                        return semantic(format!("{name} does not accept a non-integer argument"));
                    }
                    ints.push(t);
                }
                let n = a.nullable || ints.iter().any(|t| t.nullable);
                let s = self.sx(a.e);
                let ints: Vec<SqlExpr> = ints.into_iter().map(|t| self.sx(t.e)).collect();
                // `least` skips a null, so a null string's length counts as 0.
                let zero = self.bind(Value::Int(0));
                let len = call(
                    "coalesce",
                    vec![call("length", vec![s.clone()]), zero.clone()],
                );
                let clamp = |x: &SqlExpr| call("least", vec![x.clone(), len.clone()]);
                let body = match name {
                    "substring" => {
                        let one = self.bind(Value::Int(1));
                        let mut a = vec![s.clone(), bin(BinOp::Add, clamp(&ints[0]), one)];
                        a.extend(ints.get(1).map(clamp));
                        call("substring", a)
                    }
                    f => call(f, vec![s.clone(), clamp(&ints[0])]),
                };
                let present = std::iter::once(&s)
                    .chain(&ints)
                    .map(|x| SqlExpr::IsNull(bx(x.clone()), true));
                let negative = ints.iter().map(|x| bin(BinOp::Lt, x.clone(), zero.clone()));
                let bad = bin(
                    BinOp::And,
                    fold(BinOp::And, true, present.collect()),
                    fold(BinOp::Or, false, negative.collect()),
                );
                // `least` also skips a null bound: give its null first.
                let absent = ints.iter().map(|x| SqlExpr::IsNull(bx(x.clone()), false));
                let absent = fold(BinOp::Or, false, absent.collect());
                let msg = self.bind(Value::Str(bounds_message(name)));
                let e = SqlExpr::Case {
                    operand: None,
                    whens: vec![(bad, call("error", vec![msg])), (absent, SqlExpr::Null)],
                    else_: Some(bx(body)),
                };
                Ok(Tx::sql(e, k(Str), n))
            }
            // An empty separator splits into characters; the empty string then has none.
            // DuckDB's string_split keeps the text whole for a null separator: null here.
            "split" => {
                if args.len() != 2 {
                    return semantic("split() takes two arguments".into());
                }
                let (a, sep) = (self.arg(args, 0)?, self.arg(args, 1)?);
                for t in [&a, &sep] {
                    Self::want_string(name, t)?;
                }
                let n = a.nullable || sep.nullable;
                let (a, sep) = (self.sx(a.e), self.sx(sep.e));
                let empty = self.bind(Value::Str(String::new()));
                let none = SqlExpr::Cast(bx(call("list_value", vec![])), "VARCHAR[]".into());
                let e = SqlExpr::Case {
                    operand: None,
                    whens: vec![
                        (SqlExpr::IsNull(bx(sep.clone()), false), SqlExpr::Null),
                        (
                            bin(
                                BinOp::And,
                                bin(BinOp::Eq, a.clone(), empty.clone()),
                                bin(BinOp::Eq, sep.clone(), empty),
                            ),
                            none,
                        ),
                    ],
                    else_: Some(bx(call("string_split", vec![a, sep]))),
                };
                Ok(Tx::sql(e, k(StringList), n))
            }
            "size" => {
                if let Some((_, first)) = args
                    .first()
                    .map(|a| self.label_list(a))
                    .transpose()?
                    .flatten()
                {
                    let one = self.bind(Value::Int(1));
                    return Ok(Tx::sql(null_if_absent(first, one), k(Integer), true));
                }
                let a = self.arg(args, 0)?;
                if let Ty::Known(t) = a.ty {
                    if !matches!(t, Str | StringList) {
                        return semantic("size() takes a string or a list".into());
                    }
                }
                let n = a.nullable;
                let f = match a.ty {
                    Ty::Map => return semantic("size() takes a string or a list".into()),
                    // Kept in the SQL even when it cannot be null: its items are binds.
                    Ty::Tuple(len) => {
                        let len = self.bind(Value::Int(len as i64));
                        let t = self.sx(a.e);
                        return Ok(Tx::sql(null_if_absent(t, len), k(Integer), n));
                    }
                    Ty::List(_) => "len",
                    _ => "length",
                };
                let e = self.sx(a.e);
                Ok(Tx::sql(call(f, vec![e]), k(Integer), n))
            }
            "head" | "last" | "tail" => {
                if args.len() != 1 {
                    return semantic(format!("{name}() takes one argument"));
                }
                let a = self.arg(args, 0)?;
                if a.ty == Ty::Null {
                    return Ok(Tx::null());
                }
                let n = a.nullable;
                if let Ty::Tuple(len) = a.ty {
                    let b = self.sx(a.e);
                    let field = |i: usize| {
                        call(
                            "struct_extract",
                            vec![b.clone(), SqlExpr::Text(tuple_field(i))],
                        )
                    };
                    return Ok(match name {
                        "head" => Tx::sql(field(0), Ty::Unknown, true),
                        "last" => Tx::sql(field(len - 1), Ty::Unknown, true),
                        // The rest may share one type now; keep the positional form.
                        _ if len == 1 => {
                            Tx::sql(call("list_value", vec![]), Ty::List(Elem::Unknown), n)
                        }
                        _ => {
                            let args = (1..len)
                                .flat_map(|i| [SqlExpr::Text(tuple_field(i - 1)), field(i)])
                                .collect();
                            Tx::sql(call("struct_pack", args), Ty::Tuple(len - 1), n)
                        }
                    });
                }
                let Some(elem) = a.ty.list_elem() else {
                    if a.ty == Ty::Unknown {
                        return unsup("list function on a value of unknown type");
                    }
                    return semantic(format!("{name}() takes a list"));
                };
                let b = self.sx(a.e);
                Ok(match name {
                    "head" | "last" => {
                        let at = self.bind(Value::Int(if name == "head" { 1 } else { -1 }));
                        Tx::sql(call("list_extract", vec![b, at]), elem.ty(), true)
                    }
                    _ => {
                        let (two, max) =
                            (self.bind(Value::Int(2)), self.bind(Value::Int(i64::MAX)));
                        Tx::sql(call("list_slice", vec![b, two, max]), Ty::List(elem), n)
                    }
                })
            }
            // Inclusive, as the stored engine, which refuses a null bound or step and a zero
            // step (DuckDB answers NULL and `[]`).
            "range" => {
                if !(2..=3).contains(&args.len()) {
                    return semantic("range() takes 2 to 3 arguments".into());
                }
                let mut ints = vec![];
                for i in 0..args.len() {
                    let t = self.arg(args, i)?;
                    match t.ty {
                        Ty::Known(Integer) | Ty::Unknown | Ty::Null => {}
                        Ty::Known(Float) => return unsup("range() over floats"),
                        _ => return semantic("range() takes integers".into()),
                    }
                    ints.push(self.sx(t.e));
                }
                if ints.len() == 2 {
                    ints.push(self.bind(Value::Int(1)));
                }
                let (zero, bounds, step) = (
                    self.bind(Value::Int(0)),
                    self.bind(Value::Str("range bounds cannot be null".into())),
                    self.bind(Value::Str("range step cannot be null".into())),
                );
                let zero_step = self.bind(Value::Str("range step cannot be zero".into()));
                let null = |x: &SqlExpr| SqlExpr::IsNull(bx(x.clone()), false);
                let e = SqlExpr::Case {
                    operand: None,
                    whens: vec![
                        (null(&ints[2]), call("error", vec![step])),
                        (
                            bin(BinOp::Or, null(&ints[0]), null(&ints[1])),
                            call("error", vec![bounds]),
                        ),
                        (
                            bin(BinOp::Eq, ints[2].clone(), zero),
                            call("error", vec![zero_step]),
                        ),
                    ],
                    else_: Some(bx(call("generate_series", ints))),
                };
                Ok(Tx::sql(e, Ty::List(Elem::Kind(Integer)), false))
            }
            "abs" => {
                let a = self.arg(args, 0)?;
                Self::want_number(name, &a)?;
                let (ty, n) = (a.ty, a.nullable);
                let e = self.sx(a.e);
                Ok(Tx::sql(call("abs", vec![e]), ty, n))
            }
            // As the stored engine: a float result, `round` half up (toward +inf) at precision
            // 0, `sqrt` of a negative NaN (DuckDB fails), `sign` of NaN 0 (DuckDB orders NaN
            // above every number).
            "ceil" | "floor" | "sqrt" | "sign" => {
                let a = self.arg(args, 0)?;
                Self::want_number(name, &a)?;
                let n = a.nullable;
                let x = SqlExpr::Cast(bx(self.sx(a.e)), "DOUBLE".into());
                let e = match name {
                    "sqrt" => {
                        let zero = self.bind(Value::Float(0.0));
                        let nan = self.bind(Value::Str("NaN".into()));
                        SqlExpr::Case {
                            operand: None,
                            whens: vec![(
                                bin(BinOp::Lt, x.clone(), zero),
                                SqlExpr::Cast(bx(nan), "DOUBLE".into()),
                            )],
                            else_: Some(bx(call("sqrt", vec![x]))),
                        }
                    }
                    "sign" => {
                        let zero = self.bind(Value::Float(0.0));
                        let (one, minus) = (self.bind(Value::Int(1)), self.bind(Value::Int(-1)));
                        let none = self.bind(Value::Int(0));
                        let e = SqlExpr::Case {
                            operand: None,
                            whens: vec![
                                (SqlExpr::IsNull(bx(x.clone()), false), SqlExpr::Null),
                                (call("isnan", vec![x.clone()]), none.clone()),
                                (bin(BinOp::Gt, x.clone(), zero.clone()), one),
                                (bin(BinOp::Lt, x, zero), minus),
                            ],
                            else_: Some(bx(none)),
                        };
                        return Ok(Tx::sql(e, k(Integer), n));
                    }
                    f => call(f, vec![x]),
                };
                Ok(Tx::sql(e, k(Float), n))
            }
            "round" => {
                if !(1..=2).contains(&args.len()) {
                    return semantic("round() takes 1 to 2 arguments".into());
                }
                let a = self.arg(args, 0)?;
                Self::want_number(name, &a)?;
                let mut n = a.nullable;
                let x = SqlExpr::Cast(bx(self.sx(a.e)), "DOUBLE".into());
                let floor = call("floor", vec![x.clone()]);
                let half = self.bind(Value::Float(0.5));
                let one = self.bind(Value::Float(1.0));
                let up = SqlExpr::Case {
                    operand: None,
                    whens: vec![(
                        bin(BinOp::Ge, bin(BinOp::Sub, x.clone(), floor.clone()), half),
                        bin(BinOp::Add, floor.clone(), one),
                    )],
                    else_: Some(bx(floor)),
                };
                let Some(p) = args.get(1) else {
                    return Ok(Tx::sql(up, k(Float), n));
                };
                let p = self.expr(p)?;
                if matches!(p.ty, Ty::Known(k) if k != Integer) {
                    return semantic("round does not accept a non-integer precision".into());
                }
                n |= p.nullable;
                let p = self.sx(p.e);
                let zero = self.bind(Value::Int(0));
                let max = self.bind(Value::Int(308));
                let msg = self.bind(Value::Str(
                    "round precision must be between 0 and 2147483647".into(),
                ));
                // ponytail: past 308 decimals x is returned as is; the stored engine still
                // rounds subnormals up to 324.
                let e = SqlExpr::Case {
                    operand: None,
                    whens: vec![
                        (
                            bin(
                                BinOp::And,
                                SqlExpr::IsNull(bx(x.clone()), true),
                                bin(BinOp::Lt, p.clone(), zero.clone()),
                            ),
                            call("error", vec![msg]),
                        ),
                        (SqlExpr::IsNull(bx(p.clone()), false), SqlExpr::Null),
                        (bin(BinOp::Eq, p.clone(), zero), up),
                        (bin(BinOp::Gt, p.clone(), max.clone()), x.clone()),
                    ],
                    // Capped first: DuckDB may fold the cast of a constant before the CASE.
                    else_: Some(bx(call(
                        "round",
                        vec![
                            x,
                            SqlExpr::Cast(bx(call("least", vec![p, max])), "INTEGER".into()),
                        ],
                    ))),
                };
                Ok(Tx::sql(e, k(Float), n))
            }
            "coalesce" => {
                let mut ty = Ty::Unknown;
                let mut parts = vec![];
                for a in args {
                    let t = self.expr(a)?;
                    let known = |t: Ty| !matches!(t, Ty::Null | Ty::Unknown);
                    if (t.ty.composite() || ty.composite())
                        && known(ty)
                        && known(t.ty)
                        && ty != t.ty
                    {
                        return unsup("coalesce of lists or maps of different types");
                    }
                    if ty == Ty::Unknown && (matches!(t.ty, Ty::Known(_)) || t.ty.composite()) {
                        ty = t.ty;
                    }
                    parts.push(self.sx(t.e));
                }
                Ok(Tx::sql(call("coalesce", parts), ty, true))
            }
            "tostring" => {
                let a = self.arg(args, 0)?;
                if a.ty.composite() {
                    return semantic(format!("{name}() does not accept a list or map"));
                }
                let (n, ty) = (a.nullable, a.ty);
                let e = self.sx(a.e);
                // DuckDB writes `1e+20`, `nan` and `inf`; Cypher writes Java's spelling.
                let text = if ty == k(Float) {
                    call("bw_float_text", vec![e])
                } else {
                    SqlExpr::Cast(bx(e), "VARCHAR".into())
                };
                Ok(Tx::sql(text, k(Str), n))
            }
            "tointeger" => {
                let a = self.arg(args, 0)?;
                if a.ty.composite() {
                    return semantic(format!("{name}() does not accept a list or map"));
                }
                let ty = a.ty;
                let e = self.sx(a.e);
                if ty == k(Str) {
                    // As the stored engine: integer text is an integer, other decimal text
                    // truncates. DuckDB would round '7.9' to 8 and accept '0x10' and '1_0'.
                    let int_text = self.bind(Value::Str(r"^\s*[+-]?[0-9]+\s*$".into()));
                    let num_text = self.bind(Value::Str(
                        r"^\s*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?\s*$".into(),
                    ));
                    let to = |x: SqlExpr| SqlExpr::TryCast(bx(x), "BIGINT".into());
                    let float = SqlExpr::TryCast(bx(e.clone()), "DOUBLE".into());
                    let e = SqlExpr::Case {
                        operand: None,
                        whens: vec![
                            (
                                call("regexp_matches", vec![e.clone(), int_text]),
                                to(e.clone()),
                            ),
                            (
                                call("regexp_matches", vec![e, num_text]),
                                to(call("trunc", vec![float])),
                            ),
                        ],
                        else_: None,
                    };
                    return Ok(Tx::sql(e, k(Integer), true));
                }
                // Cypher truncates a float; DuckDB would round.
                let e = if ty == k(Float) {
                    call("trunc", vec![e])
                } else {
                    e
                };
                Ok(Tx::sql(
                    SqlExpr::TryCast(bx(e), "BIGINT".into()),
                    k(Integer),
                    true,
                ))
            }
            "tofloat" => {
                let a = self.arg(args, 0)?;
                if a.ty.composite() {
                    return semantic(format!("{name}() does not accept a list or map"));
                }
                let e = self.sx(a.e);
                Ok(Tx::sql(
                    SqlExpr::TryCast(bx(e), "DOUBLE".into()),
                    k(Float),
                    true,
                ))
            }
            "labels" | "type" | "elementid" => {
                let Some(Expr::Var(v)) = args.first() else {
                    return semantic(format!("{name}() takes a variable"));
                };
                let var = self.var(v)?;
                match (name, &var) {
                    // One label: a constant for a present variable, NULL for an unmatched one.
                    ("labels", Var::Node { .. }) | ("labels", Var::Union(_)) => {
                        let Some((label, first)) = node_label(&var) else {
                            return semantic("labels() applied to a relationship".into());
                        };
                        let l = self.sx(label);
                        let list =
                            SqlExpr::Cast(bx(call("list_value", vec![l])), "VARCHAR[]".into());
                        Ok(Tx::sql(null_if_absent(first, list), k(StringList), true))
                    }
                    ("type", Var::Rel { e, .. }) => {
                        let b = self.bind(Value::Str(e.rel_type.clone()));
                        let first = first_key(&var).expect("a relationship has a key");
                        Ok(Tx::sql(null_if_absent(first, b), k(Str), true))
                    }
                    ("type", Var::Union(u)) if u.rel => Ok(Tx::sql(u.disc.clone(), k(Str), true)),
                    ("elementid", Var::Node { v, alias, carried }) => {
                        let keys = v.key.iter().map(|k| vcol(alias, carried.as_ref(), k));
                        Ok(self.element_id(&v.label, entity_id_sql(keys.collect())))
                    }
                    ("elementid", Var::Rel { e, alias, carried }) => {
                        let keys = e.key.iter().map(|k| vcol(alias, carried.as_ref(), k));
                        Ok(self.element_id(&e.rel_type, entity_id_sql(keys.collect())))
                    }
                    ("elementid", Var::Union(_)) => {
                        let (disc, eid) = self.identity(&var);
                        let (prefix, sep) = (
                            self.bind(Value::Str("v:".into())),
                            self.bind(Value::Str(":".into())),
                        );
                        let head = bin(BinOp::Concat, bin(BinOp::Concat, prefix, disc), sep);
                        Ok(Tx::sql(bin(BinOp::Concat, head, eid), k(Str), true))
                    }
                    _ => semantic(format!("{name}() applied to the wrong kind of variable")),
                }
            }
            "keys" => {
                let Some(Expr::Var(v)) = args.first() else {
                    return semantic("keys() takes a variable".into());
                };
                let var = self.var(v)?;
                let slices: Vec<(Tbl<'a>, String, Option<Carried>)> = match &var {
                    Var::Node { v, alias, carried } => {
                        vec![(Tbl::V(v), alias.clone(), carried.clone())]
                    }
                    Var::Rel { e, alias, carried } => {
                        vec![(Tbl::E(e), alias.clone(), carried.clone())]
                    }
                    Var::Union(u) => u
                        .slices
                        .iter()
                        .map(|(t, a, c)| (*t, a.clone(), Some(c.clone())))
                        .collect(),
                    Var::Scalar { .. } => return unsup("keys() of a value"),
                };
                // The stored graph's keys: the non-null properties, sorted by name, without
                // `entity_id` or `acl_*`. A union's columns of other tables are NULL, so
                // concatenating every slice's list leaves only the row's own.
                let empty = || SqlExpr::Cast(bx(call("list_value", vec![])), "VARCHAR[]".into());
                let mut list = empty();
                for (t, alias, carried) in slices {
                    let mut names: Vec<(String, String)> = props_of(t.props(), t.key())
                        .into_iter()
                        .filter(|(n, _)| {
                            n != "entity_id"
                                && !n.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("acl_"))
                        })
                        .collect();
                    names.sort();
                    for (n, c) in names {
                        let b = SqlExpr::Cast(bx(self.bind(Value::Str(n))), "VARCHAR".into());
                        let one = SqlExpr::Case {
                            operand: None,
                            whens: vec![(
                                SqlExpr::IsNull(bx(vcol(&alias, carried.as_ref(), &c)), true),
                                call("list_value", vec![b]),
                            )],
                            else_: Some(bx(empty())),
                        };
                        list = call("list_concat", vec![list, one]);
                    }
                }
                let first = first_key(&var).expect("a node or relationship has a key");
                Ok(Tx::sql(null_if_absent(first, list), k(StringList), true))
            }
            // Rewritten to forms this translator already matches to the stored engine.
            "nullif" => {
                let [a, b] = args else {
                    return semantic("nullIf takes two arguments".into());
                };
                self.expr(&Expr::Case {
                    operand: None,
                    whens: vec![(
                        Expr::Cmp(Box::new(a.clone()), CmpOp::Eq, Box::new(b.clone())),
                        Expr::Literal(Value::Null),
                    )],
                    otherwise: Some(Box::new(a.clone())),
                })
            }
            "isempty" => {
                let size = Expr::Call {
                    name: "size".into(),
                    distinct: false,
                    args: args.to_vec(),
                };
                self.expr(&Expr::Cmp(
                    Box::new(size),
                    CmpOp::Eq,
                    Box::new(Expr::Literal(Value::Int(0))),
                ))
            }
            "toboolean" => {
                let a = self.arg(args, 0)?;
                let (ty, n) = (a.ty, a.nullable);
                let x = self.sx(a.e);
                let e = match ty {
                    Ty::Null => return Ok(Tx::null()),
                    Ty::Known(ScalarKind::Boolean) => x,
                    Ty::Known(Integer) => {
                        let zero = self.bind(Value::Int(0));
                        bin(BinOp::Ne, x, zero)
                    }
                    // As the stored engine: trimmed, ASCII case-insensitive "true"/"false",
                    // any other text NULL.
                    Ty::Known(Str) => {
                        // The stored engine's whitespace, not DuckDB's space-only trim.
                        let chars = self.bind(Value::Str(unicode_whitespace()));
                        let t = call("lower", vec![call("trim", vec![x, chars])]);
                        let (yes, no) = (
                            self.bind(Value::Str("true".into())),
                            self.bind(Value::Str("false".into())),
                        );
                        SqlExpr::Case {
                            operand: Some(bx(t)),
                            whens: vec![(yes, SqlExpr::Bool(true)), (no, SqlExpr::Bool(false))],
                            else_: Some(bx(SqlExpr::Null)),
                        }
                    }
                    Ty::Known(_) => {
                        return semantic("toBoolean takes a boolean, a string or an integer".into())
                    }
                    Ty::Unknown => return unsup("toBoolean of a value of unknown type"),
                    _ => {
                        return semantic("toBoolean takes a boolean, a string or an integer".into())
                    }
                };
                Ok(Tx::sql(e, k(ScalarKind::Boolean), n || ty == k(Str)))
            }
            "id" => unsup("id()"),
            "exists" => unsup("EXISTS"),
            _ => unsup(unknown_function(name)),
        }
    }

    /// The node or relationship variable an expression names, if it is one.
    fn entity_var(&self, e: &Expr) -> Res<Option<Var<'a>>> {
        match e {
            Expr::Var(v) if !self.consts.iter().any(|(n, ..)| n == v) => {
                Ok(Some(self.var(v)?).filter(|v| !matches!(v, Var::Scalar { .. })))
            }
            _ => Ok(None),
        }
    }

    /// `=` / `<>` with a node or relationship operand, as the stored graph evaluates it: two
    /// of the same kind are equal when label (type) and entity id are; of different kinds, or
    /// against a value, never equal; NULL when either side is absent or null.
    fn entity_cmp(
        &mut self,
        op: CmpOp,
        (a, va): (&Expr, Option<Var<'a>>),
        (b, vb): (&Expr, Option<Var<'a>>),
    ) -> Res<Tx> {
        if !matches!(op, CmpOp::Eq | CmpOp::Ne) {
            return unsup("ordering of nodes or relationships");
        }
        let ne = op == CmpOp::Ne;
        let va_is_entity = va.is_some();
        let first = |v: &Var<'a>| first_key(v).expect("a node or relationship has a key");
        let rel = |v: &Var<'a>| match v {
            Var::Rel { .. } => true,
            Var::Union(u) => u.rel,
            _ => false,
        };
        let e = match (va, vb) {
            (Some(x), Some(y)) if rel(&x) != rel(&y) => {
                null_if_absent(first(&x), null_if_absent(first(&y), SqlExpr::Bool(ne)))
            }
            (Some(x), Some(y)) => {
                let ((dx, ex), (dy, ey)) = (self.identity(&x), self.identity(&y));
                let same = bin(BinOp::And, bin(BinOp::Eq, dx, dy), bin(BinOp::Eq, ex, ey));
                if ne {
                    SqlExpr::Not(bx(same))
                } else {
                    same
                }
            }
            (Some(x), None) | (None, Some(x)) => {
                let other = if va_is_entity { b } else { a };
                let t = self.expr(other)?;
                if t.ty == Ty::Null {
                    return Ok(Tx::null());
                }
                let tail = self.null_or(vec![t], SqlExpr::Bool(ne));
                null_if_absent(first(&x), tail)
            }
            (None, None) => unreachable!("one operand is a node or relationship"),
        };
        Ok(Tx::boolean(e))
    }

    /// The Bolt element id: `v:<Label or TYPE>:<entity id>`.
    fn element_id(&mut self, name: &str, id: SqlExpr) -> Tx {
        let prefix = self.bind(Value::Str(format!("v:{name}:")));
        Tx::sql(
            bin(BinOp::Concat, prefix, id),
            Ty::Known(ScalarKind::String),
            true,
        )
    }

    fn agg_guard(&self) -> Res<()> {
        if !self.agg_allowed {
            return semantic("aggregate functions are only allowed in WITH and RETURN".into());
        }
        if self.in_agg {
            return semantic("aggregate functions cannot be nested".into());
        }
        Ok(())
    }

    fn aggregate(&mut self, name: &str, distinct: bool, args: &[Expr]) -> Res<Tx> {
        self.agg_guard()?;
        if !matches!(
            name,
            "count" | "sum" | "avg" | "min" | "max" | "collect" | "stdev" | "stdevp"
        ) {
            return unsup("aggregate function");
        }
        self.in_agg = true;
        let r = self.aggregate_inner(name, distinct, args);
        self.in_agg = false;
        r
    }

    fn aggregate_inner(&mut self, name: &str, distinct: bool, args: &[Expr]) -> Res<Tx> {
        let agg = |name: &str, x: SqlExpr| SqlExpr::Func {
            name: name.into(),
            distinct,
            args: vec![x],
            filter: None,
        };
        let int = Ty::Known(ScalarKind::Integer);
        // `count(n)` of a node or relationship counts its key.
        if let (Some(Expr::Var(v)), "count") = (args.first(), name) {
            let var = self.var(v)?;
            if let Some(id) = self.ident(&var) {
                return Ok(Tx::sql(agg("count", id), int, false));
            }
        }
        let a = self.arg(args, 0)?;
        if matches!(name, "sum" | "avg" | "stdev" | "stdevp") {
            Self::want_number(name, &a)?;
        }
        let (ty, x) = (a.ty, self.sx(a.e));
        Ok(match name {
            "count" => Tx::sql(agg("count", x), int, false),
            "sum" => {
                // No rows (or only nulls) sum to 0 in Cypher; SQL gives NULL.
                let (zero, out) = match ty {
                    Ty::Known(ScalarKind::Float) => (Value::Float(0.0), ty),
                    Ty::Known(ScalarKind::Integer) => (Value::Int(0), ty),
                    _ => (Value::Int(0), Ty::Unknown),
                };
                let mut s = agg("sum", x);
                if ty == int {
                    // DuckDB sums integers (unsigned ones too) as HUGEINT: out of the BIGINT
                    // range is the stored engine's overflow error, not a cast error.
                    let (lo, hi, msg) = (
                        self.bind(Value::Int(i64::MIN)),
                        self.bind(Value::Int(i64::MAX)),
                        self.bind(Value::Str("integer overflow in sum".into())),
                    );
                    let out = bin(
                        BinOp::Or,
                        bin(BinOp::Lt, s.clone(), lo),
                        bin(BinOp::Gt, s.clone(), hi),
                    );
                    s = SqlExpr::Case {
                        operand: None,
                        whens: vec![(out, call("error", vec![msg]))],
                        else_: Some(bx(SqlExpr::Cast(bx(s), "BIGINT".into()))),
                    };
                }
                let zero = self.bind(zero);
                Tx::sql(call("coalesce", vec![s, zero]), out, false)
            }
            "avg" => Tx::sql(agg("avg", x), Ty::Known(ScalarKind::Float), true),
            // Fewer than two values (one for stDevP) is 0.0 in Cypher; SQL gives NULL.
            "stdev" | "stdevp" => {
                let f = if name == "stdev" {
                    "stddev_samp"
                } else {
                    "stddev_pop"
                };
                let zero = self.bind(Value::Float(0.0));
                Tx::sql(
                    call("coalesce", vec![agg(f, x), zero]),
                    Ty::Known(ScalarKind::Float),
                    false,
                )
            }
            "min" | "max" => Tx::sql(agg(name, x), ty, true),
            _ => {
                // collect skips nulls and is the empty list over no rows. After a `WITH …
                // ORDER BY` it keeps that order (extra `list` arguments are its sort keys, see
                // `sql`); a DISTINCT one then keeps each value's first place.
                let ordered = !self.input_order.is_empty();
                let mut args = vec![x.clone()];
                for (k, desc) in &self.input_order {
                    args.push(k.clone());
                    args.push(SqlExpr::Bool(*desc));
                }
                let mut list = SqlExpr::Func {
                    name: "list".into(),
                    distinct: distinct && !ordered,
                    args,
                    filter: Some(bx(SqlExpr::IsNull(bx(x), true))),
                };
                if distinct && ordered {
                    let (e, i) = (
                        SqlExpr::Column(None, format!("bw:{}", self.alias("x"))),
                        SqlExpr::Column(None, format!("bw:{}", self.alias("i"))),
                    );
                    let first = bin(
                        BinOp::Eq,
                        call("list_position", vec![list.clone(), e.clone()]),
                        i.clone(),
                    );
                    list = call("list_filter", vec![list, call("lambda", vec![e, i, first])]);
                }
                let empty = call("list_value", vec![]);
                Tx::sql(
                    call("coalesce", vec![list, empty]),
                    Ty::List(ty.as_elem()),
                    false,
                )
            }
        })
    }

    /// `list + list`, `list + item` and `item + list`, null when either side is (DuckDB's
    /// list_concat takes a null list as empty). Items must share one type.
    fn list_arith(&mut self, op: ArithOp, a: Tx, b: Tx) -> Res<Tx> {
        let (ta, tb) = (a.ty, b.ty);
        let fits = |x: Elem, y: Elem| x == y || x == Elem::Unknown || y == Elem::Unknown;
        let pick = |x: Elem, y: Elem| if x == Elem::Unknown { y } else { x };
        let (f, elem) = match (op, ta.list_elem(), tb.list_elem()) {
            (ArithOp::Add, Some(x), Some(y)) if fits(x, y) => ("list_concat", pick(x, y)),
            (ArithOp::Add, Some(x), None) if !tb.composite() && fits(x, tb.as_elem()) => {
                ("list_append", pick(x, tb.as_elem()))
            }
            (ArithOp::Add, None, Some(y)) if !ta.composite() && fits(ta.as_elem(), y) => {
                ("list_prepend", pick(ta.as_elem(), y))
            }
            _ => return unsup("list or map arithmetic"),
        };
        let n = a.nullable || b.nullable;
        let (l, r) = (self.sx(a.e.clone()), self.sx(b.e.clone()));
        let tail = call(f, vec![l.clone(), r.clone()]);
        let checks = [(a.nullable, l), (b.nullable, r)]
            .into_iter()
            .filter(|(n, _)| *n)
            .map(|(_, x)| SqlExpr::IsNull(bx(x), false))
            .collect::<Vec<_>>();
        let e = if checks.is_empty() {
            tail
        } else {
            SqlExpr::Case {
                operand: None,
                whens: vec![(fold(BinOp::Or, false, checks), SqlExpr::Null)],
                else_: Some(bx(tail)),
            }
        };
        Ok(Tx::sql(e, Ty::List(elem), n))
    }

    fn arith(&mut self, op: ArithOp, a: Tx, b: Tx) -> Res<Tx> {
        if a.ty == Ty::Null || b.ty == Ty::Null {
            return Ok(Tx::null());
        }
        use ScalarKind::{Float, Integer, String as Str};
        let (ta, tb) = (a.ty, b.ty);
        if ta.composite() || tb.composite() || ta.list_elem().is_some() || tb.list_elem().is_some()
        {
            return self.list_arith(op, a, b);
        }
        let n = a.nullable || b.nullable;
        let (l, r) = (self.sx(a.e), self.sx(b.e));
        let both = |f: fn(ScalarKind) -> bool| matches!((ta, tb), (Ty::Known(x), Ty::Known(y)) if f(x) && f(y));
        let is_int = ta == Ty::Known(Integer) && tb == Ty::Known(Integer);
        let num_ty = if is_int {
            Ty::Known(Integer)
        } else if both(numeric) {
            Ty::Known(Float)
        } else {
            Ty::Unknown
        };
        if op == ArithOp::Add && both(|k| k == Str) {
            return Ok(Tx::sql(bin(BinOp::Concat, l, r), Ty::Known(Str), n));
        }
        if matches!((ta, tb), (Ty::Known(x), Ty::Known(y)) if !(numeric(x) && numeric(y))) {
            return unsup("mixed-type arithmetic");
        }
        let e = match op {
            ArithOp::Add => bin(BinOp::Add, l, r),
            ArithOp::Sub => bin(BinOp::Sub, l, r),
            ArithOp::Mul => bin(BinOp::Mul, l, r),
            // Integer division truncates in Cypher; DuckDB's `/` is a float division that
            // loses the low bits of an integer above 2^53, so use `//`. It answers NULL for a
            // zero divisor (`%` too), where Cypher fails.
            ArithOp::Div | ArithOp::Mod if is_int => {
                let (zero, msg) = (
                    self.bind(Value::Int(0)),
                    self.bind(Value::Str("/ by zero".into())),
                );
                let by_zero = bin(
                    BinOp::And,
                    bin(BinOp::Eq, r.clone(), zero),
                    SqlExpr::IsNull(bx(l.clone()), true),
                );
                let mut whens = vec![(by_zero, call("error", vec![msg]))];
                let op = if op == ArithOp::Div {
                    BinOp::IntDiv
                } else {
                    // As Java (Neo4j): `x % -1` is 0, also for the minimum (DuckDB overflows).
                    let minus_one = self.bind(Value::Int(-1));
                    whens.push((
                        bin(BinOp::Eq, r.clone(), minus_one),
                        bin(BinOp::Mul, l.clone(), self.bind(Value::Int(0))),
                    ));
                    BinOp::Mod
                };
                SqlExpr::Case {
                    operand: None,
                    whens,
                    else_: Some(bx(bin(op, l, r))),
                }
            }
            ArithOp::Mod => bin(BinOp::Mod, l, r),
            ArithOp::Div => bin(BinOp::Div, l, r),
            ArithOp::Pow => return Ok(Tx::sql(call("pow", vec![l, r]), Ty::Known(Float), n)),
        };
        Ok(Tx::sql(e, num_ty, n))
    }

    /// A literal or parameter value; lists and maps become SQL (`list_of`, `map_of`).
    fn value(&mut self, v: &Value) -> Res<Tx> {
        match v {
            Value::List(vs) => {
                let items = vs.iter().map(|v| self.value(v)).collect::<Res<Vec<_>>>()?;
                Ok(self.list_of(items))
            }
            Value::Map(m) => {
                let entries = m
                    .iter()
                    .map(|(k, v)| Ok((k.clone(), self.value(v)?, false)))
                    .collect::<Res<Vec<_>>>()?;
                Ok(self.map_of(entries))
            }
            _ => Tx::val(v),
        }
    }

    /// A list: a DuckDB LIST when every item that is not null has the same scalar type, else
    /// a STRUCT of positional fields that reads back as a list (DuckDB would cast the items to
    /// one type, or fail).
    fn list_of(&mut self, items: Vec<Tx>) -> Tx {
        let mut tys = items.iter().map(|t| t.ty).filter(|t| *t != Ty::Null);
        let first = tys.next();
        let homogeneous = first.is_none_or(|f| {
            matches!(f, Ty::Known(k) if k != ScalarKind::StringList) && tys.all(|t| t == f)
        });
        let n = items.len();
        let sql: Vec<SqlExpr> = items.into_iter().map(|t| self.sx(t.e)).collect();
        if homogeneous {
            let elem = first.map_or(Elem::Unknown, Ty::as_elem);
            return Tx::sql(call("list_value", sql), Ty::List(elem), false);
        }
        let args = sql
            .into_iter()
            .enumerate()
            .flat_map(|(i, e)| [SqlExpr::Text(tuple_field(i)), e])
            .collect();
        Tx::sql(call("struct_pack", args), Ty::Tuple(n), false)
    }

    /// A map of `(key, value, optional)`; a later key replaces an earlier one, except that an
    /// optional entry (`n{.*}`) never replaces a key already there.
    fn map_of(&mut self, entries: Vec<(String, Tx, bool)>) -> Tx {
        let mut kept: Vec<(String, Tx, bool)> = vec![];
        for (k, t, optional) in entries {
            match kept.iter().position(|(x, ..)| *x == k) {
                Some(_) if optional => {}
                Some(i) => kept[i] = (k, t, optional),
                None => kept.push((k, t, optional)),
            }
        }
        if kept.is_empty() {
            return Tx::sql(call("map", vec![]), Ty::Map, false);
        }
        let mut args = vec![];
        for (k, t, optional) in kept {
            args.push(SqlExpr::Text(map_field(&k, optional)));
            args.push(self.sx(t.e));
        }
        Tx::sql(call("struct_pack", args), Ty::Map, false)
    }

    /// A DuckDB LIST to iterate (comprehensions, quantifiers, UNWIND, `IN`), or the refusal.
    fn iterable(&mut self, e: &Expr, construct: &'static str) -> Res<(Tx, Elem)> {
        let t = self.expr(e)?;
        match t.ty {
            Ty::Null => Ok((t, Elem::Unknown)),
            Ty::Tuple(_) => unsup("list of values of different types"),
            ty => match ty.list_elem() {
                Some(elem) => Ok((t, elem)),
                None if ty == Ty::Unknown => unsup(construct),
                None => semantic(format!("{construct} needs a list")),
            },
        }
    }

    /// `body` translated with `var` bound to a lambda parameter of type `elem`: the parameter's
    /// name and the body. Aggregates are refused inside.
    fn lambda(&mut self, var: &str, elem: Elem, body: &Expr) -> Res<(SqlExpr, Tx)> {
        let param = format!("bw:{}", self.alias("x"));
        let p = SqlExpr::Column(None, param);
        self.consts
            .push((var.to_string(), E::Sql(p.clone()), elem.ty()));
        let allowed = std::mem::replace(&mut self.agg_allowed, false);
        let t = self.expr(body);
        self.agg_allowed = allowed;
        self.consts.pop();
        Ok((p, t?))
    }

    /// `lambda p: body` (DuckDB 2 refuses the old `p -> body`).
    fn lambda_sql(p: SqlExpr, body: SqlExpr) -> SqlExpr {
        call("lambda", vec![p, body])
    }

    /// A predicate over a list's items: `(true count, null count)` as SQL, both read from
    /// `list` (`len(list_filter(...))`).
    fn predicate_counts(
        &mut self,
        list: &SqlExpr,
        var: &str,
        elem: Elem,
        p: &Expr,
    ) -> Res<(SqlExpr, SqlExpr)> {
        let (param, t) = self.lambda(var, elem, p)?;
        if let Ty::Known(k) = t.ty {
            if k != ScalarKind::Boolean {
                return semantic(format!("expected boolean or null, found {}", kind_name(k)));
            }
        }
        if t.ty.composite() {
            return semantic("expected boolean or null, found a list or map".into());
        }
        let p = self.sx(t.e);
        let count = |f: SqlExpr| {
            call(
                "len",
                vec![call(
                    "list_filter",
                    vec![list.clone(), Self::lambda_sql(param.clone(), f)],
                )],
            )
        };
        Ok((count(p.clone()), count(SqlExpr::IsNull(bx(p), false))))
    }

    /// The stored engine's quantifier over a list: null for a null list; otherwise decided by
    /// the true, false and null predicate results in that order (see `eval`).
    fn quantifier(&mut self, kind: Quantifier, var: &str, list: &Expr, p: &Expr) -> Res<Tx> {
        let (l, elem) = self.iterable(list, "quantifier")?;
        if l.ty == Ty::Null {
            return Ok(Tx::null());
        }
        let l = self.sx(l.e);
        let (hits, unknown) = self.predicate_counts(&l, var, elem, p)?;
        let zero = self.bind(Value::Int(0));
        let some = |x: &SqlExpr| bin(BinOp::Gt, x.clone(), zero.clone());
        let len = call("len", vec![l.clone()]);
        let misses = bin(
            BinOp::Sub,
            bin(BinOp::Sub, len, hits.clone()),
            unknown.clone(),
        );
        let (t, f) = (SqlExpr::Bool(true), SqlExpr::Bool(false));
        let mut whens = vec![(SqlExpr::IsNull(bx(l), false), SqlExpr::Null)];
        let rest = match kind {
            Quantifier::All => {
                whens.push((some(&misses), f));
                t
            }
            Quantifier::Any => {
                whens.push((some(&hits), t));
                f
            }
            Quantifier::None => {
                whens.push((some(&hits), f));
                t
            }
            Quantifier::Single => {
                let one = self.bind(Value::Int(1));
                whens.push((bin(BinOp::Gt, hits.clone(), one.clone()), f));
                whens.push((some(&unknown), SqlExpr::Null));
                bin(BinOp::Eq, hits, one)
            }
        };
        if kind != Quantifier::Single {
            whens.push((some(&unknown), SqlExpr::Null));
        }
        Ok(Tx::boolean(SqlExpr::Case {
            operand: None,
            whens,
            else_: Some(bx(rest)),
        }))
    }

    /// `[var IN list WHERE filter | map]`.
    fn comprehension(
        &mut self,
        var: &str,
        list: &Expr,
        filter: Option<&Expr>,
        map: Option<&Expr>,
    ) -> Res<Tx> {
        let (l, elem) = self.iterable(list, "list comprehension")?;
        if l.ty == Ty::Null {
            return Ok(Tx::null());
        }
        let n = l.nullable;
        let mut out = self.sx(l.e);
        if let Some(f) = filter {
            let (param, t) = self.lambda(var, elem, f)?;
            if let Ty::Known(k) = t.ty {
                if k != ScalarKind::Boolean {
                    return semantic(format!("expected boolean or null, found {}", kind_name(k)));
                }
            }
            let p = self.sx(t.e);
            out = call("list_filter", vec![out, Self::lambda_sql(param, p)]);
        }
        let mut elem = elem;
        if let Some(m) = map {
            let (param, t) = self.lambda(var, elem, m)?;
            elem = t.ty.as_elem();
            let e = self.sx(t.e);
            out = call("list_transform", vec![out, Self::lambda_sql(param, e)]);
        }
        Ok(Tx::sql(out, Ty::List(elem), n))
    }

    /// `base[index]`.
    fn index(&mut self, base: Tx, index: &Expr) -> Res<Tx> {
        if base.ty == Ty::Null {
            return Ok(Tx::null());
        }
        if let Ty::Tuple(n) = base.ty {
            // Only a literal position names a field.
            let Some(k) = int_literal(index).or_else(|| match index {
                Expr::Param(p) => match self.params.get(p) {
                    Some(Value::Int(i)) => Some(*i),
                    _ => None,
                },
                _ => None,
            }) else {
                return unsup("index or slice");
            };
            let at = if k < 0 { n as i64 + k } else { k };
            if !(0..n as i64).contains(&at) {
                return Ok(Tx::null());
            }
            let b = self.sx(base.e);
            let field = SqlExpr::Text(tuple_field(at as usize));
            return Ok(Tx::sql(
                call("struct_extract", vec![b, field]),
                Ty::Unknown,
                true,
            ));
        }
        let Some(elem) = base.ty.list_elem() else {
            return unsup("index or slice");
        };
        let i = self.expr(index)?;
        match i.ty {
            Ty::Null => return Ok(Tx::null()),
            Ty::Known(ScalarKind::Integer) | Ty::Unknown => {}
            _ => return semantic("a list index must be an integer".into()),
        }
        let b = self.sx(base.e);
        let i = self.sx(i.e);
        // Cypher counts from 0 (and from the end when negative); DuckDB from 1 (and -1).
        let zero = self.bind(Value::Int(0));
        let one = self.bind(Value::Int(1));
        let at = SqlExpr::Case {
            operand: None,
            whens: vec![(
                bin(BinOp::Ge, i.clone(), zero),
                bin(BinOp::Add, i.clone(), one),
            )],
            else_: Some(bx(i)),
        };
        Ok(Tx::sql(call("list_extract", vec![b, at]), elem.ty(), true))
    }

    /// `base[from..to]`, as the stored engine: bounds counted from 0, negative from the end,
    /// clamped to the list; a null bound is a null list.
    fn slice(&mut self, base: Tx, from: Option<&Expr>, to: Option<&Expr>) -> Res<Tx> {
        if base.ty == Ty::Null {
            return Ok(Tx::null());
        }
        let Some(elem) = base.ty.list_elem() else {
            return unsup("index or slice");
        };
        let b = self.sx(base.e);
        let len = call("len", vec![b.clone()]);
        let zero = self.bind(Value::Int(0));
        let bound = |cx: &mut Self, e: Option<&Expr>, default: SqlExpr| -> Res<Option<SqlExpr>> {
            let Some(e) = e else { return Ok(Some(default)) };
            let t = cx.expr(e)?;
            match t.ty {
                Ty::Null => return Ok(None),
                Ty::Known(ScalarKind::Integer) | Ty::Unknown => {}
                _ => return semantic("a slice bound must be an integer".into()),
            }
            let x = cx.sx(t.e);
            Ok(Some(SqlExpr::Case {
                operand: None,
                whens: vec![(
                    bin(BinOp::Lt, x.clone(), zero.clone()),
                    call(
                        "greatest",
                        vec![bin(BinOp::Add, len.clone(), x.clone()), zero.clone()],
                    ),
                )],
                else_: Some(bx(call("least", vec![x, len.clone()]))),
            }))
        };
        let (Some(f), Some(t)) = (
            bound(self, from, zero.clone())?,
            bound(self, to, len.clone())?,
        ) else {
            return Ok(Tx::null());
        };
        // DuckDB's list_slice is 1-based and inclusive; an empty range is `[]` either way.
        let one = self.bind(Value::Int(1));
        let e = call("list_slice", vec![b, bin(BinOp::Add, f, one), t]);
        Ok(Tx::sql(e, Ty::List(elem), true))
    }

    /// `n{.a, k: e, .*}` of a node or relationship: a map, null for an absent variable.
    fn map_projection(&mut self, name: &str, items: &[MapItem]) -> Res<Tx> {
        let var = self.var(name)?;
        let Some(first) = first_key(&var) else {
            return unsup("map projection of a value");
        };
        let mut entries = vec![];
        for item in items {
            match item {
                MapItem::Prop(k) => entries.push((k.clone(), self.prop_tx(&var, k)?, false)),
                MapItem::Entry(k, e) => entries.push((k.clone(), self.expr(e)?, false)),
                // The stored graph's properties: those that are not null, without `entity_id`
                // or `acl_*` (as `keys()`).
                MapItem::AllProps => {
                    let mut names = BTreeSet::new();
                    let tables: Vec<Tbl> = match &var {
                        Var::Node { v, .. } => vec![Tbl::V(v)],
                        Var::Rel { e, .. } => vec![Tbl::E(e)],
                        Var::Union(u) => u.slices.iter().map(|s| s.0).collect(),
                        Var::Scalar { .. } => vec![],
                    };
                    for t in tables {
                        for (n, _) in props_of(t.props(), t.key()) {
                            if n != "entity_id"
                                && !n.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("acl_"))
                            {
                                names.insert(n);
                            }
                        }
                    }
                    for n in names {
                        let t = self.prop_tx(&var, &n)?;
                        entries.push((n, t, true));
                    }
                }
            }
        }
        let m = self.map_of(entries);
        let e = self.sx(m.e);
        Ok(Tx::sql(null_if_absent(first, e), Ty::Map, true))
    }

    fn list_items(&mut self, e: &Expr) -> Res<Vec<Tx>> {
        match e {
            Expr::List(items) => items.iter().map(|i| self.expr(i)).collect(),
            Expr::Literal(Value::List(vs)) => vs.iter().map(Tx::val).collect(),
            Expr::Param(p) => match self.params.get(p) {
                Some(Value::List(vs)) => vs.iter().map(Tx::val).collect(),
                Some(_) => semantic(format!("parameter ${p} must be a list")),
                None => Err(TranslateError::MissingParameter(p.clone())),
            },
            _ => unsup("IN over a non-literal list"),
        }
    }

    fn expr(&mut self, e: &Expr) -> Res<Tx> {
        match e {
            Expr::Literal(v) => self.value(v),
            Expr::Param(p) => match self.params.get(p) {
                Some(v) => self.value(v),
                None => Err(TranslateError::MissingParameter(p.clone())),
            },
            Expr::Var(v) if self.consts.iter().any(|(n, ..)| n == v) => {
                let (_, e, ty) = self.consts.iter().rev().find(|(n, ..)| n == v).unwrap();
                Ok(match e.clone() {
                    E::Val(value) => Tx::val(&value)?,
                    E::Sql(s) => Tx::sql(s, *ty, true),
                })
            }
            Expr::Var(v) => match self.var(v)? {
                Var::Scalar {
                    alias,
                    column,
                    ty,
                    nullable,
                } => Ok(Tx::sql(col(&alias, &column), ty, nullable)),
                _ => unsup("node or relationship used as a value"),
            },
            Expr::Prop(base, name) => match &**base {
                // A map value's keys are not known here (nor is a lambda parameter's type).
                Expr::Var(v) if self.consts.iter().any(|(n, ..)| n == v) => {
                    unsup("property access on a value")
                }
                Expr::Var(v) => match self.var(v)? {
                    Var::Scalar { ty, .. } if ty.composite() => unsup("property access on a value"),
                    var => self.prop_tx(&var, name),
                },
                _ => unsup("property access on a value"),
            },
            Expr::Call {
                name,
                distinct,
                args,
            } if AGGREGATES.contains(&name.as_str()) => self.aggregate(name, *distinct, args),
            Expr::Call { name, args, .. } => self.function(name, args),
            Expr::CountStar => {
                self.agg_guard()?;
                Ok(Tx::sql(
                    SqlExpr::Func {
                        name: "count".into(),
                        distinct: false,
                        args: vec![SqlExpr::Star],
                        filter: None,
                    },
                    Ty::Known(ScalarKind::Integer),
                    false,
                ))
            }
            Expr::List(items) => {
                let items = items
                    .iter()
                    .map(|i| self.expr(i))
                    .collect::<Res<Vec<_>>>()?;
                Ok(self.list_of(items))
            }
            Expr::Map(entries) => {
                let entries = entries
                    .iter()
                    .map(|(k, e)| Ok((k.clone(), self.expr(e)?, false)))
                    .collect::<Res<Vec<_>>>()?;
                Ok(self.map_of(entries))
            }
            Expr::Cmp(a, op, b) => {
                let (va, vb) = (self.entity_var(a)?, self.entity_var(b)?);
                if va.is_some() || vb.is_some() {
                    return self.entity_cmp(*op, (a, va), (b, vb));
                }
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                self.cmp(*op, a, b)
            }
            // Only a chain with a computed middle is still one here; SQL would compute it twice.
            Expr::Chain(..) => unsup("chained comparison with a computed middle value"),
            Expr::Arith(a, op, b) => {
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                self.arith(*op, a, b)
            }
            Expr::Neg(a) => {
                let a = self.expr(a)?;
                Self::want_number("unary minus", &a)?;
                let (ty, n) = (a.ty, a.nullable);
                let e = self.sx(a.e);
                Ok(Tx::sql(SqlExpr::Neg(bx(e)), ty, n))
            }
            Expr::Text(a, TextOp::Regex, _) => {
                let _ = a;
                unsup("regular expression")
            }
            Expr::Text(a, op, b) => {
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                let is_str = |t: Ty| matches!(t, Ty::Known(ScalarKind::String) | Ty::Unknown);
                if a.ty == Ty::Null || b.ty == Ty::Null || !is_str(a.ty) || !is_str(b.ty) {
                    return Ok(Tx::null());
                }
                let f = match op {
                    TextOp::StartsWith => "starts_with",
                    TextOp::EndsWith => "suffix",
                    _ => "contains",
                };
                let (l, r) = (self.sx(a.e), self.sx(b.e));
                Ok(Tx::boolean(call(f, vec![l, r])))
            }
            Expr::IsNull(a, negated) => {
                if let Some(var) = self.entity_var(a)? {
                    let first = first_key(&var).expect("a node or relationship has a key");
                    let e = SqlExpr::IsNull(bx(first), *negated);
                    return Ok(Tx::sql(e, Ty::Known(ScalarKind::Boolean), false));
                }
                let a = self.expr(a)?;
                let e = match self.sx(a.e) {
                    // An unmapped property is NULL: the test is a constant a warehouse scan
                    // need not carry (so its LIMIT can still be pushed).
                    SqlExpr::Null => SqlExpr::Bool(!*negated),
                    e => SqlExpr::IsNull(bx(e), *negated),
                };
                Ok(Tx::sql(e, Ty::Known(ScalarKind::Boolean), false))
            }
            Expr::In(a, list)
                if !matches!(
                    &**list,
                    Expr::List(_) | Expr::Literal(Value::List(_)) | Expr::Param(_)
                ) && self.label_list(list)?.is_none() =>
            {
                // Membership in a computed list is `any(x IN list WHERE x = a)`, which has the
                // stored engine's null rules (a null item or operand leaves it unknown).
                let var = " in".to_string();
                let p = Expr::Cmp(Box::new(Expr::Var(var.clone())), CmpOp::Eq, a.clone());
                self.quantifier(Quantifier::Any, &var, list, &p)
            }
            Expr::In(a, list) => {
                if let Some((label, first)) = self.label_list(list)? {
                    // `x IN labels(n)` is `x = <its one label>`, NULL for an absent variable.
                    let a = self.expr(a)?;
                    let label = Tx {
                        nullable: matches!(label, E::Sql(_)),
                        e: label,
                        ty: Ty::Known(ScalarKind::String),
                    };
                    let t = self.cmp(CmpOp::Eq, a, label)?;
                    let e = self.sx(t.e);
                    return Ok(Tx::boolean(null_if_absent(first, e)));
                }
                let a = self.expr(a)?;
                let items = self.list_items(list)?;
                if items.is_empty() {
                    return Ok(Tx::sql(
                        SqlExpr::Bool(false),
                        Ty::Known(ScalarKind::Boolean),
                        false,
                    ));
                }
                if a.ty == Ty::Null {
                    return Ok(Tx::null());
                }
                let kept: Vec<Tx> = items
                    .into_iter()
                    .filter(|i| compatible(a.ty, i.ty))
                    .collect();
                if kept.is_empty() {
                    return Ok(Tx::boolean(self.null_or(vec![a], SqlExpr::Bool(false))));
                }
                let float = a.ty == Ty::Known(ScalarKind::Float);
                let literals = kept
                    .iter()
                    .all(|i| matches!(&i.e, E::Val(v) if !matches!(v, Value::Null)));
                let x = self.sx(a.e);
                let l: Vec<SqlExpr> = kept.into_iter().map(|i| self.sx(i.e)).collect();
                if !float {
                    return Ok(Tx::boolean(SqlExpr::In(bx(x), l)));
                }
                // NaN is in no list: false, or null when the list holds a null.
                let nulls = l.iter().map(|i| SqlExpr::IsNull(bx(i.clone()), false));
                let nan = SqlExpr::Case {
                    operand: None,
                    whens: vec![(fold(BinOp::Or, false, nulls.collect()), SqlExpr::Null)],
                    else_: Some(bx(SqlExpr::Bool(false))),
                };
                // A conjunct with the plain IN, so a source can still take it.
                let not_nan = SqlExpr::Not(bx(call("isnan", vec![x.clone()])));
                // Without a null item, just `NOT isnan(x)`: a source can take it.
                let rest = if literals {
                    not_nan
                } else {
                    bin(BinOp::Or, not_nan, nan)
                };
                Ok(Tx::boolean(bin(BinOp::And, SqlExpr::In(bx(x), l), rest)))
            }
            Expr::And(a, b) | Expr::Or(a, b) | Expr::Xor(a, b) => {
                let op = match e {
                    Expr::And(..) => BinOp::And,
                    Expr::Or(..) => BinOp::Or,
                    _ => BinOp::Xor,
                };
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                let (l, r) = (self.sx(a.e), self.sx(b.e));
                Ok(Tx::boolean(bin(op, l, r)))
            }
            Expr::Not(a) => {
                let a = self.expr(a)?;
                let e = self.sx(a.e);
                Ok(Tx::boolean(SqlExpr::Not(bx(e))))
            }
            Expr::HasLabels(a, labels) => {
                let Expr::Var(v) = &**a else {
                    return unsup("label test on a value");
                };
                let var = self.var(v)?;
                if labels.len() > 1 {
                    return unsup("multiple labels");
                }
                let holds = match &var {
                    Var::Node { v, .. } => {
                        SqlExpr::Bool(labels.first().is_some_and(|l| *l == v.label))
                    }
                    Var::Union(u) if !u.rel => {
                        let l = self.bind(Value::Str(labels.first().cloned().unwrap_or_default()));
                        bin(BinOp::Eq, u.disc.clone(), l)
                    }
                    Var::Scalar { .. } => return unsup("label test on a value"),
                    _ => return semantic("label test on a relationship".into()),
                };
                let first = first_key(&var).expect("a node has a key");
                Ok(Tx::boolean(null_if_absent(first, holds)))
            }
            Expr::Index(base, index) => {
                let (Some((label, first)), Some(k)) = (self.label_list(base)?, int_literal(index))
                else {
                    let b = self.expr(base)?;
                    return self.index(b, index);
                };
                // A one-element list: `[0]` and `[-1]` are the label, anything else is NULL.
                if k != 0 && k != -1 {
                    return Ok(Tx::null());
                }
                let b = self.sx(label);
                Ok(Tx::sql(
                    null_if_absent(first, b),
                    Ty::Known(ScalarKind::String),
                    true,
                ))
            }
            Expr::Slice(base, from, to) => {
                let b = self.expr(base)?;
                self.slice(b, from.as_deref(), to.as_deref())
            }
            Expr::Case {
                operand,
                whens,
                otherwise,
            } => {
                let mut out = vec![];
                let mut tys = vec![];
                for (w, t) in whens {
                    let cond = match operand {
                        Some(o) => {
                            let (o, w) = (self.expr(o)?, self.expr(w)?);
                            self.cmp(CmpOp::Eq, o, w)?
                        }
                        None => self.expr(w)?,
                    };
                    let cond = self.sx(cond.e);
                    let then = self.expr(t)?;
                    tys.push(then.ty);
                    out.push((cond, self.sx(then.e)));
                }
                let else_ = match otherwise {
                    Some(o) => {
                        let o = self.expr(o)?;
                        tys.push(o.ty);
                        Some(bx(self.sx(o.e)))
                    }
                    None => None,
                };
                let mut known = tys.iter().filter(|t| **t != Ty::Null);
                let ty = match known.next() {
                    Some(f) if known.all(|t| t == f) => *f,
                    _ => Ty::Unknown,
                };
                // SQL gives a CASE one type: DuckDB would cast one branch to the other's (or
                // fail), where Cypher keeps each value's own.
                let mut kinds = tys.iter().filter_map(|t| match t {
                    Ty::Known(k) => Some(*k),
                    _ => None,
                });
                if let Some(first) = kinds.next() {
                    if kinds.any(|k| k != first) {
                        return unsup("CASE whose branches have different types");
                    }
                }
                let mut shapes = tys.iter().filter(|t| !matches!(t, Ty::Null | Ty::Unknown));
                if let Some(first) = shapes.next() {
                    if shapes.any(|t| t != first) {
                        return unsup("CASE whose branches have different types");
                    }
                }
                Ok(Tx::sql(
                    SqlExpr::Case {
                        operand: None,
                        whens: out,
                        else_,
                    },
                    ty,
                    true,
                ))
            }
            Expr::ListComp {
                var,
                list,
                filter,
                map,
            } => self.comprehension(var, list, filter.as_deref(), map.as_deref()),
            Expr::Quantifier {
                kind,
                var,
                list,
                predicate,
            } => {
                let Some((label, first)) = self.label_list(list)? else {
                    return self.quantifier(*kind, var, list, predicate);
                };
                // Over the one-element `labels(n)`, `any`, `all` and `single` are the predicate
                // itself and `none` its negation; an absent variable makes the list NULL.
                self.consts
                    .push((var.clone(), label, Ty::Known(ScalarKind::String)));
                let p = self.expr(predicate);
                self.consts.pop();
                let p = self.sx(p?.e);
                let p = if *kind == Quantifier::None {
                    SqlExpr::Not(bx(p))
                } else {
                    p
                };
                Ok(Tx::boolean(null_if_absent(first, p)))
            }
            Expr::Reduce { .. } => unsup("reduce"),
            Expr::MapProjection { var, items } => self.map_projection(var, items),
            Expr::Exists(..) => unsup("EXISTS"),
            Expr::Subquery { .. } => unsup("a subquery or shortestPath"),
        }
    }

    // ---- projection -----------------------------------------------------------------------

    fn count(&mut self, e: &Expr, what: &str) -> Res<SqlExpr> {
        let v = match e {
            Expr::Literal(v) => Some(v),
            Expr::Param(p) => self.params.get(p),
            _ => None,
        };
        match v {
            Some(Value::Int(n)) if *n >= 0 => Ok(self.bind(Value::Int(*n))),
            _ => semantic(format!(
                "{what} must be a non-negative integer literal or parameter"
            )),
        }
    }

    /// `RETURN` / `WITH`: one `SELECT`. With aggregates, the non-aggregate items are the
    /// grouping key.
    fn projection(&mut self, p: &Projection, with: bool) -> Res<Proj<'a>> {
        if self.from.is_none() {
            return unsup(if with {
                "WITH without MATCH"
            } else {
                "RETURN without MATCH"
            });
        }
        // `*` is every named variable, then the explicit items.
        let mut fields: Vec<(String, Expr, Option<String>)> = vec![];
        if p.star {
            for (n, _) in &self.vars {
                fields.push((n.clone(), Expr::Var(n.clone()), None));
            }
        }
        for it in &p.items {
            if with && it.alias.is_none() && !matches!(it.expr, Expr::Var(_)) {
                return semantic("expression in WITH must be aliased (use AS)".into());
            }
            fields.push((it.name().to_string(), it.expr.clone(), it.alias.clone()));
        }
        if with {
            let mut seen = BTreeSet::new();
            if let Some((n, ..)) = fields.iter().find(|(n, ..)| !seen.insert(n.as_str())) {
                return semantic(format!("multiple WITH items are named {n}"));
            }
        } else {
            // As the stored engine: RETURN may repeat an identical column, never a clashing one.
            for (i, (n, e, _)) in fields.iter().enumerate() {
                if fields[..i].iter().any(|(m, f, _)| m == n && f != e) {
                    return semantic(format!("duplicate column name {n}"));
                }
            }
        }
        let grouping = fields.iter().any(|(_, e, _)| e.has_aggregate());
        self.reduce_locally |= grouping || p.limit.is_some();
        self.agg_allowed = true;
        let mut items: Vec<SelectItem> = vec![];
        let mut group_by: Vec<SqlExpr> = vec![];
        let mut out: Vec<PField<'a>> = vec![];
        // Output alias of each scalar field, for ORDER BY.
        let mut scalar_alias: Vec<Option<String>> = vec![];
        for (name, expr, _) in &fields {
            scalar_alias.push(None);
            let var = match expr {
                Expr::Var(v) => Some(self.var(v)?),
                _ => None,
            };
            match var {
                Some(var @ (Var::Node { .. } | Var::Rel { .. } | Var::Union(_))) => {
                    let slot = slot_of(&var);
                    let f =
                        self.project(name, &var, &slot, with, grouping, &mut items, &mut group_by)?;
                    out.push(f);
                }
                _ => {
                    let t = self.expr(expr)?;
                    let (ty, nullable) = (t.ty, t.nullable);
                    let constant = matches!(&t.e, E::Val(_) | E::Sql(SqlExpr::Null));
                    let e = self.sx(t.e);
                    // A later filter on a WITH value is pushed down as its expression: the
                    // value is guarded like a filter (see `guarded`).
                    let e = if with && !constant && !expr.has_aggregate() {
                        self.guarded(e, true)
                    } else {
                        e
                    };
                    // The same bind numbers appear in the key, so DuckDB matches the expressions.
                    if grouping && !expr.has_aggregate() && !constant {
                        group_by.push(e.clone());
                    }
                    let alias = format!("{}{}", if with { "w" } else { "c" }, items.len());
                    *scalar_alias.last_mut().unwrap() = Some(alias.clone());
                    items.push(SelectItem::Expr(e, Some(alias.clone())));
                    out.push(PField::Scalar(name.clone(), ty, nullable, alias));
                }
            }
        }
        let mut order = vec![];
        // A RETURN alias inside an ORDER BY expression stands for its item, as in the stored
        // engine (`RETURN o AS x ORDER BY x.amount`, `RETURN count(*) AS n ORDER BY -n`).
        let aliases: Vec<(&str, &Expr)> = fields
            .iter()
            .filter(|(_, _, a)| a.is_some())
            .map(|(n, e, _)| (n.as_str(), e))
            .collect();
        for s in &p.order {
            let expr = with_aliases(&s.expr, &aliases);
            let hit = fields
                .iter()
                .zip(&scalar_alias)
                .find_map(|((_, e, alias), sa)| {
                    let by_alias = matches!(&s.expr, Expr::Var(v) if alias.as_deref() == Some(v));
                    sa.clone().filter(|_| by_alias || *e == expr)
                });
            let hit_ty =
                fields
                    .iter()
                    .zip(&scalar_alias)
                    .zip(&out)
                    .find_map(|(((_, e, alias), sa), f)| {
                        let by_alias =
                            matches!(&s.expr, Expr::Var(v) if alias.as_deref() == Some(v));
                        match f {
                            PField::Scalar(_, ty, ..)
                                if sa.is_some() && (by_alias || *e == expr) =>
                            {
                                Some(*ty)
                            }
                            _ => None,
                        }
                    });
            if hit_ty.is_some_and(Ty::composite) {
                return unsup("ordering of lists or maps");
            }
            let e = match hit {
                Some(a) => SqlExpr::Column(None, a),
                None if p.distinct => {
                    return semantic(
                        "ORDER BY after RETURN DISTINCT must use returned values".into(),
                    )
                }
                None => {
                    let t = self.expr(&expr)?;
                    // Ordering by a constant (a literal, a parameter, a property no table has) is
                    // a no-op in Cypher, and DuckDB refuses a bare constant sort key. Literals and
                    // parameters are still unbound values here, so dropping one leaves no bind.
                    if matches!(t.e, E::Val(_) | E::Sql(SqlExpr::Null | SqlExpr::Bool(_))) {
                        continue;
                    }
                    if t.ty.composite() {
                        return unsup("ordering of lists or maps");
                    }
                    self.sx(t.e)
                }
            };
            order.push((e, s.descending));
        }
        self.agg_allowed = false;
        let limit = p
            .limit
            .as_ref()
            .map(|l| self.count(l, "LIMIT"))
            .transpose()?;
        let offset = p.skip.as_ref().map(|l| self.count(l, "SKIP")).transpose()?;
        let wh = std::mem::take(&mut self.wh);
        let select = Select {
            distinct: p.distinct,
            items,
            from: self.from.take(),
            joins: std::mem::take(&mut self.joins),
            where_: (!wh.is_empty()).then(|| fold(BinOp::And, true, wh)),
            group_by,
            having: None,
            order,
            limit,
            offset,
        };
        Ok(Proj {
            select,
            fields: out,
        })
    }
}
