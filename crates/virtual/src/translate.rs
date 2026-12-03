//! Translates a fixed-length, directed Cypher query into one DuckDB statement.
//!
//! Every value (literals, parameters, constants taken from the mapping) is a bind. Identifiers
//! come only from the validated mapping. Each `WITH` becomes a CTE whose columns are positional
//! (`w0`, `w1`, …): DuckDB resolves identifiers case-insensitively, so Cypher names that differ
//! only by case must never become SQL names. A node or relationship carried through it keeps a
//! map from table column to CTE column. `OPTIONAL MATCH` is a
//! `LEFT JOIN` to a sub-select that holds the whole pattern and its own `WHERE`, correlated on
//! the keys of the variables it reuses. `UNION` branches are translated independently and share
//! the bind list.

use std::collections::{BTreeMap, BTreeSet};

use brainwire_core::value::Value;
use brainwire_cypher::ast::{
    ArithOp, Clause, CmpOp, Direction, Expr, NodePat, Pattern, Projection, Quantifier, Query,
    RelPat, TextOp, AGGREGATES,
};

use crate::mapping::{AclColumns, EdgeTable, VertexTable, VirtualMapping};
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
    /// `AT (VERSION => n)` on every table reference.
    pub snapshot: Option<u64>,
    /// A column missing here compares plainly (no type-compatibility folding).
    pub column_types: ColumnTypes,
    /// `table -> DATE / TIMESTAMP / TIMESTAMPTZ columns`. Each is read through `bw_iso` at the
    /// table reference, so it is the ISO-8601 text a stored graph holds (`ScalarKind::String`
    /// in `column_types`) for every comparison, function, key and entity id.
    pub temporal: BTreeMap<String, BTreeSet<String>>,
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct Translation {
    pub sql: String,
    pub binds: Vec<Value>,
    pub columns: Vec<OutputColumn>,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum TranslateError {
    #[error("{construct} is not supported on virtual graphs")]
    Unsupported { construct: &'static str },
    #[error("{0}")]
    Semantic(String),
}

type Res<T> = Result<T, TranslateError>;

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
}

/// A value not yet bound (so a dropped value never leaves an unused bind) or SQL.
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
        };
        Ok(Tx {
            e: E::Val(v.clone()),
            ty: Ty::Known(ty),
            nullable: false,
        })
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

fn bx(e: SqlExpr) -> Box<SqlExpr> {
    Box::new(e)
}

fn bin(op: BinOp, l: SqlExpr, r: SqlExpr) -> SqlExpr {
    SqlExpr::Bin(op, bx(l), bx(r))
}

fn call(name: &str, args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Func {
        name: name.into(),
        distinct: false,
        args,
        filter: None,
    }
}

fn fold(op: BinOp, empty: bool, parts: Vec<SqlExpr>) -> SqlExpr {
    parts
        .into_iter()
        .reduce(|a, b| bin(op, a, b))
        .unwrap_or(SqlExpr::Bool(empty))
}

fn col(alias: &str, c: &str) -> SqlExpr {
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

fn acl_columns(a: &AclColumns) -> [Option<&String>; 6] {
    [
        Some(&a.allow),
        a.deny.as_ref(),
        a.connector_ids.as_ref(),
        a.source_table.as_ref(),
        a.sources.as_ref(),
        a.document_id.as_ref(),
    ]
}

/// Table column -> positional column, for a variable carried through a `WITH` or out of an
/// `OPTIONAL MATCH` sub-select.
type Carried = std::rc::Rc<BTreeMap<String, String>>;

/// Column `c` of a variable: `alias.c`, or the positional column it was carried as.
fn vcol(alias: &str, carried: Option<&Carried>, c: &str) -> SqlExpr {
    match carried.and_then(|m| m.get(c)) {
        Some(name) => col(alias, name),
        None => col(alias, c),
    }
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
fn entity_id_sql(cols: Vec<SqlExpr>) -> SqlExpr {
    match <[SqlExpr; 1]>::try_from(cols) {
        Ok([c]) => SqlExpr::Cast(bx(c), "VARCHAR".into()),
        // `json_array(NULL, NULL)` is the text `[null,null]`, not NULL.
        Err(cols) => null_if_absent(
            cols[0].clone(),
            SqlExpr::Cast(bx(call("json_array", cols)), "VARCHAR".into()),
        ),
    }
}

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
    if let (true, Some(a)) = (with_acl, &v.acl) {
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

/// What a node or relationship counts as in `count(x)`: its key, NULL when it is absent.
fn ident(var: &Var) -> Option<SqlExpr> {
    let (alias, carried, key) = match var {
        Var::Node { v, alias, carried } => (alias, carried, &v.key),
        Var::Rel { e, alias, carried } => (alias, carried, &e.key),
        Var::Scalar { .. } => return None,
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

/// The first key column of a node or relationship variable: NULL exactly when it is absent.
fn first_key(var: &Var) -> Option<SqlExpr> {
    match var {
        Var::Node { v, alias, carried } => Some(vcol(alias, carried.as_ref(), &v.key[0])),
        Var::Rel { e, alias, carried } => Some(vcol(alias, carried.as_ref(), &e.key[0])),
        Var::Scalar { .. } => None,
    }
}

/// A projected field; in a `WITH`, a node or relationship carries its column map and a scalar
/// its positional column.
enum PField<'a> {
    Node(String, &'a VertexTable, Carried),
    Rel(String, &'a EdgeTable, Carried),
    Scalar(String, Ty, bool, String),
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
            group_by.push(e.clone());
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
    from: Option<TableRef>,
    joins: Vec<Join>,
    wh: Vec<SqlExpr>,
    /// Relationships already matched in the current `MATCH`: `(type, alias, table)`.
    clause_rels: Vec<(&'a str, String, &'a EdgeTable)>,
    /// One CTE per `WITH` (and the one-row `dual`), shared by every `UNION` branch.
    ctes: Vec<(String, Select)>,
    dual: bool,
    /// While translating an `OPTIONAL MATCH` sub-select: the enclosing scope, and the outer
    /// variables the pattern reused as `(name, alias of the inner copy)`.
    outer: Vec<(String, Var<'a>)>,
    corr: Vec<(String, String)>,
    agg_allowed: bool,
    in_agg: bool,
    /// Quantifier variables bound to a constant (`any(l IN labels(n) WHERE …)`), innermost last.
    consts: Vec<(String, Value)>,
}

fn output_column(f: &PField, with_acl: bool) -> OutputColumn {
    match f {
        PField::Node(name, v, _) => OutputColumn::Node {
            name: name.clone(),
            label: v.label.clone(),
            key_width: v.key.len(),
            props: props_of(&v.properties, &v.key)
                .into_iter()
                .map(|(n, _)| n)
                .collect(),
            acl: with_acl && v.acl.is_some(),
        },
        PField::Rel(name, e, _) => OutputColumn::Rel {
            name: name.clone(),
            rel_type: e.rel_type.clone(),
            key_width: e.key.len(),
            props: props_of(&e.properties, &e.key)
                .into_iter()
                .map(|(n, _)| n)
                .collect(),
            source_label: e.source.label.clone(),
            target_label: e.target.label.clone(),
        },
        PField::Scalar(name, ..) => OutputColumn::Scalar { name: name.clone() },
    }
}

pub fn translate(
    query: &Query,
    mapping: &VirtualMapping,
    params: &BTreeMap<String, Value>,
    options: &TranslateOptions,
) -> Result<Translation, TranslateError> {
    let mut cx = Cx {
        m: mapping,
        params,
        opts: options,
        binds: vec![],
        vars: vec![],
        counter: 0,
        from: None,
        joins: vec![],
        wh: vec![],
        clause_rels: vec![],
        ctes: vec![],
        dual: false,
        outer: vec![],
        corr: vec![],
        agg_allowed: false,
        in_agg: false,
        consts: vec![],
    };
    let (body, columns) = cx.branch(&query.clauses)?;
    let mut unions = vec![];
    for (all, clauses) in &query.unions {
        if query.unions.iter().any(|(a, _)| a != all) {
            return semantic("UNION and UNION ALL cannot be mixed".into());
        }
        let (select, cols) = cx.branch(clauses)?;
        let names = |c: &[OutputColumn]| -> Vec<String> {
            c.iter()
                .map(|c| match c {
                    OutputColumn::Scalar { name }
                    | OutputColumn::Node { name, .. }
                    | OutputColumn::Rel { name, .. } => name.clone(),
                })
                .collect()
        };
        if names(&cols) != names(&columns) {
            return semantic("all sub queries in a UNION must have the same field names".into());
        }
        if cols != columns {
            return unsup("UNION of differently shaped results");
        }
        unions.push((*all, select));
    }
    let sql = render(
        &SqlQuery {
            with: std::mem::take(&mut cx.ctes),
            body,
            unions,
        },
        &cx.binds,
    );
    Ok(Translation {
        sql,
        binds: cx.binds,
        columns,
    })
}

impl<'a> Cx<'a> {
    /// Translates one clause chain (a whole query, or one `UNION` part) into a `Select`.
    fn branch(&mut self, clauses: &[Clause]) -> Res<(Select, Vec<OutputColumn>)> {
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
                Clause::Call { .. } => return unsup("CALL"),
                Clause::Unwind { .. } => return unsup("UNWIND"),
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
                    return Ok((pr.select, columns));
                }
                Clause::Return(_) => return semantic("RETURN must be the last clause".into()),
            }
        }
        semantic("query must end with RETURN".into())
    }

    /// `WITH` closes the current block as a CTE and opens a new one over it.
    fn with_clause(&mut self, p: &Projection) -> Res<()> {
        let Proj { select, fields } = self.projection(p, true)?;
        let (cte, w) = (self.cte("s"), self.alias("w"));
        self.ctes.push((cte.clone(), select));
        self.from = Some(TableRef {
            name: cte,
            alias: w.clone(),
            at_version: None,
        });
        self.joins.clear();
        self.wh.clear();
        self.vars.clear();
        self.clause_rels.clear();
        for f in fields {
            let alias = w.clone();
            self.vars.push(match f {
                PField::Node(n, v, carried) => (
                    n,
                    Var::Node {
                        v,
                        alias,
                        carried: Some(carried),
                    },
                ),
                PField::Rel(n, e, carried) => (
                    n,
                    Var::Rel {
                        e,
                        alias,
                        carried: Some(carried),
                    },
                ),
                PField::Scalar(n, ty, nullable, column) => (
                    n,
                    Var::Scalar {
                        alias,
                        column,
                        ty,
                        nullable,
                    },
                ),
            });
        }
        // Cypher filters after ORDER BY / SKIP / LIMIT, i.e. on the projected rows.
        if let Some(w) = &p.where_ {
            let t = self.expr(w)?;
            let e = self.sx(t.e);
            self.wh.push(e);
        }
        Ok(())
    }

    /// The pattern and its own `WHERE` become a sub-select that is `LEFT JOIN`ed on the keys of
    /// the variables it reuses; no match leaves the new variables NULL.
    fn optional_match(&mut self, patterns: &[Pattern], where_: Option<&Expr>) -> Res<()> {
        if self.from.is_none() {
            if !self.dual {
                self.dual = true;
                self.ctes.push((
                    DUAL.into(),
                    Select {
                        distinct: false,
                        items: vec![SelectItem::Expr(SqlExpr::Bool(true), Some("d".into()))],
                        from: None,
                        joins: vec![],
                        where_: None,
                        group_by: vec![],
                        having: None,
                        order: vec![],
                        limit: None,
                        offset: None,
                    },
                ));
            }
            let u = self.alias("u");
            self.from = Some(TableRef {
                name: DUAL.into(),
                alias: u,
                at_version: None,
            });
        }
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
        let (select, on, new_vars) = sub?;
        self.joins.push(Join {
            kind: JoinKind::Left,
            right: JoinSource::Sub(Box::new(select), oalias),
            on,
        });
        self.vars.extend(new_vars);
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn optional_sub(
        &mut self,
        patterns: &[Pattern],
        where_: Option<&Expr>,
        oalias: &str,
    ) -> Res<(Select, SqlExpr, Vec<(String, Var<'a>)>)> {
        for p in patterns {
            self.pattern(p)?;
        }
        if let Some(w) = where_ {
            let t = self.expr(w)?;
            let e = self.sx(t.e);
            self.wh.push(e);
        }
        let mut items = vec![SelectItem::Expr(
            SqlExpr::Bool(true),
            Some("present".into()),
        )];
        let mut on = vec![];
        for (i, (name, inner)) in self.corr.iter().enumerate() {
            let Some((_, Var::Node { v, alias, carried })) =
                self.outer.iter().find(|(n, _)| n == name)
            else {
                continue;
            };
            for (j, k) in v.key.iter().enumerate() {
                let jk = format!("jk{i}_{j}");
                items.push(SelectItem::Expr(col(inner, k), Some(jk.clone())));
                on.push(bin(
                    BinOp::Eq,
                    col(oalias, &jk),
                    vcol(alias, carried.as_ref(), k),
                ));
            }
        }
        let mut new_vars = vec![];
        for (name, var) in &self.vars {
            if self.corr.iter().any(|(n, _)| n == name) {
                continue;
            }
            let entries = match var {
                Var::Node { v, alias, .. } => node_entries(v, alias, None, self.acl_on()),
                Var::Rel { e, alias, .. } => rel_entries(e, alias, None),
                Var::Scalar { .. } => continue,
            };
            let carried = push_entries(entries, true, false, &mut items, &mut vec![]);
            let carried = Some(carried);
            let alias = oalias.to_string();
            new_vars.push((
                name.clone(),
                match var {
                    Var::Node { v, .. } => Var::Node { v, alias, carried },
                    Var::Rel { e, .. } => Var::Rel { e, alias, carried },
                    Var::Scalar { .. } => unreachable!(),
                },
            ));
        }
        let wh = std::mem::take(&mut self.wh);
        let select = Select {
            distinct: false,
            items,
            from: self.from.take(),
            joins: std::mem::take(&mut self.joins),
            where_: (!wh.is_empty()).then(|| fold(BinOp::And, true, wh)),
            group_by: vec![],
            having: None,
            order: vec![],
            limit: None,
            offset: None,
        };
        Ok((select, fold(BinOp::And, true, on), new_vars))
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

    fn table_ref(&self, table: &str, alias: &str) -> TableRef {
        TableRef {
            name: table.into(),
            alias: alias.into(),
            at_version: self.opts.snapshot,
        }
    }

    /// The filter (and the ACL columns of a governed table) apply whenever the reader is
    /// restricted, governed graph or not.
    fn acl_on(&self) -> bool {
        self.opts.visibility_filter
    }

    /// A table reference. Temporal columns read as their ISO-8601 text (`bw_iso`) and `filter`
    /// keeps only some rows; either makes it a CTE over the table, else it is the table itself.
    fn source_ref(&mut self, table: &str, alias: &str, filter: Option<SqlExpr>) -> TableRef {
        let replace: Vec<(SqlExpr, String)> = self
            .opts
            .temporal
            .get(table)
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
            return self.table_ref(table, alias);
        }
        let name = self.cte(if filter.is_some() { "v" } else { "t" });
        let select = Select {
            distinct: false,
            items: vec![SelectItem::Star(replace)],
            from: Some(self.table_ref(table, "")),
            joins: vec![],
            where_: filter,
            group_by: vec![],
            having: None,
            order: vec![],
            limit: None,
            offset: None,
        };
        self.ctes.push((name.clone(), select));
        TableRef {
            name,
            alias: alias.into(),
            at_version: None,
        }
    }

    /// A vertex table reference. Under the filter it keeps only visible rows, so every join,
    /// `OPTIONAL MATCH`, count and aggregate sees visible nodes alone, and an edge survives only
    /// when both endpoints are visible.
    fn vertex_ref(&mut self, v: &VertexTable, alias: &str) -> TableRef {
        if !self.acl_on() {
            return self.source_ref(&v.table, alias, None);
        }
        let c = |n: &Option<String>| {
            n.as_ref()
                .map_or(SqlExpr::Null, |n| SqlExpr::Column(None, n.clone()))
        };
        // No ACL columns: every argument is NULL, i.e. a row without ACL metadata.
        let args = match &v.acl {
            Some(a) => vec![
                c(&Some(a.allow.clone())),
                c(&a.deny),
                c(&a.connector_ids),
                c(&a.source_table),
                c(&a.sources),
                match &a.document_id {
                    Some(d) => SqlExpr::IsNull(bx(c(&Some(d.clone()))), true),
                    None => SqlExpr::Bool(false),
                },
            ],
            None => {
                let mut args = vec![SqlExpr::Null; 5];
                args.push(SqlExpr::Bool(false));
                args
            }
        };
        self.source_ref(&v.table, alias, Some(call("bw_visible", args)))
    }

    fn column_ty(&self, table: &str, column: &str) -> Ty {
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

    fn match_clause(&mut self, patterns: &[Pattern], where_: Option<&Expr>) -> Res<()> {
        self.clause_rels.clear();
        for p in patterns {
            self.pattern(p)?;
        }
        if let Some(w) = where_ {
            let t = self.expr(w)?;
            let e = self.sx(t.e);
            self.wh.push(e);
        }
        Ok(())
    }

    /// `labels(n)` of a node variable: its one label, and the first key column that is NULL
    /// exactly when the variable is an unmatched `OPTIONAL MATCH` one.
    fn label_list(&self, e: &Expr) -> Res<Option<(String, SqlExpr)>> {
        let Expr::Call { name, args, .. } = e else {
            return Ok(None);
        };
        let (true, [Expr::Var(v)]) = (name.eq_ignore_ascii_case("labels"), args.as_slice()) else {
            return Ok(None);
        };
        let var = self.var(v)?;
        let Var::Node { v, .. } = &var else {
            return Ok(None);
        };
        let first = first_key(&var).expect("a node has a key");
        Ok(Some((v.label.clone(), first)))
    }

    /// The label a node pattern is already known to carry: its own, or the one of the variable
    /// it re-uses.
    fn known_label(&self, np: &NodePat) -> Option<String> {
        if let Some(l) = np.labels.first() {
            return Some(l.clone());
        }
        let name = np.var.as_ref()?;
        match self.vars.iter().chain(&self.outer).find(|(n, _)| n == name) {
            Some((_, Var::Node { v, .. })) => Some(v.label.clone()),
            _ => None,
        }
    }

    /// An edge table read in both orientations, for an undirected hop over a self-typed edge:
    /// `bw_s<i>` / `bw_t<i>` are the near and far endpoint columns of each orientation, the
    /// table's own columns (and so the relationship's source, target and properties) stay as
    /// stored. A self-loop is one row, like the stored graph returns it. The two orientations
    /// are the rows of the table paired with 0 and 1 (`UNNEST`), then filtered.
    fn symmetric_edge(&mut self, e: &'a EdgeTable) -> String {
        let table = self.source_ref(&e.table, "", None);
        let ints = [0, 1].map(|i| SqlExpr::Cast(bx(self.bind(Value::Int(i))), "BIGINT".into()));
        let both = self.cte("x");
        self.ctes.push((
            both.clone(),
            Select {
                distinct: false,
                items: vec![
                    SelectItem::Star(vec![]),
                    SelectItem::Expr(
                        call("unnest", vec![call("list_value", ints.to_vec())]),
                        Some("bw_o".into()),
                    ),
                ],
                from: Some(table),
                joins: vec![],
                where_: None,
                group_by: vec![],
                having: None,
                order: vec![],
                limit: None,
                offset: None,
            },
        ));
        let column = |c: &String| SqlExpr::Column(None, c.clone());
        let forward = bin(
            BinOp::Eq,
            SqlExpr::Column(None, "bw_o".into()),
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
            items.push(SelectItem::Expr(pick(s, t), Some(format!("bw_s{i}"))));
            items.push(SelectItem::Expr(pick(t, s), Some(format!("bw_t{i}"))));
            apart.push(bin(BinOp::Ne, column(s), column(t)));
        }
        let name = self.cte("y");
        self.ctes.push((
            name.clone(),
            Select {
                distinct: false,
                items,
                from: Some(TableRef {
                    name: both,
                    alias: String::new(),
                    at_version: None,
                }),
                joins: vec![],
                where_: Some(bin(
                    BinOp::Or,
                    forward.clone(),
                    fold(BinOp::Or, false, apart),
                )),
                group_by: vec![],
                having: None,
                order: vec![],
                limit: None,
                offset: None,
            },
        ));
        name
    }

    fn hop_edge(&self, rel: &RelPat) -> Res<&'a EdgeTable> {
        if rel.length.is_some() {
            return unsup("variable-length relationship");
        }
        let ty = match rel.types.as_slice() {
            [] => return unsup("untyped relationship"),
            [t] => t,
            _ => return unsup("multiple relationship types"),
        };
        match self.m.edge(ty) {
            Some(e) => Ok(e),
            None => semantic(format!("unknown relationship type {ty}")),
        }
    }

    fn pattern(&mut self, p: &Pattern) -> Res<()> {
        if p.path.is_some() {
            return unsup("path variable");
        }
        let edges: Vec<&'a EdgeTable> = p
            .hops
            .iter()
            .map(|(r, _)| self.hop_edge(r))
            .collect::<Res<_>>()?;
        let near = |e: &'a EdgeTable, d: Direction| {
            if d == Direction::Out {
                &e.source
            } else {
                &e.target
            }
        };
        let far = |e: &'a EdgeTable, d: Direction| {
            if d == Direction::Out {
                &e.target
            } else {
                &e.source
            }
        };
        // An undirected hop keeps the orientations the known labels allow. One left: it is a
        // directed hop. Both left (a self-typed edge): both are read, see `symmetric_edge`.
        // None left: no row can match, the directed form below adds the `FALSE`.
        let mut dirs: Vec<(Direction, bool)> = vec![];
        let mut left = self.known_label(&p.start);
        for ((rel, to), e) in p.hops.iter().zip(&edges) {
            let right = self.known_label(to);
            let fits = |d: Direction| {
                left.as_deref().is_none_or(|l| l == near(e, d).label)
                    && right.as_deref().is_none_or(|r| r == far(e, d).label)
            };
            let dir = match rel.direction {
                Direction::Both => match (fits(Direction::Out), fits(Direction::In)) {
                    (true, true) if e.source.label == e.target.label => (Direction::Out, true),
                    (true, true) => return unsup("undirected relationship"),
                    (false, true) => (Direction::In, false),
                    _ => (Direction::Out, false),
                },
                d => (d, false),
            };
            left = Some(far(e, dir.0).label.clone());
            dirs.push(dir);
        }

        let hint = dirs.first().map(|(d, _)| near(edges[0], *d).label.as_str());
        let (mut cur_v, mut cur) = self.node(&p.start, hint, None)?;
        for (((rel, to), e), (dir, both)) in p.hops.iter().zip(&edges).zip(&dirs) {
            let (n, f) = (near(e, *dir), far(e, *dir));
            if cur_v.label != n.label {
                self.wh.push(SqlExpr::Bool(false));
            }
            let ralias = self.alias("r");
            let (ncols, fcols, edges) = if *both {
                let cte = self.symmetric_edge(e);
                let name = |p: &str| -> Vec<String> {
                    (0..n.columns.len()).map(|i| format!("bw_{p}{i}")).collect()
                };
                let t = TableRef {
                    name: cte,
                    alias: ralias.clone(),
                    at_version: None,
                };
                (name("s"), name("t"), t)
            } else {
                let t = self.source_ref(&e.table, &ralias, None);
                (n.columns.clone(), f.columns.clone(), t)
            };
            let on = fold(
                BinOp::And,
                true,
                ncols
                    .iter()
                    .zip(&cur)
                    .map(|(ec, kc)| bin(BinOp::Eq, col(&ralias, ec), kc.clone()))
                    .collect(),
            );
            self.joins.push(Join {
                kind: JoinKind::Inner,
                right: JoinSource::Table(edges),
                on,
            });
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
            for (k, v) in &rel.props {
                let lhs = self.prop_tx(
                    &Var::Rel {
                        e,
                        alias: ralias.clone(),
                        carried: None,
                    },
                    k,
                );
                let rhs = self.expr(v)?;
                let c = self.cmp(CmpOp::Eq, lhs, rhs);
                let c = self.sx(c.e);
                self.wh.push(c);
            }
            (cur_v, cur) = self.node(to, Some(&f.label), Some((&ralias, &fcols)))?;
        }
        Ok(())
    }

    /// Introduces (or re-uses) the node `np`; `link` ties its key to the columns of an edge alias.
    /// Returns the node's table and its key columns as SQL.
    fn node(
        &mut self,
        np: &NodePat,
        hint: Option<&str>,
        link: Option<(&str, &[String])>,
    ) -> Res<(&'a VertexTable, Vec<SqlExpr>)> {
        if np.labels.len() > 1 {
            return unsup("multiple labels");
        }
        let explicit = np.labels.first().map(String::as_str);
        let find = |vars: &[(String, Var<'a>)]| {
            np.var
                .as_ref()
                .and_then(|n| vars.iter().find(|(x, _)| x == n))
                .map(|(_, v)| v.clone())
        };
        let bound = find(&self.vars);
        // In an OPTIONAL MATCH sub-select a reused outer node is scanned again and correlated.
        let mut reused: Option<&'a VertexTable> = None;
        if bound.is_none() {
            match find(&self.outer) {
                Some(Var::Node { v, .. }) => reused = Some(v),
                Some(Var::Rel { .. }) => {
                    return semantic(format!(
                        "variable {} is a relationship",
                        np.var.as_deref().unwrap_or("")
                    ))
                }
                Some(Var::Scalar { .. }) => {
                    return semantic(format!(
                        "variable {} is not a node",
                        np.var.as_deref().unwrap_or("")
                    ))
                }
                None => {}
            }
        }
        let (v, alias, carried) = match bound {
            Some(Var::Node { v, alias, carried }) => {
                if [explicit, hint].into_iter().flatten().any(|l| l != v.label) {
                    self.wh.push(SqlExpr::Bool(false));
                }
                if let Some((ea, cols)) = link {
                    for (kc, ec) in v.key.iter().zip(cols) {
                        self.wh.push(bin(
                            BinOp::Eq,
                            vcol(&alias, carried.as_ref(), kc),
                            col(ea, ec),
                        ));
                    }
                }
                (v, alias, carried)
            }
            Some(Var::Rel { .. }) => {
                return semantic(format!(
                    "variable {} is a relationship",
                    np.var.as_deref().unwrap_or("")
                ))
            }
            Some(Var::Scalar { .. }) => {
                return semantic(format!(
                    "variable {} is not a node",
                    np.var.as_deref().unwrap_or("")
                ))
            }
            None => {
                let base = reused.map(|v| v.label.as_str());
                for l in [explicit, hint].into_iter().flatten() {
                    if base.is_some_and(|b| b != l) {
                        self.wh.push(SqlExpr::Bool(false));
                    }
                }
                if let (Some(l), Some(h)) = (explicit, hint) {
                    if l != h {
                        self.wh.push(SqlExpr::Bool(false));
                    }
                }
                let Some(label) = base.or(hint).or(explicit) else {
                    return unsup("unlabeled node");
                };
                let Some(v) = self.m.vertex(label) else {
                    return semantic(format!("unknown label {label}"));
                };
                let alias = self.alias("n");
                let t = self.vertex_ref(v, &alias);
                if self.from.is_none() {
                    self.from = Some(t);
                } else {
                    let on = match link {
                        Some((ea, cols)) => fold(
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
                    if reused.is_some() {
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
                (v, alias, None)
            }
        };
        let var = Var::Node {
            v,
            alias: alias.clone(),
            carried: carried.clone(),
        };
        for (k, e) in &np.props {
            let lhs = self.prop_tx(&var, k);
            let rhs = self.expr(e)?;
            let c = self.cmp(CmpOp::Eq, lhs, rhs);
            let c = self.sx(c.e);
            self.wh.push(c);
        }
        let keys = v
            .key
            .iter()
            .map(|k| vcol(&alias, carried.as_ref(), k))
            .collect();
        Ok((v, keys))
    }

    // ---- expressions ----------------------------------------------------------------------

    fn prop_tx(&self, var: &Var<'a>, name: &str) -> Tx {
        let (alias, carried, table, key, props) = match var {
            Var::Node { v, alias, carried } => {
                (alias, carried.as_ref(), &v.table, &v.key, &v.properties)
            }
            Var::Rel { e, alias, carried } => {
                (alias, carried.as_ref(), &e.table, &e.key, &e.properties)
            }
            Var::Scalar { .. } => return Tx::null(),
        };
        if name == "entity_id" {
            let keys = key.iter().map(|k| vcol(alias, carried, k)).collect();
            return Tx::sql(entity_id_sql(keys), Ty::Known(ScalarKind::String), true);
        }
        match props_of(props, key).into_iter().find(|(n, _)| n == name) {
            Some((_, c)) => Tx::sql(vcol(alias, carried, &c), self.column_ty(table, &c), true),
            None => Tx::null(),
        }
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

    fn cmp(&mut self, op: CmpOp, a: Tx, b: Tx) -> Tx {
        if a.ty == Ty::Null || b.ty == Ty::Null {
            return Tx::null();
        }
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
        let (l, r) = (self.sx(a.e), self.sx(b.e));
        Tx::boolean(bin(o, l, r))
    }

    fn arg(&mut self, args: &[Expr], i: usize) -> Res<Tx> {
        match args.get(i) {
            Some(a) => self.expr(a),
            None => semantic("wrong number of arguments".into()),
        }
    }

    fn function(&mut self, name: &str, args: &[Expr]) -> Res<Tx> {
        if AGGREGATES.contains(&name) {
            return unsup("aggregate function");
        }
        use ScalarKind::{Float, Integer, String as Str, StringList};
        let k = |s| Ty::Known(s);
        match name {
            "tolower" | "toupper" | "trim" => {
                let a = self.arg(args, 0)?;
                let f = match name {
                    "tolower" => "lower",
                    "toupper" => "upper",
                    _ => "trim",
                };
                let n = a.nullable;
                let e = self.sx(a.e);
                Ok(Tx::sql(call(f, vec![e]), k(Str), n))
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
                let e = self.sx(a.e);
                Ok(Tx::sql(call("length", vec![e]), k(Integer), n))
            }
            "abs" => {
                let a = self.arg(args, 0)?;
                let (ty, n) = (a.ty, a.nullable);
                let e = self.sx(a.e);
                Ok(Tx::sql(call("abs", vec![e]), ty, n))
            }
            "coalesce" => {
                let mut ty = Ty::Unknown;
                let mut parts = vec![];
                for a in args {
                    let t = self.expr(a)?;
                    if ty == Ty::Unknown && matches!(t.ty, Ty::Known(_)) {
                        ty = t.ty;
                    }
                    parts.push(self.sx(t.e));
                }
                Ok(Tx::sql(call("coalesce", parts), ty, true))
            }
            "tostring" => {
                let a = self.arg(args, 0)?;
                let n = a.nullable;
                let e = self.sx(a.e);
                Ok(Tx::sql(SqlExpr::Cast(bx(e), "VARCHAR".into()), k(Str), n))
            }
            "tointeger" => {
                let a = self.arg(args, 0)?;
                let ty = a.ty;
                let e = self.sx(a.e);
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
                match (name, var.clone()) {
                    // Constant for a present variable, NULL for an unmatched OPTIONAL one.
                    ("labels", Var::Node { v, .. }) => {
                        let b = self.bind(Value::Str(v.label.clone()));
                        let list =
                            SqlExpr::Cast(bx(call("list_value", vec![b])), "VARCHAR[]".into());
                        let first = first_key(&var).expect("a node has a key");
                        Ok(Tx::sql(null_if_absent(first, list), k(StringList), true))
                    }
                    ("type", Var::Rel { e, .. }) => {
                        let b = self.bind(Value::Str(e.rel_type.clone()));
                        let first = first_key(&var).expect("a relationship has a key");
                        Ok(Tx::sql(null_if_absent(first, b), k(Str), true))
                    }
                    ("elementid", Var::Node { v, alias, carried }) => {
                        let keys = v
                            .key
                            .iter()
                            .map(|k| vcol(&alias, carried.as_ref(), k))
                            .collect();
                        Ok(self.element_id(&v.label, entity_id_sql(keys)))
                    }
                    ("elementid", Var::Rel { e, alias, carried }) => {
                        let keys = e
                            .key
                            .iter()
                            .map(|k| vcol(&alias, carried.as_ref(), k))
                            .collect();
                        Ok(self.element_id(&e.rel_type, entity_id_sql(keys)))
                    }
                    _ => semantic(format!("{name}() applied to the wrong kind of variable")),
                }
            }
            "id" => unsup("id()"),
            "exists" => unsup("EXISTS"),
            _ => unsup(unknown_function(name)),
        }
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
        if !matches!(name, "count" | "sum" | "avg" | "min" | "max" | "collect") {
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
            if let Some(id) = ident(&self.var(v)?) {
                return Ok(Tx::sql(agg("count", id), int, false));
            }
        }
        let a = self.arg(args, 0)?;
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
                    s = SqlExpr::Cast(bx(s), "BIGINT".into());
                }
                let zero = self.bind(zero);
                Tx::sql(call("coalesce", vec![s, zero]), out, false)
            }
            "avg" => Tx::sql(agg("avg", x), Ty::Known(ScalarKind::Float), true),
            "min" | "max" => Tx::sql(agg(name, x), ty, true),
            _ => {
                // collect skips nulls and is the empty list over no rows.
                let list = SqlExpr::Func {
                    name: "list".into(),
                    distinct,
                    args: vec![x.clone()],
                    filter: Some(bx(SqlExpr::IsNull(bx(x), true))),
                };
                let empty = call("list_value", vec![]);
                Tx::sql(call("coalesce", vec![list, empty]), Ty::Unknown, false)
            }
        })
    }

    fn arith(&mut self, op: ArithOp, a: Tx, b: Tx) -> Res<Tx> {
        if a.ty == Ty::Null || b.ty == Ty::Null {
            return Ok(Tx::null());
        }
        use ScalarKind::{Float, Integer, String as Str};
        let (ta, tb) = (a.ty, b.ty);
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
            ArithOp::Mod => bin(BinOp::Mod, l, r),
            // Integer division truncates in Cypher; DuckDB's `/` is a float division.
            ArithOp::Div if is_int => SqlExpr::Cast(
                bx(call("trunc", vec![bin(BinOp::Div, l, r)])),
                "BIGINT".into(),
            ),
            ArithOp::Div => bin(BinOp::Div, l, r),
            ArithOp::Pow => return Ok(Tx::sql(call("pow", vec![l, r]), Ty::Known(Float), n)),
        };
        Ok(Tx::sql(e, num_ty, n))
    }

    fn list_items(&mut self, e: &Expr) -> Res<Vec<Tx>> {
        match e {
            Expr::List(items) => items.iter().map(|i| self.expr(i)).collect(),
            Expr::Literal(Value::List(vs)) => vs.iter().map(Tx::val).collect(),
            Expr::Param(p) => match self.params.get(p) {
                Some(Value::List(vs)) => vs.iter().map(Tx::val).collect(),
                Some(_) => semantic(format!("parameter ${p} must be a list")),
                None => semantic(format!("missing parameter ${p}")),
            },
            _ => unsup("IN over a non-literal list"),
        }
    }

    fn expr(&mut self, e: &Expr) -> Res<Tx> {
        match e {
            Expr::Literal(v) => Tx::val(v),
            Expr::Param(p) => match self.params.get(p) {
                Some(v) => Tx::val(v),
                None => semantic(format!("missing parameter ${p}")),
            },
            Expr::Var(v) if self.consts.iter().any(|(n, _)| n == v) => {
                let value = self
                    .consts
                    .iter()
                    .rev()
                    .find(|(n, _)| n == v)
                    .unwrap()
                    .1
                    .clone();
                Tx::val(&value)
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
                Expr::Var(v) => Ok(self.prop_tx(&self.var(v)?, name)),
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
            Expr::List(_) | Expr::Map(_) => unsup("list or map value"),
            Expr::Cmp(a, op, b) => {
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                Ok(self.cmp(*op, a, b))
            }
            Expr::Arith(a, op, b) => {
                let (a, b) = (self.expr(a)?, self.expr(b)?);
                self.arith(*op, a, b)
            }
            Expr::Neg(a) => {
                let a = self.expr(a)?;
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
                let a = self.expr(a)?;
                let e = self.sx(a.e);
                Ok(Tx::sql(
                    SqlExpr::IsNull(bx(e), *negated),
                    Ty::Known(ScalarKind::Boolean),
                    false,
                ))
            }
            Expr::In(a, list) => {
                if let Some((label, first)) = self.label_list(list)? {
                    // `x IN labels(n)` is `x IN [<its one label>]`, NULL for an absent variable.
                    let one = Expr::List(vec![Expr::Literal(Value::Str(label))]);
                    let t = self.expr(&Expr::In(a.clone(), Box::new(one)))?;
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
                let x = self.sx(a.e);
                let l = kept.into_iter().map(|i| self.sx(i.e)).collect();
                Ok(Tx::boolean(SqlExpr::In(bx(x), l)))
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
                let Var::Node { v, .. } = &var else {
                    return semantic("label test on a relationship".into());
                };
                if labels.len() > 1 {
                    return unsup("multiple labels");
                }
                let holds = labels.first().is_some_and(|l| *l == v.label);
                let first = first_key(&var).expect("a node has a key");
                Ok(Tx::boolean(null_if_absent(first, SqlExpr::Bool(holds))))
            }
            Expr::Index(base, index) => {
                let (Some((label, first)), Some(k)) = (self.label_list(base)?, int_literal(index))
                else {
                    return unsup("index or slice");
                };
                // A one-element list: `[0]` and `[-1]` are the label, anything else is NULL.
                if k != 0 && k != -1 {
                    return Ok(Tx::null());
                }
                let b = self.bind(Value::Str(label));
                Ok(Tx::sql(
                    null_if_absent(first, b),
                    Ty::Known(ScalarKind::String),
                    true,
                ))
            }
            Expr::Slice(..) => unsup("index or slice"),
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
                            self.cmp(CmpOp::Eq, o, w)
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
            Expr::ListComp { .. } => unsup("list comprehension"),
            Expr::Quantifier {
                kind,
                var,
                list,
                predicate,
            } => {
                let Some((label, first)) = self.label_list(list)? else {
                    return unsup("quantifier");
                };
                // Over the one-element `labels(n)`, `any`, `all` and `single` are the predicate
                // itself and `none` its negation; an absent variable makes the list NULL.
                self.consts.push((var.clone(), Value::Str(label)));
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
            Expr::MapProjection { .. } => unsup("map projection"),
            Expr::Exists(_) => unsup("EXISTS"),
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
        }
        let grouping = fields.iter().any(|(_, e, _)| e.has_aggregate());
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
                Some(Var::Node { v, alias, carried }) => {
                    let entries = node_entries(v, &alias, carried.as_ref(), self.acl_on());
                    let cols = push_entries(entries, with, grouping, &mut items, &mut group_by);
                    out.push(PField::Node(name.clone(), v, cols));
                }
                Some(Var::Rel { e, alias, carried }) => {
                    let entries = rel_entries(e, &alias, carried.as_ref());
                    let cols = push_entries(entries, with, grouping, &mut items, &mut group_by);
                    out.push(PField::Rel(name.clone(), e, cols));
                }
                _ => {
                    let t = self.expr(expr)?;
                    let (ty, nullable) = (t.ty, t.nullable);
                    let constant = matches!(&t.e, E::Val(_) | E::Sql(SqlExpr::Null));
                    let e = self.sx(t.e);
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
        for s in &p.order {
            let hit = fields
                .iter()
                .zip(&scalar_alias)
                .find_map(|((_, e, alias), sa)| {
                    let by_alias = matches!(&s.expr, Expr::Var(v) if alias.as_deref() == Some(v));
                    sa.clone().filter(|_| by_alias || *e == s.expr)
                });
            let e = match hit {
                Some(a) => SqlExpr::Column(None, a),
                None if p.distinct => {
                    return semantic(
                        "ORDER BY after RETURN DISTINCT must use returned values".into(),
                    )
                }
                None => {
                    let t = self.expr(&s.expr)?;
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
