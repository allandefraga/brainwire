//! Translates a fixed-length, directed Cypher `MATCH ... RETURN` into one DuckDB `SELECT`.
//!
//! Every value (literals, parameters, constants taken from the mapping) is a bind. Identifiers
//! come only from the validated mapping. Aggregation, `OPTIONAL MATCH`, `WITH` and `UNION` are
//! the next task's.

use std::collections::BTreeMap;

use brainwire_core::value::Value;
use brainwire_cypher::ast::{
    ArithOp, Clause, CmpOp, Direction, Expr, NodePat, Pattern, Projection, Query, RelPat, TextOp,
    AGGREGATES,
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
    /// Reserved for the ACL task: when set, vertex references will be filtered by visibility.
    pub visibility_filter: bool,
    /// `AT (VERSION => n)` on every table reference.
    pub snapshot: Option<u64>,
    /// A column missing here compares plainly (no type-compatibility folding).
    pub column_types: ColumnTypes,
}

/// Ordered SQL result columns per output field. A node is `key..., props..., [acl x6]` (the ACL
/// columns are `allow, deny, connector_ids, source_table, sources, document_id`, `NULL` where the
/// mapping declares none); a relationship is `edge key..., source key..., target key..., props...`.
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

#[derive(Clone, Copy, PartialEq)]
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

/// The SQL text of `mapping::entity_id`.
fn entity_id_sql(alias: &str, key: &[String]) -> SqlExpr {
    let cols: Vec<SqlExpr> = key.iter().map(|k| col(alias, k)).collect();
    let one = match <[SqlExpr; 1]>::try_from(cols) {
        Ok([c]) => c,
        Err(cols) => call("json_array", cols),
    };
    SqlExpr::Cast(bx(one), "VARCHAR".into())
}

#[derive(Clone)]
enum Var<'a> {
    Node { v: &'a VertexTable, alias: String },
    Rel { e: &'a EdgeTable, alias: String },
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
}

pub fn translate(
    query: &Query,
    mapping: &VirtualMapping,
    params: &BTreeMap<String, Value>,
    options: &TranslateOptions,
) -> Result<Translation, TranslateError> {
    if !query.unions.is_empty() {
        return unsup("UNION");
    }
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
    };
    let mut ret = None;
    for (i, clause) in query.clauses.iter().enumerate() {
        match clause {
            Clause::Match { optional: true, .. } => return unsup("OPTIONAL MATCH"),
            Clause::Match {
                patterns, where_, ..
            } => cx.match_clause(patterns, where_.as_ref())?,
            Clause::With(_) => return unsup("WITH"),
            Clause::Call { .. } => return unsup("CALL"),
            Clause::Unwind { .. } => return unsup("UNWIND"),
            Clause::Merge { .. }
            | Clause::Create(_)
            | Clause::Set(_)
            | Clause::Remove(_)
            | Clause::Delete { .. } => return unsup("write clause"),
            Clause::Return(p) if i + 1 == query.clauses.len() => ret = Some(p),
            Clause::Return(_) => return semantic("RETURN must be the last clause".into()),
        }
    }
    let Some(p) = ret else {
        return semantic("query must end with RETURN".into());
    };
    cx.finish(p)
}

impl<'a> Cx<'a> {
    fn alias(&mut self, prefix: &str) -> String {
        let a = format!("{prefix}{}", self.counter);
        self.counter += 1;
        a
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

    fn hop_edge(&self, rel: &RelPat) -> Res<&'a EdgeTable> {
        if rel.length.is_some() {
            return unsup("variable-length relationship");
        }
        if rel.direction == Direction::Both {
            return unsup("undirected relationship");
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

        let hint = p
            .hops
            .first()
            .map(|(r, _)| near(edges[0], r.direction).label.as_str());
        let (mut cur_v, mut cur) = self.node(&p.start, hint, None)?;
        for ((rel, to), e) in p.hops.iter().zip(&edges) {
            let (n, f) = (near(e, rel.direction), far(e, rel.direction));
            if cur_v.label != n.label {
                self.wh.push(SqlExpr::Bool(false));
            }
            let ralias = self.alias("r");
            let on = fold(
                BinOp::And,
                true,
                n.columns
                    .iter()
                    .zip(&cur_v.key)
                    .map(|(ec, kc)| bin(BinOp::Eq, col(&ralias, ec), col(&cur, kc)))
                    .collect(),
            );
            self.joins.push(Join {
                kind: JoinKind::Inner,
                right: JoinSource::Table(self.table_ref(&e.table, &ralias)),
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
                if self.vars.iter().any(|(n, _)| n == name) {
                    return semantic(format!("variable {name} is already bound"));
                }
                self.vars.push((
                    name.clone(),
                    Var::Rel {
                        e,
                        alias: ralias.clone(),
                    },
                ));
            }
            for (k, v) in &rel.props {
                let lhs = self.prop_tx(
                    &Var::Rel {
                        e,
                        alias: ralias.clone(),
                    },
                    k,
                );
                let rhs = self.expr(v)?;
                let c = self.cmp(CmpOp::Eq, lhs, rhs);
                let c = self.sx(c.e);
                self.wh.push(c);
            }
            (cur_v, cur) = self.node(to, Some(&f.label), Some((&ralias, &f.columns)))?;
        }
        Ok(())
    }

    /// Introduces (or re-uses) the node `np`; `link` ties its key to the columns of an edge alias.
    fn node(
        &mut self,
        np: &NodePat,
        hint: Option<&str>,
        link: Option<(&str, &[String])>,
    ) -> Res<(&'a VertexTable, String)> {
        if np.labels.len() > 1 {
            return unsup("multiple labels");
        }
        let explicit = np.labels.first().map(String::as_str);
        let bound = match &np.var {
            Some(n) => self
                .vars
                .iter()
                .find(|(x, _)| x == n)
                .map(|(_, v)| v.clone()),
            None => None,
        };
        let (v, alias) = match bound {
            Some(Var::Node { v, alias }) => {
                if [explicit, hint].into_iter().flatten().any(|l| l != v.label) {
                    self.wh.push(SqlExpr::Bool(false));
                }
                if let Some((ea, cols)) = link {
                    for (kc, ec) in v.key.iter().zip(cols) {
                        self.wh.push(bin(BinOp::Eq, col(&alias, kc), col(ea, ec)));
                    }
                }
                (v, alias)
            }
            Some(Var::Rel { .. }) => {
                return semantic(format!(
                    "variable {} is a relationship",
                    np.var.as_deref().unwrap_or("")
                ))
            }
            None => {
                if let (Some(l), Some(h)) = (explicit, hint) {
                    if l != h {
                        self.wh.push(SqlExpr::Bool(false));
                    }
                }
                let Some(label) = hint.or(explicit) else {
                    return unsup("unlabeled node");
                };
                let Some(v) = self.m.vertex(label) else {
                    return semantic(format!("unknown label {label}"));
                };
                let alias = self.alias("n");
                let t = self.table_ref(&v.table, &alias);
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
                    self.vars.push((
                        n.clone(),
                        Var::Node {
                            v,
                            alias: alias.clone(),
                        },
                    ));
                }
                (v, alias)
            }
        };
        for (k, e) in &np.props {
            let lhs = self.prop_tx(
                &Var::Node {
                    v,
                    alias: alias.clone(),
                },
                k,
            );
            let rhs = self.expr(e)?;
            let c = self.cmp(CmpOp::Eq, lhs, rhs);
            let c = self.sx(c.e);
            self.wh.push(c);
        }
        Ok((v, alias))
    }

    // ---- expressions ----------------------------------------------------------------------

    fn prop_tx(&self, var: &Var<'a>, name: &str) -> Tx {
        let (alias, table, key, props) = match var {
            Var::Node { v, alias } => (alias, &v.table, &v.key, &v.properties),
            Var::Rel { e, alias } => (alias, &e.table, &e.key, &e.properties),
        };
        if name == "entity_id" {
            return Tx::sql(
                entity_id_sql(alias, key),
                Ty::Known(ScalarKind::String),
                false,
            );
        }
        match props_of(props, key).into_iter().find(|(n, _)| n == name) {
            Some((_, c)) => Tx::sql(col(alias, &c), self.column_ty(table, &c), true),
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
            return unsup("aggregate");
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
                match (name, self.var(v)?) {
                    ("labels", Var::Node { v, .. }) => {
                        let b = self.bind(Value::List(vec![Value::Str(v.label.clone())]));
                        Ok(Tx::sql(
                            SqlExpr::Cast(bx(b), "VARCHAR[]".into()),
                            k(StringList),
                            false,
                        ))
                    }
                    ("type", Var::Rel { e, .. }) => {
                        let b = self.bind(Value::Str(e.rel_type.clone()));
                        Ok(Tx::sql(b, k(Str), false))
                    }
                    ("elementid", Var::Node { v, alias }) => {
                        Ok(self.element_id(&v.label, entity_id_sql(&alias, &v.key)))
                    }
                    ("elementid", Var::Rel { e, alias }) => {
                        Ok(self.element_id(&e.rel_type, entity_id_sql(&alias, &e.key)))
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
            false,
        )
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
            Expr::Var(_) => unsup("node or relationship used as a value"),
            Expr::Prop(base, name) => match &**base {
                Expr::Var(v) => Ok(self.prop_tx(&self.var(v)?, name)),
                _ => unsup("property access on a value"),
            },
            Expr::Call { name, args, .. } => self.function(name, args),
            Expr::CountStar => unsup("aggregate"),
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
                let Var::Node { v, .. } = self.var(v)? else {
                    return semantic("label test on a relationship".into());
                };
                if labels.len() > 1 {
                    return unsup("multiple labels");
                }
                let holds = labels.first().is_some_and(|l| *l == v.label);
                Ok(Tx::sql(
                    SqlExpr::Bool(holds),
                    Ty::Known(ScalarKind::Boolean),
                    false,
                ))
            }
            Expr::Index(..) | Expr::Slice(..) => unsup("index or slice"),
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
            Expr::Quantifier { .. } => unsup("quantifier"),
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

    fn finish(mut self, p: &Projection) -> Res<Translation> {
        if self.from.is_none() {
            return unsup("RETURN without MATCH");
        }
        // `RETURN *` is every named variable, then the explicit items.
        let mut fields: Vec<(String, Expr, Option<String>)> = vec![];
        if p.star {
            for (n, _) in &self.vars {
                fields.push((n.clone(), Expr::Var(n.clone()), None));
            }
        }
        for it in &p.items {
            fields.push((it.name().to_string(), it.expr.clone(), it.alias.clone()));
        }
        let mut items: Vec<SelectItem> = vec![];
        let mut columns = vec![];
        // Output alias of each scalar field, for ORDER BY.
        let mut scalar_alias: Vec<Option<String>> = vec![];
        let push = |items: &mut Vec<SelectItem>, e: SqlExpr| {
            let a = format!("c{}", items.len());
            items.push(SelectItem::Expr(e, Some(a)));
        };
        for (name, expr, _) in &fields {
            scalar_alias.push(None);
            match expr {
                Expr::Var(v) => match self.var(v)? {
                    Var::Node { v: vt, alias } => {
                        for k in &vt.key {
                            push(&mut items, col(&alias, k));
                        }
                        let props = props_of(&vt.properties, &vt.key);
                        for (_, c) in &props {
                            push(&mut items, col(&alias, c));
                        }
                        if let Some(a) = &vt.acl {
                            for c in acl_columns(a) {
                                push(&mut items, c.map_or(SqlExpr::Null, |c| col(&alias, c)));
                            }
                        }
                        columns.push(OutputColumn::Node {
                            name: name.clone(),
                            label: vt.label.clone(),
                            key_width: vt.key.len(),
                            props: props.into_iter().map(|(n, _)| n).collect(),
                            acl: vt.acl.is_some(),
                        });
                    }
                    Var::Rel { e, alias } => {
                        for k in &e.key {
                            push(&mut items, col(&alias, k));
                        }
                        for c in e.source.columns.iter().chain(&e.target.columns) {
                            push(&mut items, col(&alias, c));
                        }
                        let props = props_of(&e.properties, &e.key);
                        for (_, c) in &props {
                            push(&mut items, col(&alias, c));
                        }
                        columns.push(OutputColumn::Rel {
                            name: name.clone(),
                            rel_type: e.rel_type.clone(),
                            key_width: e.key.len(),
                            props: props.into_iter().map(|(n, _)| n).collect(),
                            source_label: e.source.label.clone(),
                            target_label: e.target.label.clone(),
                        });
                    }
                },
                other => {
                    let t = self.expr(other)?;
                    let e = self.sx(t.e);
                    *scalar_alias.last_mut().unwrap() = Some(format!("c{}", items.len()));
                    push(&mut items, e);
                    columns.push(OutputColumn::Scalar { name: name.clone() });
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
            from: self.from.take().expect("checked above"),
            joins: self.joins,
            where_: (!wh.is_empty()).then(|| fold(BinOp::And, true, wh)),
            group_by: vec![],
            having: None,
            order,
            limit,
            offset,
        };
        let sql = render(
            &SqlQuery {
                with: vec![],
                body: select,
                unions: vec![],
            },
            &self.binds,
        );
        Ok(Translation {
            sql,
            binds: self.binds,
            columns,
        })
    }
}
