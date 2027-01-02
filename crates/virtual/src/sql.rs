//! A small SQL AST and its DuckDB renderer. Values never appear inline: they are `$n` binds.

use brainwire_core::value::Value;

pub(crate) struct SqlQuery {
    /// Named CTEs; several selects are one `UNION ALL`.
    pub with: Vec<(String, Vec<Select>)>,
    /// CTEs computed once (`AS MATERIALIZED`) however many times they are read.
    pub materialized: Vec<String>,
    pub body: Select,
    /// `(all, select)` pairs appended with `UNION [ALL]`.
    pub unions: Vec<(bool, Select)>,
}

#[derive(Clone)]
pub(crate) enum SelectItem {
    /// `*`, or `* REPLACE (expr AS column, …)` when the list is not empty.
    Star(Vec<(SqlExpr, String)>),
    Expr(SqlExpr, Option<String>),
}

#[derive(Clone)]
pub(crate) struct TableRef {
    /// `schema.table` is quoted per part; a CTE name is a plain one-part name.
    pub name: String,
    /// Empty means no alias.
    pub alias: String,
    pub at_version: Option<u64>,
}

#[derive(Clone)]
pub(crate) enum JoinKind {
    Inner,
    Left,
}

#[derive(Clone)]
pub(crate) enum JoinSource {
    Table(TableRef),
    Sub(Box<Select>, String),
}

#[derive(Clone)]
pub(crate) struct Join {
    pub kind: JoinKind,
    pub right: JoinSource,
    pub on: SqlExpr,
}

#[derive(Clone)]
pub(crate) struct Select {
    pub distinct: bool,
    pub items: Vec<SelectItem>,
    /// `None` renders a table-less `SELECT` (a one-row source).
    pub from: Option<TableRef>,
    pub joins: Vec<Join>,
    pub where_: Option<SqlExpr>,
    pub group_by: Vec<SqlExpr>,
    pub having: Option<SqlExpr>,
    /// `(expression, descending)`.
    pub order: Vec<(SqlExpr, bool)>,
    /// Bind references (1-based) for `LIMIT` / `OFFSET`.
    pub limit: Option<SqlExpr>,
    pub offset: Option<SqlExpr>,
}

#[derive(Clone, Copy)]
pub(crate) enum BinOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Xor,
    Add,
    Sub,
    Mul,
    Div,
    /// DuckDB's `//`: integer division, truncating, exact for every `BIGINT`.
    IntDiv,
    Mod,
    Concat,
}

#[derive(Clone)]
pub(crate) enum SqlExpr {
    /// `table.name`, or a bare output name when `table` is `None`.
    Column(Option<String>, String),
    /// 1-based bind number: `Bind(1)` renders `$1`.
    Bind(usize),
    Null,
    Bool(bool),
    /// A string literal: mapping constants and the STRUCT field names the translator makes
    /// (query values are binds).
    Text(String),
    /// `count(*)` argument.
    Star,
    Bin(BinOp, Box<SqlExpr>, Box<SqlExpr>),
    Not(Box<SqlExpr>),
    Neg(Box<SqlExpr>),
    IsNull(Box<SqlExpr>, bool),
    In(Box<SqlExpr>, Vec<SqlExpr>),
    /// `x IN (SELECT key FROM <table>)`: a hybrid graph's key table (a semi-join).
    InKeys(Box<SqlExpr>, String),
    Func {
        name: String,
        distinct: bool,
        args: Vec<SqlExpr>,
        filter: Option<Box<SqlExpr>>,
    },
    Case {
        operand: Option<Box<SqlExpr>>,
        whens: Vec<(SqlExpr, SqlExpr)>,
        else_: Option<Box<SqlExpr>>,
    },
    Cast(Box<SqlExpr>, String),
    /// `TRY_CAST`: NULL instead of an error when the value does not convert.
    TryCast(Box<SqlExpr>, String),
}

pub(crate) fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn quote_path(s: &str) -> String {
    s.split('.').map(quote_ident).collect::<Vec<_>>().join(".")
}

const CAST_TYPES: [&str; 6] = [
    "VARCHAR",
    "BIGINT",
    "INTEGER",
    "DOUBLE",
    "BOOLEAN",
    "VARCHAR[]",
];

/// Function names come from translator code only; refuse anything that is not a plain identifier.
fn assert_func_name(n: &str) {
    let mut c = n.chars();
    let ok = c
        .next()
        .is_some_and(|f| f.is_ascii_alphabetic() || f == '_')
        && c.all(|f| f.is_ascii_alphanumeric() || f == '_');
    assert!(ok, "function name {n:?} is not a plain identifier");
}

struct Renderer {
    max_bind: usize,
}

/// Renders an expression without binds, over the columns of one table.
pub(crate) fn render_expr(e: &SqlExpr) -> String {
    Renderer { max_bind: 0 }.expr(e)
}

/// Renders `query`; `binds` only fixes how many `$n` placeholders may appear.
pub(crate) fn render(query: &SqlQuery, binds: &[Value]) -> String {
    let mut r = Renderer { max_bind: 0 };
    let mut out = String::new();
    if !query.with.is_empty() {
        let ctes: Vec<String> = query
            .with
            .iter()
            .map(|(n, s)| {
                let s: Vec<String> = s.iter().map(|s| r.select(s)).collect();
                let m = if query.materialized.contains(n) {
                    "MATERIALIZED "
                } else {
                    ""
                };
                format!("{} AS {m}({})", quote_ident(n), s.join(" UNION ALL "))
            })
            .collect();
        out.push_str(&format!("WITH {} ", ctes.join(", ")));
    }
    if query.unions.is_empty() {
        out.push_str(&r.select(&query.body));
    } else {
        out.push_str(&format!("({})", r.select(&query.body)));
        for (all, s) in &query.unions {
            let kw = if *all { "UNION ALL" } else { "UNION" };
            out.push_str(&format!(" {kw} ({})", r.select(s)));
        }
    }
    debug_assert!(
        r.max_bind <= binds.len(),
        "bind ${} has no value",
        r.max_bind
    );
    out
}

impl Renderer {
    fn table(&mut self, t: &TableRef) -> String {
        let mut s = quote_path(&t.name);
        if !t.alias.is_empty() {
            s.push_str(&format!(" AS {}", quote_ident(&t.alias)));
        }
        if let Some(v) = t.at_version {
            s.push_str(&format!(" AT (VERSION => {v})"));
        }
        s
    }

    fn select(&mut self, s: &Select) -> String {
        let items: Vec<String> = s
            .items
            .iter()
            .map(|i| match i {
                SelectItem::Star(r) if r.is_empty() => "*".to_string(),
                SelectItem::Star(r) => {
                    let r: Vec<String> = r
                        .iter()
                        .map(|(e, c)| format!("{} AS {}", self.expr(e), quote_ident(c)))
                        .collect();
                    format!("* REPLACE ({})", r.join(", "))
                }
                SelectItem::Expr(e, None) => self.expr(e),
                SelectItem::Expr(e, Some(a)) => format!("{} AS {}", self.expr(e), quote_ident(a)),
            })
            .collect();
        let mut out = format!(
            "SELECT {}{}",
            if s.distinct { "DISTINCT " } else { "" },
            items.join(", ")
        );
        if let Some(f) = &s.from {
            out.push_str(&format!(" FROM {}", self.table(f)));
        }
        for j in &s.joins {
            let kw = match j.kind {
                JoinKind::Inner => "JOIN",
                JoinKind::Left => "LEFT JOIN",
            };
            let right = match &j.right {
                JoinSource::Table(t) => self.table(t),
                JoinSource::Sub(sel, alias) => {
                    format!("({}) AS {}", self.select(sel), quote_ident(alias))
                }
            };
            out.push_str(&format!(" {kw} {right} ON {}", self.expr(&j.on)));
        }
        if let Some(w) = &s.where_ {
            out.push_str(&format!(" WHERE {}", self.expr(w)));
        }
        if !s.group_by.is_empty() {
            let g: Vec<String> = s.group_by.iter().map(|e| self.expr(e)).collect();
            out.push_str(&format!(" GROUP BY {}", g.join(", ")));
        }
        if let Some(h) = &s.having {
            out.push_str(&format!(" HAVING {}", self.expr(h)));
        }
        if !s.order.is_empty() {
            let o: Vec<String> = s
                .order
                .iter()
                .map(|(e, desc)| {
                    let dir = if *desc {
                        "DESC NULLS FIRST"
                    } else {
                        "ASC NULLS LAST"
                    };
                    format!("{} {dir}", self.expr(e))
                })
                .collect();
            out.push_str(&format!(" ORDER BY {}", o.join(", ")));
        }
        if let Some(l) = &s.limit {
            out.push_str(&format!(" LIMIT {}", self.expr(l)));
        }
        if let Some(o) = &s.offset {
            out.push_str(&format!(" OFFSET {}", self.expr(o)));
        }
        out
    }

    fn list(&mut self, es: &[SqlExpr]) -> String {
        es.iter()
            .map(|e| self.expr(e))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn expr(&mut self, e: &SqlExpr) -> String {
        match e {
            SqlExpr::Column(None, c) => quote_ident(c),
            SqlExpr::Column(Some(t), c) => format!("{}.{}", quote_ident(t), quote_ident(c)),
            SqlExpr::Bind(n) => {
                self.max_bind = self.max_bind.max(*n);
                format!("${n}")
            }
            SqlExpr::Null => "NULL".into(),
            SqlExpr::Bool(true) => "TRUE".into(),
            SqlExpr::Bool(false) => "FALSE".into(),
            SqlExpr::Star => "*".into(),
            SqlExpr::Text(t) => format!("'{}'", t.replace('\'', "''")),
            SqlExpr::Bin(BinOp::Xor, l, r) => {
                // XOR is not a DuckDB operator; `<>` on booleans is null-propagating XOR.
                format!("(({}) <> ({}))", self.expr(l), self.expr(r))
            }
            SqlExpr::Bin(op, l, r) => {
                let sym = match op {
                    BinOp::Eq => "=",
                    BinOp::Ne => "<>",
                    BinOp::Lt => "<",
                    BinOp::Le => "<=",
                    BinOp::Gt => ">",
                    BinOp::Ge => ">=",
                    BinOp::And => "AND",
                    BinOp::Or => "OR",
                    BinOp::Add => "+",
                    BinOp::Sub => "-",
                    BinOp::Mul => "*",
                    BinOp::Div => "/",
                    BinOp::IntDiv => "//",
                    BinOp::Mod => "%",
                    BinOp::Concat => "||",
                    BinOp::Xor => unreachable!(),
                };
                format!("({} {sym} {})", self.expr(l), self.expr(r))
            }
            SqlExpr::Not(x) => format!("(NOT {})", self.expr(x)),
            SqlExpr::Neg(x) => format!("(-{})", self.expr(x)),
            SqlExpr::IsNull(x, neg) => {
                format!(
                    "({} IS {}NULL)",
                    self.expr(x),
                    if *neg { "NOT " } else { "" }
                )
            }
            SqlExpr::In(x, list) => format!("({} IN ({}))", self.expr(x), self.list(list)),
            SqlExpr::InKeys(x, table) => format!(
                "({} IN (SELECT \"key\" FROM {}))",
                self.expr(x),
                quote_path(table)
            ),
            SqlExpr::Func {
                name,
                distinct,
                args,
                filter,
            } => {
                assert_func_name(name);
                // Two forms DuckDB writes with its own syntax: `struct_pack("f" := v, …)` (the
                // field names are `Text`), and `lambda "p": body` (the parameter is a column).
                match (name.as_str(), args.as_slice()) {
                    ("struct_pack", _) => {
                        let fields: Vec<String> = args
                            .chunks(2)
                            .map(|kv| match kv {
                                [SqlExpr::Text(f), v] => {
                                    format!("{} := {}", quote_ident(f), self.expr(v))
                                }
                                _ => panic!("struct_pack takes (Text, value) pairs"),
                            })
                            .collect();
                        return format!("struct_pack({})", fields.join(", "));
                    }
                    ("lambda", [params @ .., body]) if !params.is_empty() => {
                        let params: Vec<String> = params
                            .iter()
                            .map(|p| match p {
                                SqlExpr::Column(None, p) => quote_ident(p),
                                _ => panic!("a lambda parameter is a bare column"),
                            })
                            .collect();
                        return format!("(lambda {}: {})", params.join(", "), self.expr(body));
                    }
                    ("lambda", _) => panic!("lambda takes parameters and a body"),
                    // `list(x, key, desc, …)`: `list(x ORDER BY key …)`.
                    ("list", [x, keys @ ..]) if !keys.is_empty() => {
                        let keys: Vec<String> = keys
                            .chunks(2)
                            .map(|kd| match kd {
                                [k, SqlExpr::Bool(desc)] => format!(
                                    "{} {}",
                                    self.expr(k),
                                    if *desc {
                                        "DESC NULLS FIRST"
                                    } else {
                                        "ASC NULLS LAST"
                                    }
                                ),
                                _ => panic!("list sort keys are (key, Bool) pairs"),
                            })
                            .collect();
                        let mut s = format!(
                            "list({}{} ORDER BY {})",
                            if *distinct { "DISTINCT " } else { "" },
                            self.expr(x),
                            keys.join(", ")
                        );
                        if let Some(f) = filter {
                            s.push_str(&format!(" FILTER (WHERE {})", self.expr(f)));
                        }
                        return s;
                    }
                    _ => {}
                }
                let mut s = format!(
                    "{name}({}{})",
                    if *distinct { "DISTINCT " } else { "" },
                    self.list(args)
                );
                if let Some(f) = filter {
                    s.push_str(&format!(" FILTER (WHERE {})", self.expr(f)));
                }
                s
            }
            SqlExpr::Case {
                operand,
                whens,
                else_,
            } => {
                let mut s = String::from("CASE");
                if let Some(o) = operand {
                    s.push_str(&format!(" {}", self.expr(o)));
                }
                for (w, t) in whens {
                    s.push_str(&format!(" WHEN {} THEN {}", self.expr(w), self.expr(t)));
                }
                if let Some(x) = else_ {
                    s.push_str(&format!(" ELSE {}", self.expr(x)));
                }
                s.push_str(" END");
                s
            }
            SqlExpr::Cast(x, ty) | SqlExpr::TryCast(x, ty) => {
                assert!(
                    CAST_TYPES.contains(&ty.as_str()),
                    "cast type {ty:?} not allowed"
                );
                let kw = if matches!(e, SqlExpr::TryCast(..)) {
                    "TRY_CAST"
                } else {
                    "CAST"
                };
                format!("{kw}({} AS {ty})", self.expr(x))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(t: &str, c: &str) -> SqlExpr {
        SqlExpr::Column(Some(t.into()), c.into())
    }
    fn tref(name: &str, alias: &str) -> TableRef {
        TableRef {
            name: name.into(),
            alias: alias.into(),
            at_version: None,
        }
    }
    fn sel(from: TableRef) -> Select {
        let from = Some(from);
        Select {
            distinct: false,
            items: vec![SelectItem::Star(vec![])],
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
    fn q(body: Select) -> SqlQuery {
        SqlQuery {
            with: vec![],
            materialized: vec![],
            body,
            unions: vec![],
        }
    }

    #[test]
    fn quotes_identifiers() {
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        let s = render(&q(sel(tref("main.t\"x", "n"))), &[]);
        assert_eq!(s, "SELECT * FROM \"main\".\"t\"\"x\" AS \"n\"");
    }

    #[test]
    fn renders_at_version() {
        let mut t = tref("lake.person", "p");
        t.at_version = Some(7);
        assert_eq!(
            render(&q(sel(t)), &[]),
            "SELECT * FROM \"lake\".\"person\" AS \"p\" AT (VERSION => 7)"
        );
    }

    #[test]
    fn orders_nulls_like_cypher() {
        let mut s = sel(tref("t", ""));
        s.order = vec![(col("t", "a"), false), (col("t", "b"), true)];
        assert_eq!(
            render(&q(s), &[]),
            "SELECT * FROM \"t\" ORDER BY \"t\".\"a\" ASC NULLS LAST, \"t\".\"b\" DESC NULLS FIRST"
        );
    }

    #[test]
    fn renders_left_join_and_union_all() {
        let mut a = sel(tref("a", "x"));
        a.joins = vec![Join {
            kind: JoinKind::Left,
            right: JoinSource::Table(tref("b", "y")),
            on: SqlExpr::Bin(
                BinOp::Eq,
                Box::new(col("x", "id")),
                Box::new(col("y", "id")),
            ),
        }];
        let b = sel(tref("c", ""));
        let query = SqlQuery {
            with: vec![("k".into(), vec![sel(tref("z", ""))])],
            materialized: vec!["k".into()],
            body: a,
            unions: vec![(true, b)],
        };
        assert_eq!(
            render(&query, &[]),
            "WITH \"k\" AS MATERIALIZED (SELECT * FROM \"z\") (SELECT * FROM \"a\" AS \"x\" LEFT JOIN \"b\" AS \"y\" ON (\"x\".\"id\" = \"y\".\"id\")) UNION ALL (SELECT * FROM \"c\")"
        );
    }

    #[test]
    fn a_cte_of_several_selects_is_their_union_all() {
        let query = SqlQuery {
            with: vec![("u".into(), vec![sel(tref("a", "")), sel(tref("b", ""))])],
            materialized: vec![],
            body: sel(tref("u", "")),
            unions: vec![],
        };
        assert_eq!(
            render(&query, &[]),
            "WITH \"u\" AS (SELECT * FROM \"a\" UNION ALL SELECT * FROM \"b\") SELECT * FROM \"u\""
        );
    }

    #[test]
    fn binds_are_positional() {
        let mut s = sel(tref("t", ""));
        s.where_ = Some(SqlExpr::In(
            Box::new(SqlExpr::Column(None, "a".into())),
            vec![SqlExpr::Bind(1), SqlExpr::Bind(2)],
        ));
        s.limit = Some(SqlExpr::Bind(3));
        let binds = [Value::Int(1), Value::Str("x".into()), Value::Int(5)];
        assert_eq!(
            render(&q(s), &binds),
            "SELECT * FROM \"t\" WHERE (\"a\" IN ($1, $2)) LIMIT $3"
        );
    }

    #[test]
    fn renders_expressions() {
        let e = SqlExpr::Func {
            name: "count".into(),
            distinct: true,
            args: vec![col("t", "a")],
            filter: Some(Box::new(SqlExpr::IsNull(Box::new(col("t", "b")), true))),
        };
        assert_eq!(
            render(&q(Select { items: vec![SelectItem::Expr(e, Some("n".into()))], ..sel(tref("t", "")) }), &[]),
            "SELECT count(DISTINCT \"t\".\"a\") FILTER (WHERE (\"t\".\"b\" IS NOT NULL)) AS \"n\" FROM \"t\""
        );
    }

    #[test]
    #[should_panic(expected = "not a plain identifier")]
    fn refuses_bad_function_name() {
        let e = SqlExpr::Func {
            name: "x); DROP".into(),
            distinct: false,
            args: vec![],
            filter: None,
        };
        render(
            &q(Select {
                items: vec![SelectItem::Expr(e, None)],
                ..sel(tref("t", ""))
            }),
            &[],
        );
    }

    #[test]
    fn renders_try_cast() {
        let e = SqlExpr::TryCast(Box::new(col("t", "a")), "BIGINT".into());
        assert_eq!(
            render(
                &q(Select {
                    items: vec![SelectItem::Expr(e, None)],
                    ..sel(tref("t", ""))
                }),
                &[]
            ),
            "SELECT TRY_CAST(\"t\".\"a\" AS BIGINT) FROM \"t\""
        );
    }

    #[test]
    #[should_panic(expected = "not allowed")]
    fn refuses_bad_cast_type() {
        let e = SqlExpr::Cast(Box::new(SqlExpr::Null), "INT); --".into());
        render(
            &q(Select {
                items: vec![SelectItem::Expr(e, None)],
                ..sel(tref("t", ""))
            }),
            &[],
        );
    }
}
