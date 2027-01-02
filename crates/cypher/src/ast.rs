//! AST for the supported Cypher (spec 3.1). Produced by `parser::parse`,
//! consumed by the planner and executor. Every type derives `Clone` and
//! `PartialEq` so the executor and tests can compare and copy values freely.

use brainwire_core::value::Value;

#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub clauses: Vec<Clause>,
    /// `UNION` / `UNION ALL` branches after the first, in source order; `true` keeps duplicates.
    pub unions: Vec<(bool, Vec<Clause>)>,
}

impl Query {
    /// The clauses of every `UNION` branch, not those of nested subqueries.
    pub fn all_clauses(&self) -> impl Iterator<Item = &Clause> + Clone {
        self.clauses
            .iter()
            .chain(self.unions.iter().flat_map(|(_, clauses)| clauses))
    }

    /// Every clause, those inside `CALL { }` too: what a check of the whole query must see.
    pub fn deep_clauses(&self) -> Vec<&Clause> {
        deep(self.all_clauses())
    }
}

/// `clauses` and those of the `CALL { }` among them.
pub fn deep<'a>(clauses: impl Iterator<Item = &'a Clause>) -> Vec<&'a Clause> {
    let mut out = vec![];
    for clause in clauses {
        out.push(clause);
        if let Clause::Subquery { query, .. } = clause {
            out.extend(query.deep_clauses());
        }
    }
    out
}

impl Clause {
    /// Whether the clause itself changes nodes or relationships.
    pub fn writes(&self) -> bool {
        matches!(
            self,
            Clause::Create(_)
                | Clause::Merge { .. }
                | Clause::Set(_)
                | Clause::Remove(_)
                | Clause::Delete { .. }
        )
    }
}

/// The outer variables a `CALL` subquery sees.
#[derive(Debug, Clone, PartialEq)]
pub enum Imports {
    /// `CALL { WITH x, y ... }`: what each branch's leading `WITH` names.
    With,
    /// `CALL (x, y) { ... }`.
    Names(Vec<String>),
    /// `CALL (*) { ... }`.
    All,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Clause {
    Call {
        name: String,
        args: Vec<Expr>,
        yields: Vec<YieldItem>,
        where_: Option<Expr>,
    },
    Match {
        optional: bool,
        patterns: Vec<Pattern>,
        where_: Option<Expr>,
    },
    Merge {
        pattern: Pattern,
        on_create: Vec<SetItem>,
        on_match: Vec<SetItem>,
    },
    Create(Vec<Pattern>),
    Set(Vec<SetItem>),
    Remove(Vec<SetItem>),
    /// `DELETE` (relationships, or nodes without relationships) or `DETACH DELETE`.
    Delete {
        detach: bool,
        targets: Vec<Expr>,
    },
    Unwind {
        expr: Expr,
        var: String,
    },
    With(Projection),
    Return(Projection),
    /// `CALL { ... }`: the nested query once per row, each of its rows joined to that row.
    Subquery {
        imports: Imports,
        query: Query,
        batches: Option<Batches>,
    },
}

/// `IN TRANSACTIONS`: the subquery's rows in groups, each committed on its own.
#[derive(Debug, Clone, PartialEq)]
pub struct Batches {
    /// `OF n ROWS`; 1000 without it.
    pub rows: Option<Expr>,
    pub on_error: OnError,
    /// `REPORT STATUS AS s`.
    pub status: Option<String>,
}

/// What a batch that fails does to the ones after it. Those before it stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnError {
    Fail,
    Continue,
    Break,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    pub distinct: bool,
    /// `*`: keep every variable in scope, followed by `items`.
    pub star: bool,
    pub items: Vec<ReturnItem>,
    pub order: Vec<SortItem>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    /// `WITH ... WHERE`; always `None` for `RETURN`.
    pub where_: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SortItem {
    pub expr: Expr,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct YieldItem {
    pub field: String,
    pub alias: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shortest {
    /// `shortestPath`: one path of the least number of relationships.
    One,
    /// `allShortestPaths`: every path of that length.
    All,
}

/// `[p =] (start)-[rel]->(node)...`; a chain of zero or more hops.
#[derive(Debug, Clone, PartialEq)]
pub struct Pattern {
    pub path: Option<String>,
    /// `[p =] shortestPath((start)-[rel]->(node))`: always one hop.
    pub shortest: Option<Shortest>,
    pub start: NodePat,
    pub hops: Vec<(RelPat, NodePat)>,
}

impl Pattern {
    /// The property expressions of its nodes and relationships.
    pub fn props(&self) -> Vec<&(String, Expr)> {
        let mut out: Vec<&(String, Expr)> = self.start.props.iter().collect();
        for (rel, node) in &self.hops {
            out.extend(rel.props.iter());
            out.extend(node.props.iter());
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodePat {
    pub var: Option<String>,
    /// Every label must hold; a node has exactly one label.
    pub labels: Vec<String>,
    pub props: Vec<(String, Expr)>,
    /// A property map was written, even an empty one: `(n {})`.
    pub map: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelPat {
    pub var: Option<String>,
    /// Alternatives (`:A|B`); empty matches any type.
    pub types: Vec<String>,
    pub direction: Direction,
    pub props: Vec<(String, Expr)>,
    /// Variable length `*min..max`; `None` is exactly one hop.
    pub length: Option<(u32, Option<u32>)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Out,
    In,
    Both,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SetItem {
    /// `x.prop = value` (`REMOVE x.prop` is the null assignment).
    Prop {
        var: String,
        prop: String,
        value: Expr,
    },
    /// `x = map`: replace every property.
    Replace { var: String, value: Expr },
    /// `x += map`: merge properties.
    Merge { var: String, value: Expr },
    /// `x:Label`: labels are fixed at creation; accepted only when already true.
    Labels { var: String, labels: Vec<String> },
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReturnItem {
    pub expr: Expr,
    pub alias: Option<String>,
    pub text: String,
}

impl ReturnItem {
    pub fn name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.text)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Literal(Value),
    Param(String),
    Var(String),
    Prop(Box<Expr>, String),
    /// Function or aggregate call; `name` is lowercased.
    Call {
        name: String,
        distinct: bool,
        args: Vec<Expr>,
    },
    CountStar,
    List(Vec<Expr>),
    Map(Vec<(String, Expr)>),
    Cmp(Box<Expr>, CmpOp, Box<Expr>),
    /// `a < b <= c`: true when every neighbouring pair compares true. Each operand is held,
    /// and evaluated, once.
    Chain(Box<Expr>, Vec<(CmpOp, Expr)>),
    Arith(Box<Expr>, ArithOp, Box<Expr>),
    Neg(Box<Expr>),
    /// `STARTS WITH`, `ENDS WITH`, `CONTAINS`.
    Text(Box<Expr>, TextOp, Box<Expr>),
    /// `expr IS NULL` (`false`) or `expr IS NOT NULL` (`true`); never null itself.
    IsNull(Box<Expr>, bool),
    /// `value IN list`: three-valued list membership.
    In(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Xor(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    /// `n:Label[:Other]`.
    HasLabels(Box<Expr>, Vec<String>),
    Index(Box<Expr>, Box<Expr>),
    Slice(Box<Expr>, Option<Box<Expr>>, Option<Box<Expr>>),
    Case {
        operand: Option<Box<Expr>>,
        whens: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    /// `[var IN list WHERE filter | map]`.
    ListComp {
        var: String,
        list: Box<Expr>,
        filter: Option<Box<Expr>>,
        map: Option<Box<Expr>>,
    },
    /// `all/any/none/single(var IN list WHERE predicate)`.
    Quantifier {
        kind: Quantifier,
        var: String,
        list: Box<Expr>,
        predicate: Box<Expr>,
    },
    /// `reduce(acc = init, var IN list | expr)`.
    Reduce {
        acc: String,
        init: Box<Expr>,
        var: String,
        list: Box<Expr>,
        expr: Box<Expr>,
    },
    /// `var {.a, b: expr, .*}`.
    MapProjection {
        var: String,
        items: Vec<MapItem>,
    },
    /// `exists(pattern)` or a bare pattern used as a predicate.
    Exists(Box<Pattern>, SubqueryId),
    /// `EXISTS { }`, `COUNT { }`, `COLLECT { }`, a pattern comprehension or `shortestPath`.
    Subquery {
        kind: SubqueryKind,
        id: SubqueryId,
        query: Box<Query>,
    },
}

/// What a subquery expression makes of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryKind {
    /// Whether there is a row; the search stops at the first.
    Exists,
    /// The number of rows.
    Count,
    /// The list of values of its one column.
    Collect,
}

/// Where a subquery or a pattern predicate stands in the query text: the key of what the
/// planner found out about it. Two subqueries with the same
/// content are equal wherever they stand, and `Debug` shows them equal.
#[derive(Clone, Copy)]
pub struct SubqueryId(pub usize);

impl std::fmt::Debug for SubqueryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SubqueryId")
    }
}

impl PartialEq for SubqueryId {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MapItem {
    Prop(String),
    AllProps,
    Entry(String, Expr),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quantifier {
    All,
    Any,
    None,
    Single,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextOp {
    StartsWith,
    EndsWith,
    Contains,
    Regex,
}

/// Aggregate function names recognized in projections.
pub const AGGREGATES: [&str; 10] = [
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "collect",
    "stdev",
    "stdevp",
    "percentilecont",
    "percentiledisc",
];

impl Expr {
    /// Whether `test` holds for this expression or one inside it.
    pub fn any(&self, test: &dyn Fn(&Expr) -> bool) -> bool {
        test(self) || self.children().into_iter().any(|e| e.any(test))
    }

    /// Whether this expression contains an aggregate (outside nested list scopes).
    pub fn has_aggregate(&self) -> bool {
        match self {
            Expr::CountStar => true,
            Expr::Call { name, args, .. } => {
                AGGREGATES.contains(&name.as_str()) || args.iter().any(Expr::has_aggregate)
            }
            other => other.children().into_iter().any(Expr::has_aggregate),
        }
    }

    /// Whether this expression contains a subquery with a plan of its own.
    pub fn has_subquery(&self) -> bool {
        matches!(self, Expr::Subquery { .. })
            || self.children().into_iter().any(Expr::has_subquery)
            || matches!(self, Expr::Exists(pattern, _)
                if pattern.props().into_iter().any(|(_, e)| e.has_subquery()))
    }

    /// Whether evaluating this expression reads the graph: a pattern predicate or a subquery,
    /// at any depth.
    pub fn reads_graph(&self) -> bool {
        matches!(self, Expr::Exists(..) | Expr::Subquery { .. })
            || self.children().into_iter().any(Expr::reads_graph)
    }

    /// Direct subexpressions (patterns inside `Exists` and nested queries are not included).
    pub fn children(&self) -> Vec<&Expr> {
        match self {
            Expr::Prop(e, _) | Expr::Neg(e) | Expr::Not(e) | Expr::IsNull(e, _) => vec![&**e],
            Expr::HasLabels(e, _) => vec![&**e],
            Expr::Cmp(a, _, b)
            | Expr::Arith(a, _, b)
            | Expr::Text(a, _, b)
            | Expr::In(a, b)
            | Expr::And(a, b)
            | Expr::Or(a, b)
            | Expr::Xor(a, b)
            | Expr::Index(a, b) => vec![&**a, &**b],
            Expr::Chain(a, rest) => std::iter::once(&**a)
                .chain(rest.iter().map(|(_, e)| e))
                .collect(),
            Expr::Slice(a, b, c) => {
                let mut out = vec![a.as_ref()];
                out.extend(b.as_deref());
                out.extend(c.as_deref());
                out
            }
            Expr::Call { args, .. } | Expr::List(args) => args.iter().collect(),
            Expr::Map(items) => items.iter().map(|(_, e)| e).collect(),
            Expr::Case {
                operand,
                whens,
                otherwise,
            } => {
                let mut out: Vec<&Expr> = operand.as_deref().into_iter().collect();
                for (when, then) in whens {
                    out.push(when);
                    out.push(then);
                }
                out.extend(otherwise.as_deref());
                out
            }
            Expr::ListComp {
                list, filter, map, ..
            } => {
                let mut out = vec![list.as_ref()];
                out.extend(filter.as_deref());
                out.extend(map.as_deref());
                out
            }
            Expr::Quantifier {
                list, predicate, ..
            } => vec![&**list, &**predicate],
            Expr::Reduce {
                init, list, expr, ..
            } => vec![&**init, &**list, &**expr],
            Expr::MapProjection { items, .. } => items
                .iter()
                .filter_map(|item| match item {
                    MapItem::Entry(_, e) => Some(e),
                    _ => None,
                })
                .collect(),
            Expr::Literal(_)
            | Expr::Param(_)
            | Expr::Var(_)
            | Expr::CountStar
            | Expr::Exists(..)
            | Expr::Subquery { .. } => vec![],
        }
    }
}
