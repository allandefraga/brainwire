//! Turn a parsed query into slot-addressed operators: resolve variables,
//! validate shapes before any row can disappear, choose how each pattern is
//! anchored (bound variable, entity id, index, label scan) and push WHERE
//! conjuncts down to the earliest step that binds their variables.
use super::order::Known;
use super::subquery::{clause_vars, Place, SubPlan};
use super::*;
use crate::ast::{Shortest, SubqueryKind};
use std::collections::HashMap;

fn semantic(s: impl Into<String>) -> ExecError {
    ExecError::Semantic(s.into())
}
fn unsupported(s: impl Into<String>) -> ExecError {
    ExecError::Unsupported(s.into())
}

fn has_param(e: &Expr) -> bool {
    matches!(e, Expr::Param(_)) || e.children().iter().any(|child| has_param(child))
}

/// One slot per variable name; rows are `Vec<Val>` indexed by slot.
#[derive(Default)]
pub(crate) struct Vars {
    names: HashMap<String, usize>,
    /// The first of `names`, by slot, each with its [`tag`]: comparing a few numbers is quicker
    /// than hashing a name, and every variable read asks.
    first: Vec<(u64, String)>,
    /// The planned subquery expressions, by their place in the query text.
    pub(super) subqueries: BTreeMap<usize, (SubqueryKind, SubPlan)>,
    /// The names each pattern predicate uses without a value in scope, by its place in the
    /// query text: they match anything.
    pub(super) free: BTreeSet<(usize, String)>,
    /// The `EXISTS { pattern }` subqueries that ask no more than a pattern predicate does.
    pub(super) bare: BTreeMap<usize, Pattern>,
}

/// The length and the last bytes of a name: seldom those of another in the same query.
fn tag(name: &str) -> u64 {
    let bytes = name.as_bytes();
    let last = &bytes[bytes.len().saturating_sub(7)..];
    let packed = last.iter().fold(0, |all, byte| all << 8 | u64::from(*byte));
    packed << 8 | bytes.len() as u64 & 0xff
}

impl Vars {
    pub fn slot(&self, name: &str) -> Option<usize> {
        let asked = tag(name);
        let same = |(tag, first): &(u64, String)| *tag == asked && first == name;
        let first = self.first.iter().position(same);
        if first.is_some() || self.first.len() == self.names.len() {
            return first;
        }
        self.names.get(name).copied()
    }
    pub(super) fn add(&mut self, name: &str) -> usize {
        let next = self.names.len();
        let slot = *self.names.entry(name.to_string()).or_insert(next);
        if slot == self.first.len() && slot < 32 {
            self.first.push((tag(name), name.to_string()));
        }
        slot
    }
    pub fn len(&self) -> usize {
        self.names.len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Node,
    Rel,
    /// A variable-length relationship variable: a list of relationships.
    RelList,
    Path,
    /// A literal or a map: never a node, a relationship or a path.
    Value,
    Any,
}

pub(super) type Scope = BTreeMap<String, Kind>;

pub(super) struct Plan {
    pub parts: Vec<Part>,
    pub union_all: Vec<bool>,
    pub vars: Vars,
}

pub(super) struct Part {
    pub ops: Vec<Op>,
    pub columns: Vec<String>,
    /// Slots of the output columns, in order.
    pub outputs: Vec<usize>,
}

pub(super) enum Op {
    Match(MatchPlan),
    Unwind {
        expr: Expr,
        slot: usize,
        /// Slots that only `expr` still reads: emptied, so its list is not copied into every row.
        spent: Vec<usize>,
    },
    Call {
        name: String,
        args: Vec<Expr>,
        yields: Vec<YieldItem>,
        slots: Vec<usize>,
        where_: Option<Expr>,
    },
    Project(Box<ProjectPlan>),
    Create(Vec<WritePattern>),
    Merge {
        pattern: WritePattern,
        on_create: Vec<SetPlan>,
        on_match: Vec<SetPlan>,
    },
    Set(Vec<SetPlan>),
    Delete {
        detach: bool,
        targets: Vec<Expr>,
    },
    /// An island of a hybrid graph's `MATCH`, run on the attached virtual graph.
    Remote(Box<super::hybrid::RemotePlan>),
    /// A hybrid graph's `MATCH` whose unlabeled nodes or untyped relationships range over
    /// several backings: one branch per backing, each row through every branch.
    Alternatives(Box<super::hybrid::AlternativesPlan>),
    /// `CALL { ... }`.
    Subquery(Box<SubPlan>),
}

impl Op {
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Op::Create(_) | Op::Merge { .. } | Op::Set(_) | Op::Delete { .. }
        ) || matches!(self, Op::Subquery(plan) if plan.writes() || plan.batches.is_some())
            || matches!(self, Op::Call { name, .. } if name == "db.setNodeAcl" || name == "db.setNodeAcls" || name == ASSERT_NODE_STATE)
    }
    /// `CALL { ... } IN TRANSACTIONS`.
    pub fn batched(&self) -> Option<&SubPlan> {
        match self {
            Op::Subquery(plan) if plan.batches.is_some() => Some(plan),
            _ => None,
        }
    }
    /// Operators that need all of their input rows before producing output.
    pub fn blocking(&self) -> bool {
        match self {
            Op::Project(p) => p.blocking(),
            other => {
                other.is_write() || matches!(other, Op::Call { name, .. } if is_admin_call(name))
            }
        }
    }
}

/// Procedures that change the catalog or run outside the row stream.
pub(super) fn is_admin_call(name: &str) -> bool {
    name.starts_with("db.create") || name.starts_with("db.drop")
}

pub(super) struct MatchPlan {
    pub optional: bool,
    /// Conjuncts that only depend on rows bound before this clause.
    pub pre: Vec<Expr>,
    pub steps: Vec<Step>,
    /// Slots this clause binds; OPTIONAL MATCH sets them to null on no match.
    pub binds: Vec<usize>,
    /// The rows that share an end may share the walk from it.
    pub meeting: Option<super::meet::Meeting>,
}

pub(super) struct Step {
    pub kind: StepKind,
    /// Conjuncts whose variables are all bound once this step has run.
    pub filters: Vec<Expr>,
}

/// The first ORDER BY column of a `RETURN ... ORDER BY ... LIMIT`, when it reads the last node
/// come to alone and nothing the page needs can fail: a node past a full page goes no further.
pub(super) struct Page {
    pub key: Expr,
    pub descending: bool,
}

pub(super) enum StepKind {
    Anchor(NodeStep),
    Expand(Expand),
    Path {
        slot: usize,
        nodes: Vec<usize>,
        rels: Vec<usize>,
    },
    /// `shortestPath` or `allShortestPaths` between two nodes bound by earlier steps.
    Shortest(Box<super::shortest::ShortestStep>),
}

pub(super) struct NodeStep {
    pub slot: usize,
    pub bound: bool,
    pub labels: Vec<String>,
    pub props: Vec<(String, Expr)>,
    pub access: Access,
    /// Set while this step's recent bindings read their node's row more than
    /// once: a binding then reads the row once up front and decodes from it.
    pub prefetch: RowHint,
    /// The nodes a hop ends on are read, so their rows are fetched a batch at a time.
    pub batch: RowHint,
}

/// A per-step hint shared by parallel workers; it only changes speed.
#[derive(Default)]
pub(super) struct RowHint(std::sync::atomic::AtomicBool);

impl RowHint {
    pub fn get(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn set(&self, value: bool) {
        self.0.store(value, std::sync::atomic::Ordering::Relaxed)
    }
}

/// How many times to leave out what was of no use, shared by parallel workers: twice as many each
/// time, until it is of use again. It only changes speed.
#[derive(Default)]
pub(super) struct Rests {
    left: std::sync::atomic::AtomicU32,
    span: std::sync::atomic::AtomicU32,
}

impl Rests {
    const MOST: u32 = 255;

    pub fn useless(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        let span = (2 * self.span.load(Relaxed) + 1).min(Self::MOST);
        self.span.store(span, Relaxed);
        self.left.store(span, Relaxed);
    }
    pub fn useful(&self) {
        self.span.store(0, std::sync::atomic::Ordering::Relaxed);
    }
    /// Whether to try now. One rest less when not.
    pub fn over(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let left = self.left.load(Relaxed);
        self.left.store(left.saturating_sub(1), Relaxed);
        left == 0
    }
}

#[derive(Debug, Clone)]
pub(super) enum Access {
    /// An explicit read label is absent from this transaction catalog.
    Empty,
    Bound,
    Scan,
    EntityEq(Expr),
    EntityIn(Expr),
    /// Entity id order on one label: `>`/`>=` lower bound, `<`/`<=` upper bound, STARTS WITH.
    EntityRange {
        lower: Option<(Expr, bool)>,
        upper: Option<(Expr, bool)>,
        prefix: Option<Expr>,
    },
    IndexEq(String, Expr),
    IndexIn(String, Expr),
    /// `value IN n.field`: the nodes whose list holds the value.
    IndexHas(String, Expr),
    IndexRange {
        field: String,
        lower: Option<(Expr, bool)>,
        upper: Option<(Expr, bool)>,
    },
    IndexPrefix(String, Expr),
    NodeId(Expr),
    /// Node id order on one label, which is storage order, from a lower bound if there is one.
    IdRange(Option<Expr>),
}

impl Access {
    /// The values a lookup is given, evaluated before any node is.
    pub(super) fn values(&self) -> Vec<&Expr> {
        match self {
            Access::Empty | Access::Bound | Access::Scan | Access::IdRange(None) => vec![],
            Access::EntityEq(e)
            | Access::EntityIn(e)
            | Access::NodeId(e)
            | Access::IdRange(Some(e))
            | Access::IndexEq(_, e)
            | Access::IndexIn(_, e)
            | Access::IndexHas(_, e)
            | Access::IndexPrefix(_, e) => vec![e],
            Access::EntityRange {
                lower,
                upper,
                prefix,
            } => {
                let bounds = [lower, upper].into_iter().flatten().map(|(e, _)| e);
                bounds.chain(prefix).collect()
            }
            Access::IndexRange { lower, upper, .. } => [lower, upper]
                .into_iter()
                .flatten()
                .map(|(e, _)| e)
                .collect(),
        }
    }

    pub(super) fn score(&self) -> u8 {
        match self {
            Access::Empty | Access::Bound => 0,
            Access::NodeId(_) | Access::EntityEq(_) => 1,
            Access::EntityIn(_) => 2,
            Access::IndexEq(..) => 3,
            Access::IndexIn(..) => 4,
            Access::EntityRange { .. } => 5,
            Access::IndexPrefix(..) | Access::IndexRange { .. } => 6,
            Access::IndexHas(..) => 7,
            Access::IdRange(_) | Access::Scan => 10,
        }
    }
}

pub(super) struct Expand {
    pub from: usize,
    pub rel: usize,
    pub rel_bound: bool,
    /// Empty means any type unless `no_matching_types` is set.
    pub types: Vec<brainwire_core::ids::EdgeTypeId>,
    /// Explicit types were supplied, but none exist in this catalog.
    pub no_matching_types: bool,
    /// Direction relative to `from`.
    pub direction: Direction,
    pub to: NodeStep,
    pub rel_props: Vec<(String, Expr)>,
    pub length: Option<(u32, Option<u32>)>,
    /// Expanding right to left: store var-length lists reversed back to pattern order.
    pub reversed: bool,
    /// Relationship slots bound earlier in this clause (relationship uniqueness).
    pub distinct_from: Vec<usize>,
    /// Nothing reads what this last step binds, only how many there are: a row stands for all
    /// the matches from one node and holds their number in `to`'s slot.
    pub counted: bool,
    /// The hops that follow from the node this one ends on, whose relationships are read ahead
    /// for a batch of such nodes.
    pub then: Vec<(Direction, Vec<brainwire_core::ids::EdgeTypeId>)>,
    /// Set while most of the nodes offered pass, so that their next hop is taken.
    pub passes: RowHint,
    /// Set while fewer pass, but not next to none: which do is found out before reading ahead.
    pub sifts: RowHint,
    /// Nodes to go on from before trying that again, where all was in memory.
    pub rests: Rests,
    /// What its conditions read is in the row or is a property: asking twice changes nothing.
    pub plain: bool,
    /// The rows of its relationships are read, so they are fetched a batch at a time.
    pub rows: RowHint,
    /// Of a variable length from 0 or 1: what follows gives the same answer for each end once,
    /// at its least distance, as for every way to it.
    pub nearest: bool,
    /// What follows from the node it ends on depends on that node alone.
    pub onward: Option<super::onward::Onward>,
    /// The page that the rows of this hop, the last of a `MATCH`, are put on.
    pub page: Option<Arc<Page>>,
}

pub(super) struct ProjectPlan {
    pub items: Vec<(Expr, usize)>,
    pub aggregate: Option<AggPlan>,
    pub distinct: bool,
    pub order: Vec<(Expr, bool)>,
    pub skip: Option<Expr>,
    pub limit: Option<Expr>,
    pub where_: Option<Expr>,
    /// Rows arrive already in ORDER BY order (an entity id or node id ordered scan),
    /// so LIMIT can stop the scan early.
    pub presorted: bool,
    /// An index names the nodes, and the label in entity id order may fill the page first
    /// (see [`run::label_first`]). For a restricted reader that is decided at run time: the
    /// answer depends on nodes it is not shown, and `EXPLAIN` shows the plan.
    pub by_entity: bool,
    /// See [`Expand::page`].
    pub page: Option<Arc<Page>>,
}

impl ProjectPlan {
    pub fn blocking(&self) -> bool {
        self.aggregate.is_some()
            || self.distinct
            || !self.order.is_empty()
            || self.skip.is_some()
            || self.limit.is_some()
    }
}

pub(super) struct AggPlan {
    /// Item indexes that are grouping keys.
    pub keys: Vec<usize>,
    pub aggs: Vec<AggSpec>,
}

pub(super) struct AggSpec {
    pub func: String,
    pub distinct: bool,
    /// `None` for `count(*)`.
    pub arg: Option<Expr>,
    /// The constant percentile of `percentileCont` / `percentileDisc`.
    pub fraction: Option<Expr>,
    pub slot: usize,
    /// Hybrid graphs (rule 7): `arg` reads a per-key partial computed in a fragment, folded
    /// in as this says instead of as one value.
    pub partial: Option<Partial>,
}

/// How a fragment's per-key partial aggregate folds into the local one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Partial {
    /// A count, added.
    Count,
    /// A sum, minimum or maximum (null when the key had no value), folded like one value.
    Value,
    /// `[sum, count]`, for `avg`.
    Avg,
    /// The key's distinct values, each folded through the aggregate's seen-set.
    Distinct,
}

pub(super) struct WritePattern {
    pub nodes: Vec<WriteNode>,
    /// `rels[i]` joins `nodes[i]` and `nodes[i + 1]`.
    pub rels: Vec<WriteRel>,
    pub path: Option<usize>,
}

pub(super) struct WriteNode {
    pub slot: usize,
    pub bound: bool,
    pub label: Option<String>,
    pub props: Vec<(String, Expr)>,
    /// MERGE without an `entity_id`: how to find the nodes that already have these properties.
    pub find: Option<MatchPlan>,
}

pub(super) struct WriteRel {
    pub slot: usize,
    pub rel_type: String,
    pub direction: Direction,
    pub props: Vec<(String, Expr)>,
}

pub(super) enum SetPlan {
    Prop {
        slot: usize,
        prop: String,
        value: Expr,
    },
    Replace {
        slot: usize,
        value: Expr,
    },
    Merge {
        slot: usize,
        value: Expr,
    },
    /// The label of a node is fixed: only what leaves it as it is passes.
    Labels {
        slot: usize,
        labels: Vec<String>,
        remove: bool,
    },
}

pub(super) struct Planner<'c, 'a, 'db> {
    pub(super) ctx: &'c Context<'a, 'db>,
    pub(super) vars: Vars,
    pub(super) hidden: usize,
    /// Node variables bound to virtual nodes (hybrid graphs).
    pub(super) virtual_vars: BTreeSet<String>,
    /// Node variables bound to a stored node in some rows and a virtual one in others (an
    /// unlabeled node of [`Op::Alternatives`]); also in `virtual_vars`.
    pub(super) mixed_vars: BTreeSet<String>,
    /// Remote operators planned so far.
    pub(super) remotes: usize,
    /// Hybrid graphs: the properties each variable name is read for (`None`: read whole).
    pub(super) needs: super::hybrid::Needs,
    /// Inside a subquery: the outer variables that a `WITH` does not hide.
    pub(super) outer: Scope,
    /// What the store counts, once a choice asked.
    pub(super) counted: std::cell::OnceCell<Option<brainwire_store::counts::Counts>>,
}

/// Variables an expression reads (excluding list-comprehension locals), with every name its
/// patterns and subqueries mention.
pub(super) fn free_vars(expr: &Expr, out: &mut BTreeSet<String>) {
    vars_of(expr, true, &mut |name, _| {
        out.insert(name.into());
    });
}

/// The last clause of a list that names each variable, in one pass for every `UNWIND` of it.
#[derive(Default)]
struct LastReads {
    names: HashMap<String, usize>,
    /// The last one with a `*`, which reads what it does not name; 0 when there is none.
    star: usize,
}

impl LastReads {
    fn of(clauses: &[Clause]) -> Self {
        let mut out = Self::default();
        for (index, clause) in clauses.iter().enumerate() {
            let mut names = BTreeSet::new();
            clause_vars([clause], &mut names);
            out.names
                .extend(names.into_iter().map(|name| (name, index)));
            if deep([clause].into_iter())
                .iter()
                .any(|c| matches!(c, Clause::With(p) | Clause::Return(p) if p.star))
            {
                out.star = index;
            }
        }
        out
    }
}

/// [`free_vars`], leaving out what only a subquery mentions unless `nested`. A name comes with
/// the pattern predicate it is a node or a relationship of, if any.
fn vars_of(expr: &Expr, nested: bool, out: &mut dyn FnMut(&str, Option<SubqueryId>)) {
    fn walk(
        expr: &Expr,
        nested: bool,
        locals: &mut Vec<String>,
        out: &mut dyn FnMut(&str, Option<SubqueryId>),
    ) {
        match expr {
            Expr::Var(name) => {
                if !locals.contains(name) {
                    out(name, None);
                }
            }
            Expr::MapProjection { var, items } => {
                if !locals.contains(var) {
                    out(var, None);
                }
                for item in items {
                    if let MapItem::Entry(_, e) = item {
                        walk(e, nested, locals, out);
                    }
                }
            }
            Expr::ListComp {
                var,
                list,
                filter,
                map,
            } => {
                walk(list, nested, locals, out);
                locals.push(var.clone());
                for e in filter.iter().chain(map.iter()) {
                    walk(e, nested, locals, out);
                }
                locals.pop();
            }
            Expr::Quantifier {
                var,
                list,
                predicate,
                ..
            } => {
                walk(list, nested, locals, out);
                locals.push(var.clone());
                walk(predicate, nested, locals, out);
                locals.pop();
            }
            Expr::Reduce {
                acc,
                init,
                var,
                list,
                expr,
            } => {
                walk(init, nested, locals, out);
                walk(list, nested, locals, out);
                locals.push(acc.clone());
                locals.push(var.clone());
                walk(expr, nested, locals, out);
                locals.pop();
                locals.pop();
            }
            Expr::Exists(pattern, at) => {
                let mut names = vec![];
                pattern_vars(pattern, &mut names);
                for name in names {
                    if !locals.contains(&name) {
                        out(&name, Some(*at));
                    }
                }
                for (_, e) in pattern.props() {
                    walk(e, nested, locals, out);
                }
            }
            Expr::Subquery { query, .. } => {
                if nested {
                    let mut names = BTreeSet::new();
                    clause_vars(query.all_clauses(), &mut names);
                    for name in names.iter().filter(|name| !locals.contains(name)) {
                        out(name, None);
                    }
                }
            }
            other => {
                for child in other.children() {
                    walk(child, nested, locals, out);
                }
            }
        }
    }
    walk(expr, nested, &mut vec![], out);
}

pub(super) fn pattern_vars(pattern: &Pattern, out: &mut Vec<String>) {
    out.extend(pattern.start.var.clone());
    for (rel, node) in &pattern.hops {
        out.extend(rel.var.clone());
        out.extend(node.var.clone());
    }
}

/// Local variables introduced inside expressions need slots too.
fn local_vars(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::ListComp { var, .. } | Expr::Quantifier { var, .. } => out.push(var.clone()),
        Expr::Reduce { acc, var, .. } => {
            out.push(acc.clone());
            out.push(var.clone());
        }
        Expr::Exists(pattern, _) => pattern_vars(pattern, out),
        _ => {}
    }
    for child in expr.children() {
        local_vars(child, out);
    }
}

/// What `e` is, when it is a variable that holds a piece of the graph.
fn graph_kind(e: &Expr, scope: &Scope, locals: &[String]) -> Option<(String, &'static str)> {
    match e {
        Expr::Var(name) if !locals.contains(name) => match scope.get(name)? {
            Kind::Node => Some((name.clone(), "node")),
            Kind::Rel => Some((name.clone(), "relationship")),
            Kind::RelList => Some((name.clone(), "list of relationships")),
            Kind::Path => Some((name.clone(), "path")),
            Kind::Value | Kind::Any => None,
        },
        _ => None,
    }
}

/// Why `e` can never be true or false.
fn not_a_condition(e: &Expr, scope: &Scope, locals: &[String]) -> Option<String> {
    let (name, what) = graph_kind(e, scope, locals)?;
    Some(format!(
        "{name} is a {what}, not a condition: write {name} IS NOT NULL"
    ))
}

/// Why an expression can never have a value: a property of a path, the `type()` of a node, a
/// node as a condition, or the `size()` of a pattern.
fn wrong_kind(e: &Expr, scope: &Scope, locals: &[String]) -> Option<String> {
    let kind = |e: &Expr| graph_kind(e, scope, locals);
    match e {
        Expr::And(a, b) | Expr::Or(a, b) | Expr::Xor(a, b) => {
            let why = |e| not_a_condition(e, scope, locals);
            if let Some(why) = why(a).or_else(|| why(b)) {
                return Some(why);
            }
        }
        Expr::Not(a) => {
            if let Some(why) = not_a_condition(a, scope, locals) {
                return Some(why);
            }
        }
        Expr::Prop(base, _) => {
            if let Some((name, what @ ("path" | "list of relationships"))) = kind(base) {
                return Some(format!("{name} is a {what}, which has no properties"));
            }
        }
        Expr::Call { name, args, .. } => {
            let takes = match name.as_str() {
                "type" | "startnode" | "endnode" => "relationship",
                "labels" => "node",
                "length" | "nodes" | "relationships" => "path",
                "size" | "head" | "last" | "tail" => "list",
                _ => "",
            };
            if matches!(args.first(), Some(Expr::Exists(..))) && !takes.is_empty() {
                return Some(format!(
                    "{name}() takes a {takes}, and a pattern is true or false: write \
                     COUNT {{ pattern }} for how many, or [pattern | value] for a list"
                ));
            }
            if let Some((var, what)) = args.first().and_then(kind) {
                if !takes.is_empty() && !what.starts_with(takes) {
                    return Some(format!("{name}() takes a {takes}, and {var} is a {what}"));
                }
            }
        }
        _ => {}
    }
    e.children()
        .iter()
        .find_map(|child| wrong_kind(child, scope, locals))
}

fn conjuncts(expr: Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::And(a, b) => {
            conjuncts(*a, out);
            conjuncts(*b, out);
        }
        other => out.push(other),
    }
}

pub(super) fn plan(query: &Query, ctx: &Context<'_, '_>) -> Result<Plan, ExecError> {
    let mut planner = Planner {
        ctx,
        vars: Vars::default(),
        hidden: 0,
        virtual_vars: BTreeSet::new(),
        mixed_vars: BTreeSet::new(),
        remotes: 0,
        needs: if ctx.hybrid.is_some() {
            super::hybrid::needs(query)
        } else {
            Default::default()
        },
        outer: Scope::new(),
        counted: Default::default(),
    };
    let place = || {
        if query.unions.is_empty() {
            Place::Single
        } else {
            Place::Union
        }
    };
    let mut parts = vec![planner.part(&query.clauses, place())?];
    let mut union_all = vec![];
    for (all, clauses) in &query.unions {
        let part = planner.part(clauses, place())?;
        if part.columns != parts[0].columns {
            return Err(semantic(
                "all UNION branches must return the same column names",
            ));
        }
        union_all.push(*all);
        parts.push(part);
    }
    if union_all.windows(2).any(|pair| pair[0] != pair[1]) {
        return Err(semantic("UNION and UNION ALL cannot be mixed in one query"));
    }
    if parts.len() > 1 && parts.iter().any(|p| p.ops.iter().any(Op::is_write)) {
        return Err(unsupported("writes inside UNION"));
    }
    // An unlabeled pattern of a writing statement can reach the attached graph too.
    if planner.remotes > 0 && parts.iter().any(|p| p.ops.iter().any(Op::is_write)) {
        return Err(super::hybrid::unsupported(
            "writes in a statement that reads a virtual label",
        ));
    }
    if planner.remotes > 0 {
        for part in &mut parts {
            planner.push_aggregates(&mut part.ops);
        }
    }
    let mut plan = Plan {
        parts,
        union_all,
        vars: planner.vars,
    };
    if planner.remotes > 0 {
        super::hybrid::tune(&mut plan);
    }
    Ok(plan)
}

impl Planner<'_, '_, '_> {
    pub(super) fn hidden(&mut self, what: &str) -> usize {
        self.hidden += 1;
        let name = format!(" {what}{}", self.hidden);
        self.vars.add(&name)
    }

    pub(super) fn expr(
        &mut self,
        e: &Expr,
        scope: &Scope,
        aggregates: bool,
    ) -> Result<(), ExecError> {
        self.check_virtual_predicates(e)?;
        self.plan_subqueries(e, scope)?;
        let mut locals = vec![];
        local_vars(e, &mut locals);
        for name in &locals {
            self.vars.add(name);
        }
        // A subquery's own names were checked with its plan.
        let mut free = BTreeSet::new();
        vars_of(e, false, &mut |name, at| {
            free.insert((name.to_string(), at.map(|at| at.0)));
        });
        for (name, at) in free {
            if !scope.contains_key(&name) {
                // Pattern predicates may introduce new anonymous-style names.
                if !pattern_names(e).contains(&name) {
                    return Err(semantic(format!("unknown variable {name}")));
                }
                if repeated_in_pattern(e, &name) {
                    return Err(semantic(format!(
                        "{name} has no value here and is used twice in one pattern; write EXISTS {{ ... }}"
                    )));
                }
                self.vars.free.extend(at.map(|at| (at, name)));
            }
        }
        if let Some(why) = wrong_kind(e, scope, &locals) {
            return Err(semantic(why));
        }
        if !aggregates && e.has_aggregate() {
            return Err(unsupported(
                "aggregates are only supported in WITH and RETURN items",
            ));
        }
        self.check_params(e)?;
        let ctx = Context {
            vars: &self.vars,
            ..*self.ctx
        };
        eval::check_regexes(e, &ctx)?;
        self.check_constants(e, false)
    }

    /// Evaluate row-independent subexpressions now, so type errors surface even
    /// when no row reaches them; boolean operands must be boolean or null.
    fn check_constants(&self, e: &Expr, boolean: bool) -> Result<(), ExecError> {
        let mut free = BTreeSet::new();
        free_vars(e, &mut free);
        let mut locals = vec![];
        local_vars(e, &mut locals);
        // A predicate over a constant list is cheap to judge here; other expressions with
        // names of their own can build large lists, and wait for their row.
        let constant = locals.is_empty() || matches!(e, Expr::Quantifier { .. });
        if free.is_empty() && constant && !e.has_aggregate() && !e.reads_graph() {
            let ctx = Context {
                vars: &self.vars,
                ..*self.ctx
            };
            // The arguments of a range() decide whether it is right; its numbers may be many.
            let value = match e {
                Expr::Call { name, args, .. } if name == "range" && !boolean => {
                    eval::range(args, &[], &ctx).map(|_| super::val::Val::Null)
                }
                e => eval::eval(e, &[], &ctx),
            };
            let checked = value.and_then(|value| {
                if boolean {
                    eval::boolean(value).map(drop)
                } else {
                    Ok(())
                }
            });
            // The text alone is wrong, unless a parameter brought the value or the type is right
            // for the expression and not for a property (`crate::strict`).
            let stored = matches!(e, Expr::Call { name, .. }
                if [crate::strict::PROPERTY, crate::strict::PROPERTIES].contains(&name.as_str()));
            return checked.map_err(|error| match error {
                ExecError::Statement {
                    code: TYPE,
                    message,
                } if !has_param(e) && !stored => semantic(message),
                error => error,
            });
        }
        let operands_boolean = matches!(
            e,
            Expr::And(..) | Expr::Or(..) | Expr::Xor(..) | Expr::Not(_)
        );
        for child in e.children() {
            if !matches!(
                e,
                Expr::ListComp { .. }
                    | Expr::Quantifier { .. }
                    | Expr::Reduce { .. }
                    | Expr::Case { .. }
            ) {
                self.check_constants(child, operands_boolean)?;
            }
        }
        Ok(())
    }

    pub(super) fn predicate(&mut self, e: &Expr, scope: &Scope) -> Result<(), ExecError> {
        self.expr(e, scope, false)?;
        if let Some(why) = not_a_condition(e, scope, &[]) {
            return Err(semantic(why));
        }
        self.check_constants(e, true)
    }

    fn check_params(&self, e: &Expr) -> Result<(), ExecError> {
        if let Expr::Param(name) = e {
            if !self.ctx.params.contains_key(name) {
                return Err(ExecError::ParameterMissing(name.clone()));
            }
        }
        if let Expr::Exists(pattern, _) = e {
            for (_, value) in pattern.props() {
                self.check_params(value)?;
            }
        }
        // Lazy forms (coalesce, CASE) check parameters when they are reached.
        if matches!(e, Expr::Call { name, .. } if name == "coalesce")
            || matches!(e, Expr::Case { .. })
        {
            return Ok(());
        }
        for child in e.children() {
            self.check_params(child)?;
        }
        Ok(())
    }

    pub(super) fn part(&mut self, clauses: &[Clause], place: Place<'_>) -> Result<Part, ExecError> {
        let Place::Subquery { scope, keeps, .. } = &place else {
            return self.part_from(clauses, place, Scope::new());
        };
        let (scope, kept) = (
            (*scope).clone(),
            if *keeps {
                (*scope).clone()
            } else {
                Scope::new()
            },
        );
        let outer = std::mem::replace(&mut self.outer, kept);
        let part = self.part_from(clauses, place, scope);
        self.outer = outer;
        part
    }

    fn part_from(
        &mut self,
        clauses: &[Clause],
        place: Place<'_>,
        mut scope: Scope,
    ) -> Result<Part, ExecError> {
        let mut ops = vec![];
        let mut columns = vec![];
        let mut outputs = vec![];
        let call_only = clauses.len() == 1 && matches!(clauses[0], Clause::Call { .. });
        let mut later: Option<LastReads> = None;
        for (index, clause) in clauses.iter().enumerate() {
            self.ctx.budget.check_deadline()?;
            let last = index + 1 == clauses.len();
            match clause {
                Clause::Match {
                    optional,
                    patterns,
                    where_,
                } => match self.hybrid_match(*optional, patterns, where_.as_ref(), &mut scope)? {
                    Some(hybrid) => ops.extend(hybrid),
                    None => ops.push(Op::Match(self.match_clause(
                        *optional,
                        patterns,
                        where_.as_ref(),
                        &mut scope,
                    )?)),
                },
                Clause::Unwind { expr, var } => {
                    self.expr(expr, &scope, false)?;
                    if scope.contains_key(var) {
                        return Err(semantic(format!("variable {var} is already bound")));
                    }
                    let slot = self.vars.add(var);
                    scope.insert(var.clone(), Kind::Any);
                    let mut spent = BTreeSet::new();
                    let later = later.get_or_insert_with(|| LastReads::of(clauses));
                    if later.star <= index {
                        free_vars(expr, &mut spent);
                        spent.retain(|name| {
                            scope.contains_key(name)
                                && later.names.get(name).is_none_or(|last| *last <= index)
                        });
                    }
                    ops.push(Op::Unwind {
                        expr: expr.clone(),
                        slot,
                        spent: spent.iter().map(|name| self.vars.add(name)).collect(),
                    });
                }
                Clause::Call {
                    name,
                    args,
                    yields,
                    where_,
                } => {
                    // These take bound variables and may follow a MATCH.
                    let falkor = crate::procnames::takes_rows(name);
                    for argument in args {
                        if argument.reads_graph() {
                            return Err(unsupported(
                                "a subquery or pattern as a procedure argument",
                            ));
                        }
                        self.expr(
                            argument,
                            &if falkor { scope.clone() } else { Scope::new() },
                            false,
                        )?;
                    }
                    let introspection = matches!(
                        name.as_str(),
                        "db.labels"
                            | "db.relationshipTypes"
                            | "db.propertyKeys"
                            | "dbms.components"
                    );
                    if !introspection && !falkor && !is_admin_call(name) && index != 0 {
                        return Err(unsupported(format!(
                            "{name} must be the first clause of its query"
                        )));
                    }
                    // What a search or an algorithm finds may be written, unless it may be virtual.
                    let finds = falkor || name.starts_with("graph.") || name == "knowledge.rank";
                    if !introspection
                        && (!finds || self.ctx.hybrid.is_some())
                        && deep(clauses.iter()).iter().any(|c| c.writes())
                    {
                        return Err(unsupported(format!(
                            "{name} cannot share a query with writes"
                        )));
                    }
                    // `SHOW` parses to these two, with a `YIELD` of its own.
                    let shown = name == "db.showIndexes" || name == "db.showConstraints";
                    if call_only && !yields.is_empty() && !shown {
                        return Err(semantic(format!("CALL {name} YIELD needs a RETURN")));
                    }
                    let mut yields = yields.clone();
                    if yields.is_empty() && !is_admin_call(name) {
                        let fields = procedures::fields(name)?;
                        // A procedure without output has nothing to name.
                        if !call_only && !fields.is_empty() {
                            return Err(semantic(format!(
                                "CALL {name} needs YIELD inside a larger query"
                            )));
                        }
                        yields = fields
                            .iter()
                            .map(|f| YieldItem {
                                field: f.to_string(),
                                alias: f.to_string(),
                            })
                            .collect();
                    }
                    if is_admin_call(name) {
                        if !call_only {
                            return Err(semantic(format!(
                                "{name} must be the only clause of its query"
                            )));
                        }
                    } else {
                        procedures::validate(name, args, &yields, self.ctx)
                            .map_err(ExecError::at_procedure)?;
                    }
                    let mut slots = vec![];
                    for item in &yields {
                        if scope.contains_key(&item.alias) {
                            return Err(semantic(format!(
                                "variable {} is already bound",
                                item.alias
                            )));
                        }
                        slots.push(self.vars.add(&item.alias));
                        let node = item.field == "node"
                            || (item.field == "component"
                                && matches!(name.as_str(), "graph.wcc" | "graph.scc"));
                        scope.insert(
                            item.alias.clone(),
                            if node { Kind::Node } else { Kind::Any },
                        );
                    }
                    if let Some(predicate) = where_ {
                        self.predicate(predicate, &scope)?;
                    }
                    if call_only {
                        columns = yields.iter().map(|y| y.alias.clone()).collect();
                        outputs = slots.clone();
                    }
                    ops.push(Op::Call {
                        name: name.clone(),
                        args: args.clone(),
                        // One without output passes each row on; on its own it answers no rows.
                        where_: match call_only && yields.is_empty() {
                            true => Some(Expr::Literal(Value::Bool(false))),
                            false => where_.clone(),
                        },
                        yields,
                        slots,
                    });
                }
                Clause::With(projection) => {
                    if let Some(item) = projection.items.iter().find(|item| {
                        self.outer.contains_key(item.name())
                            && !matches!(&item.expr, Expr::Var(v) if v == item.name())
                    }) {
                        return Err(semantic(format!(
                            "{} hides a variable of the outer scope: use another name",
                            item.name()
                        )));
                    }
                    let (mut plan, next, _, _) = self.projection(projection, &scope, false)?;
                    // Grouping and DISTINCT do not carry the outer variables: a WHERE that
                    // reads one tests their rows after it comes back.
                    // WITH ... SKIP/LIMIT ... WHERE filters the rows the limit kept (openCypher).
                    let limited = plan.skip.is_some() || plan.limit.is_some();
                    if limited {
                        if let Some(test) = &plan.where_ {
                            let mut read = BTreeSet::new();
                            free_vars(test, &mut read);
                            if read.iter().any(|name| {
                                !next.contains_key(name) && !self.outer.contains_key(name)
                            }) {
                                return Err(semantic(
                                    "a WHERE after SKIP or LIMIT can only read the variables the WITH returns",
                                ));
                            }
                        }
                    }
                    let after = plan.where_.take_if(|test| {
                        let mut read = BTreeSet::new();
                        free_vars(test, &mut read);
                        limited
                            || ((plan.aggregate.is_some() || plan.distinct)
                                && read.iter().any(|name| {
                                    self.outer.contains_key(name) && !next.contains_key(name)
                                }))
                    });
                    scope = next;
                    for (name, kind) in &self.outer {
                        scope.entry(name.clone()).or_insert(*kind);
                    }
                    ops.push(Op::Project(Box::new(plan)));
                    if after.is_some() {
                        ops.push(Op::Project(Box::new(ProjectPlan {
                            items: vec![],
                            aggregate: None,
                            distinct: false,
                            order: vec![],
                            skip: None,
                            limit: None,
                            where_: after,
                            presorted: false,
                            by_entity: false,
                            page: None,
                        })));
                    }
                }
                Clause::Subquery {
                    imports,
                    query,
                    batches,
                } => {
                    let mut plan = self.call_subquery(imports, query, &mut scope)?;
                    if let Some(batches) = batches {
                        if !matches!(place, Place::Single) {
                            return Err(semantic(
                                "CALL { } IN TRANSACTIONS cannot be in a UNION or another subquery",
                            ));
                        }
                        if ops.iter().any(|op| op.is_write() && op.batched().is_none()) {
                            return Err(semantic(
                                "CALL { } IN TRANSACTIONS cannot follow a write in the same query",
                            ));
                        }
                        plan.batches = Some(self.batches(batches, &mut scope)?);
                    }
                    ops.push(Op::Subquery(Box::new(plan)));
                }
                Clause::Return(projection) => {
                    if !last {
                        return Err(unsupported("RETURN must be final"));
                    }
                    let (plan, _, names, slots) = self.projection(projection, &scope, true)?;
                    columns = names;
                    outputs = slots;
                    ops.push(Op::Project(Box::new(plan)));
                }
                Clause::Create(patterns) => {
                    let mut plans = vec![];
                    for pattern in patterns {
                        plans.push(self.write_pattern(pattern, &mut scope, true)?);
                    }
                    ops.push(Op::Create(plans));
                }
                Clause::Merge {
                    pattern,
                    on_create,
                    on_match,
                } => {
                    let pattern = self.write_pattern(pattern, &mut scope, false)?;
                    let on_create = self.set_items(on_create, &scope)?;
                    let on_match = self.set_items(on_match, &scope)?;
                    ops.push(Op::Merge {
                        pattern,
                        on_create,
                        on_match,
                    });
                }
                Clause::Set(items) | Clause::Remove(items) => {
                    let mut items = self.set_items(items, &scope)?;
                    for item in &mut items {
                        if let SetPlan::Labels { remove, .. } = item {
                            *remove = matches!(clause, Clause::Remove(_));
                        }
                    }
                    if !fuse_set_into_merge(&mut ops, &items, &self.vars) {
                        ops.push(Op::Set(items));
                    }
                }
                Clause::Delete { detach, targets } => {
                    for target in targets {
                        self.expr(target, &scope, false)?;
                        if matches!(
                            target,
                            Expr::HasLabels(..)
                                | Expr::Arith(..)
                                | Expr::Neg(_)
                                | Expr::Not(_)
                                | Expr::And(..)
                                | Expr::Or(..)
                                | Expr::Xor(..)
                                | Expr::Cmp(..)
                                | Expr::Chain(..)
                                | Expr::IsNull(..)
                                | Expr::In(..)
                                | Expr::Text(..)
                        ) {
                            return Err(semantic(
                                "DELETE takes nodes, relationships and paths, not a computed value",
                            ));
                        }
                    }
                    ops.push(Op::Delete {
                        detach: *detach,
                        targets: targets.clone(),
                    });
                }
            }
        }
        self.filter_sooner(&mut ops);
        self.presort(&mut ops);
        self.past_page(&mut ops);
        self.count_last_hop(&mut ops);
        self.reach_once(&mut ops);
        let returns = matches!(clauses.last(), Some(Clause::Return(_)));
        let writes = ops.iter().any(Op::is_write);
        match place {
            Place::Subquery { returns: true, .. } if !returns && !writes => {
                return Err(semantic("this subquery must end with RETURN or a write"));
            }
            Place::Subquery { .. } => {
                return Ok(Part {
                    ops,
                    columns,
                    outputs,
                });
            }
            _ => {}
        }
        if !returns && !writes && !call_only {
            return Err(semantic(
                "a query must end with RETURN, a write or a procedure call",
            ));
        }
        if matches!(place, Place::Union) && !returns {
            return Err(semantic("every UNION branch must end with RETURN"));
        }
        Ok(Part {
            ops,
            columns,
            outputs,
        })
    }

    /// `MATCH ... WITH a, b WHERE ...` that renames and computes nothing: the condition is one of
    /// the last step, and what fails it is not copied into a row.
    fn filter_sooner(&self, ops: &mut [Op]) {
        #[cfg(test)]
        if super::run::hop_tests::OFF.get() {
            return;
        }
        if self.as_written() {
            return;
        }
        for at in 1..ops.len() {
            let (before, after) = ops.split_at_mut(at);
            let (Some(Op::Match(matched)), Op::Project(projection)) =
                (before.last_mut(), &mut after[0])
            else {
                continue;
            };
            let as_it_is = |(e, slot): &(Expr, usize)| matches!(e, Expr::Var(name) if self.vars.slot(name) == Some(*slot));
            let (false, false, true, Some(step)) = (
                matched.optional,
                projection.blocking(),
                projection.items.iter().all(as_it_is),
                matched.steps.last_mut(),
            ) else {
                continue;
            };
            step.filters.extend(projection.where_.take());
            self.onward(&mut matched.steps);
        }
    }

    /// `MATCH ... (n) RETURN ... ORDER BY n.x LIMIT 20`: see [`Page`].
    fn past_page(&self, ops: &mut [Op]) {
        if self.as_written() {
            return;
        }
        for at in 1..ops.len() {
            let (before, after) = ops.split_at_mut(at);
            let (Some(Op::Match(matched)), Op::Project(projection)) =
                (before.last_mut(), &mut after[0])
            else {
                continue;
            };
            if matched.optional
                || projection.limit.is_none()
                || projection.presorted
                || projection.distinct
                || projection.aggregate.is_some()
                || projection.where_.is_some()
            {
                continue;
            }
            // Nodes and relationships, whatever the row has: a hop starts from a node.
            let mut elements = BTreeSet::new();
            for step in &matched.steps {
                match &step.kind {
                    StepKind::Anchor(node) => elements.extend([node.slot]),
                    StepKind::Expand(hop) => {
                        elements.extend([hop.from, hop.to.slot]);
                        elements.extend(hop.length.is_none().then_some(hop.rel));
                    }
                    _ => {}
                }
            }
            let Some(StepKind::Expand(last)) = matched.steps.last_mut().map(|step| &mut step.kind)
            else {
                continue;
            };
            let slot = |name: &str| self.vars.slot(name);
            let safe = |e: &Expr| {
                super::run::cannot_fail(e, &|name| {
                    slot(name).is_some_and(|slot| elements.contains(&slot))
                })
            };
            // ORDER BY reads the columns first, and what they leave as it was.
            let items = &projection.items;
            let first = |e: &Expr| {
                if let Expr::Var(name) = e {
                    if let Some(item) = items.iter().find(|(_, at)| Some(*at) == slot(name)) {
                        return Some(item.0.clone());
                    }
                }
                let slots = self.reads(e)?;
                let kept = |(item, at): &(Expr, usize)| {
                    !slots.contains(at)
                        || matches!(item, Expr::Var(name) if slot(name) == Some(*at))
                };
                items.iter().all(kept).then(|| e.clone())
            };
            let keys: Option<Vec<_>> = projection.order.iter().map(|(e, _)| first(e)).collect();
            let Some(keys) = keys
                .filter(|keys| keys.iter().all(safe) && items.iter().all(|(item, _)| safe(item)))
            else {
                continue;
            };
            let Some(key) = keys.into_iter().next() else {
                continue;
            };
            let end = !last.to.bound && last.length.is_none();
            if end
                && self
                    .reads(&key)
                    .is_some_and(|slots| slots == [last.to.slot])
            {
                let descending = projection.order[0].1;
                let page = Some(Arc::new(Page { key, descending }));
                projection.page.clone_from(&page);
                last.page = page;
            }
        }
    }

    /// `MATCH (a)-->(b)-->(c) RETURN a.x, count(*)`: no row is built for a `c` that is only
    /// counted.
    fn count_last_hop(&self, ops: &mut [Op]) {
        if self.ctx.catalog.virtual_source.is_some() {
            return;
        }
        for at in 1..ops.len() {
            let (before, after) = ops.split_at_mut(at);
            let (Some(Op::Match(matched)), Op::Project(projection)) =
                (before.last_mut(), &mut after[0])
            else {
                continue;
            };
            let (false, Some(step), Some(agg)) = (
                matched.optional,
                matched.steps.last_mut(),
                projection.aggregate.as_mut(),
            ) else {
                continue;
            };
            let StepKind::Expand(expand) = &mut step.kind else {
                continue;
            };
            let bound = |name: &str| {
                self.vars
                    .slot(name)
                    .is_some_and(|slot| slot == expand.rel || slot == expand.to.slot)
            };
            let reads = |&key: &usize| {
                let mut names = BTreeSet::new();
                free_vars(&projection.items[key].0, &mut names);
                names.iter().any(|name| bound(name))
            };
            let counts = |spec: &AggSpec| {
                spec.func == "count"
                    && !spec.distinct
                    && spec.partial.is_none()
                    && match &spec.arg {
                        None => true,
                        Some(Expr::Var(name)) => bound(name),
                        Some(_) => false,
                    }
            };
            if !step.filters.is_empty()
                || expand.rel_bound
                || expand.to.bound
                || !agg.aggs.iter().all(counts)
                || agg.keys.iter().any(reads)
            {
                continue;
            }
            expand.counted = true;
            for spec in &mut agg.aggs {
                spec.arg = Some(Expr::Var(self.slot_name(expand.to.slot)));
                spec.partial = Some(Partial::Count);
            }
        }
    }

    /// `MATCH (a)-[*1..3]-(b) RETURN DISTINCT b`, and `min(length(path))` for each `b`: the ways
    /// to a node grow with every hop, and one shortest way says as much. The rows left out
    /// differ only in the relationships, so nothing else may read those, nor count the rows.
    fn reach_once(&self, ops: &mut [Op]) {
        if self.ctx.catalog.virtual_source.is_some() {
            return;
        }
        for at in 1..ops.len() {
            let (before, after) = ops.split_at_mut(at);
            let (Some(Op::Match(matched)), Op::Project(projection)) =
                (before.last_mut(), &after[0])
            else {
                continue;
            };
            let Some(last) = matched
                .steps
                .iter()
                .rposition(|step| !matches!(step.kind, StepKind::Path { .. }))
            else {
                continue;
            };
            let StepKind::Expand(expand) = &matched.steps[last].kind else {
                continue;
            };
            let mut ways = vec![expand.rel];
            for step in &matched.steps {
                if let StepKind::Path { slot, rels, .. } = &step.kind {
                    if rels.contains(&expand.rel) {
                        ways.push(*slot);
                    }
                }
            }
            let is_way = |name: &str| {
                self.vars
                    .slot(name)
                    .is_some_and(|slot| ways.contains(&slot))
            };
            let reads = |e: &Expr| {
                let mut names = BTreeSet::new();
                free_vars(e, &mut names);
                names.iter().any(|name| is_way(name))
            };
            let distance = |e: &Expr| match e {
                Expr::Call { name, args, .. } if name == "length" || name == "size" => {
                    matches!(args.as_slice(), [Expr::Var(way)] if is_way(way))
                }
                _ => false,
            };
            let once = |spec: &AggSpec| {
                let least = spec.func == "min" && spec.arg.as_ref().is_some_and(distance);
                spec.partial.is_none()
                    && (least
                        || (spec.distinct || matches!(spec.func.as_str(), "min" | "max"))
                            && !spec.arg.as_ref().is_some_and(reads))
            };
            let repeats_ignored = match &projection.aggregate {
                Some(agg) => agg.aggs.iter().all(once),
                None => projection.distinct,
            };
            let read = projection.items.iter().map(|(e, _)| e);
            let read = read.chain(projection.order.iter().map(|(e, _)| e));
            let mut read = read.chain(&projection.where_);
            let filters = matched.steps.iter().flat_map(|step| &step.filters);
            if !expand.length.is_some_and(|(min, _)| min <= 1)
                || matched.optional
                || expand.rel_bound
                || expand.to.bound
                || expand.counted
                || !repeats_ignored
                || read.any(reads)
                || filters.into_iter().any(reads)
            {
                continue;
            }
            if let StepKind::Expand(expand) = &mut matched.steps[last].kind {
                expand.nearest = true;
            }
        }
    }

    /// `MATCH (n:L) [WHERE ...] RETURN ... ORDER BY n.entity_id LIMIT k`: scan
    /// the primary key in entity id order and stop after `k` rows, so cursor
    /// pagination costs one page instead of one label scan. `ORDER BY id(n)` does the same in
    /// storage order, where a page reads its nodes one after another and no other label.
    fn presort(&self, ops: &mut [Op]) {
        let [Op::Match(matched), Op::Project(projection), ..] = ops else {
            return;
        };
        if matched.optional
            || matched.steps.len() != 1
            || projection.aggregate.is_some()
            || projection.distinct
            || projection.limit.is_none()
            || projection.order.len() != 1
            || projection.order[0].1
        {
            return;
        }
        let Step { kind, filters } = &mut matched.steps[0];
        let StepKind::Anchor(anchor) = kind else {
            return;
        };
        if anchor.bound || anchor.labels.len() != 1 {
            return;
        }
        // ORDER BY reads the columns first: one may have taken the name of the node.
        let is_node =
            |e: &Expr| matches!(e, Expr::Var(v) if self.vars.slot(v) == Some(anchor.slot));
        let mut columns = projection.items.iter();
        if columns.any(|(e, slot)| *slot == anchor.slot && !is_node(e)) {
            return;
        }
        let is_entity = |e: &Expr| {
            matches!(e, Expr::Prop(base, key) if key == "entity_id"
                && matches!(base.as_ref(), Expr::Var(v) if self.vars.slot(v) == Some(anchor.slot)))
        };
        let is_id = |e: &Expr| {
            matches!(e, Expr::Call { name, args, .. } if name == "id"
                && matches!(args.as_slice(), [Expr::Var(v)] if self.vars.slot(v) == Some(anchor.slot)))
        };
        let order = &projection.order[0].0;
        let sorted_by = |is_key: &dyn Fn(&Expr) -> bool| {
            is_key(order)
                || matches!(order, Expr::Var(name) if projection.items.iter().any(|(e, slot)| Some(*slot) == self.vars.slot(name) && is_key(e)))
        };
        // The ids a restricted reader is shown are not in storage order.
        let by_id = graph::id_key(self.ctx).is_none() && sorted_by(&is_id);
        let by_entity = sorted_by(&is_entity);
        if (by_id || by_entity) && matches!(anchor.access, Access::IndexHas(..)) {
            if graph::id_key(self.ctx).is_some() {
                projection.by_entity = true;
            } else if run::label_first(self.ctx, anchor, projection) {
                anchor.access = Access::Scan;
            }
        }
        if by_id && matches!(anchor.access, Access::Scan) {
            // The filter stays, so the bound only says where to start.
            let lower = filters.iter().find_map(|filter| {
                let Expr::Cmp(a, op, b) = filter else {
                    return None;
                };
                let (id, bound) = match op {
                    CmpOp::Gt | CmpOp::Ge => (a, b),
                    CmpOp::Lt | CmpOp::Le => (b, a),
                    _ => return None,
                };
                let mut free = BTreeSet::new();
                free_vars(bound, &mut free);
                (is_id(id) && free.is_empty()).then(|| (**bound).clone())
            });
            anchor.access = Access::IdRange(lower);
            projection.presorted = true;
            return;
        }
        if !by_entity || !matches!(anchor.access, Access::Scan | Access::EntityRange { .. }) {
            return;
        }
        if matches!(anchor.access, Access::Scan) {
            anchor.access = Access::EntityRange {
                lower: None,
                upper: None,
                prefix: None,
            };
        }
        projection.presorted = true;
    }

    fn set_items(&mut self, items: &[SetItem], scope: &Scope) -> Result<Vec<SetPlan>, ExecError> {
        let mut out = vec![];
        for item in items {
            let (var, plan) = match item {
                SetItem::Prop { var, prop, value } => {
                    if prop == "entity_id" {
                        return Err(semantic("SET cannot change entity_id"));
                    }
                    self.expr(value, scope, false)?;
                    (
                        var,
                        SetPlan::Prop {
                            slot: 0,
                            prop: prop.clone(),
                            value: value.clone(),
                        },
                    )
                }
                SetItem::Replace { var, value } => {
                    self.expr(value, scope, false)?;
                    (
                        var,
                        SetPlan::Replace {
                            slot: 0,
                            value: value.clone(),
                        },
                    )
                }
                SetItem::Merge { var, value } => {
                    self.expr(value, scope, false)?;
                    (
                        var,
                        SetPlan::Merge {
                            slot: 0,
                            value: value.clone(),
                        },
                    )
                }
                SetItem::Labels { var, labels } => (
                    var,
                    SetPlan::Labels {
                        slot: 0,
                        labels: labels.clone(),
                        remove: false,
                    },
                ),
            };
            match scope.get(var) {
                Some(Kind::Node | Kind::Rel | Kind::Any) => {}
                _ => {
                    return Err(semantic(format!(
                        "{var} is not a bound node or relationship"
                    )));
                }
            }
            let slot = self.vars.slot(var).expect("scoped variable has a slot");
            out.push(match plan {
                SetPlan::Prop { prop, value, .. } => SetPlan::Prop { slot, prop, value },
                SetPlan::Replace { value, .. } => SetPlan::Replace { slot, value },
                SetPlan::Merge { value, .. } => SetPlan::Merge { slot, value },
                SetPlan::Labels { labels, remove, .. } => SetPlan::Labels {
                    slot,
                    labels,
                    remove,
                },
            });
        }
        Ok(out)
    }

    fn write_pattern(
        &mut self,
        pattern: &Pattern,
        scope: &mut Scope,
        create: bool,
    ) -> Result<WritePattern, ExecError> {
        if pattern.shortest.is_some() {
            return Err(unsupported("shortestPath in a write"));
        }
        let mut nodes = vec![];
        let mut rels = vec![];
        let node = |planner: &mut Self,
                    pat: &NodePat,
                    scope: &mut Scope|
         -> Result<WriteNode, ExecError> {
            let bound = pat.var.as_ref().is_some_and(|v| scope.contains_key(v));
            if bound {
                if !pat.labels.is_empty() || pat.map {
                    if pattern.hops.is_empty() {
                        return Err(unsupported(
                            "node writes cannot rebind an existing variable",
                        ));
                    }
                    return Err(unsupported(
                        "bound nodes in a write pattern cannot repeat labels or properties",
                    ));
                }
                let var = pat.var.as_ref().expect("bound var");
                if pattern.hops.is_empty() {
                    return Err(semantic(format!("variable {var} is already bound")));
                }
                if scope.get(var) != Some(&Kind::Node) && scope.get(var) != Some(&Kind::Any) {
                    return Err(semantic(format!("{var} is not a bound node")));
                }
            } else {
                if pat.labels.len() != 1 {
                    return Err(unsupported("node writes need exactly one label"));
                }
                if planner.ctx.catalog.node_type(&pat.labels[0]).is_none() {
                    return Err(semantic(format!("unknown label {}", pat.labels[0])));
                }
                let mut names = BTreeSet::new();
                for (name, value) in &pat.props {
                    if !names.insert(name) {
                        return Err(semantic(format!("duplicate property {name}")));
                    }
                    planner.expr(value, scope, false)?;
                }
            }
            let slot = match &pat.var {
                Some(var) => planner.vars.add(var),
                None => planner.hidden("n"),
            };
            let find =
                if !create && !bound && !pat.props.iter().any(|(name, _)| name == "entity_id") {
                    let start = NodePat {
                        var: Some(planner.slot_name(slot)),
                        ..pat.clone()
                    };
                    let pattern = Pattern {
                        path: None,
                        shortest: None,
                        start,
                        hops: vec![],
                    };
                    Some(planner.match_clause(false, &[pattern], None, &mut scope.clone())?)
                } else {
                    None
                };
            if let Some(var) = &pat.var {
                scope.insert(var.clone(), Kind::Node);
            }
            Ok(WriteNode {
                find,
                slot,
                bound,
                label: pat.labels.first().cloned(),
                props: pat.props.clone(),
            })
        };
        nodes.push(node(self, &pattern.start, scope)?);
        for (rel, end) in &pattern.hops {
            nodes.push(node(self, end, scope)?);
            if rel.types.len() != 1 {
                return Err(unsupported("relationship writes need exactly one type"));
            }
            if self.ctx.catalog.edge_type(&rel.types[0]).is_none() {
                return Err(semantic(format!("unknown edge type {}", rel.types[0])));
            }
            if rel.length.is_some() {
                return Err(unsupported("variable-length relationships in writes"));
            }
            if rel.direction == Direction::Both && create {
                return Err(semantic("CREATE needs a relationship direction"));
            }
            if rel.var.as_ref().is_some_and(|v| scope.contains_key(v)) {
                return Err(unsupported(
                    "relationship writes cannot rebind an existing variable",
                ));
            }
            for (_, value) in &rel.props {
                self.expr(value, scope, false)?;
            }
            let slot = match &rel.var {
                Some(var) => self.vars.add(var),
                None => self.hidden("r"),
            };
            if let Some(var) = &rel.var {
                scope.insert(var.clone(), Kind::Rel);
            }
            rels.push(WriteRel {
                slot,
                rel_type: rel.types[0].clone(),
                direction: rel.direction,
                props: rel.props.clone(),
            });
        }
        if let Some(name) = pattern
            .path
            .as_ref()
            .filter(|name| scope.contains_key(*name))
        {
            return Err(semantic(format!("variable {name} is already bound")));
        }
        let path = pattern.path.as_ref().map(|name| {
            scope.insert(name.clone(), Kind::Path);
            self.vars.add(name)
        });
        Ok(WritePattern { nodes, rels, path })
    }

    #[allow(clippy::type_complexity)]
    fn projection(
        &mut self,
        projection: &Projection,
        scope: &Scope,
        is_return: bool,
    ) -> Result<(ProjectPlan, Scope, Vec<String>, Vec<usize>), ExecError> {
        let mut items: Vec<ReturnItem> = vec![];
        if projection.star {
            let visible: Vec<&String> = scope
                .keys()
                .filter(|k| !k.starts_with(' ') && !self.outer.contains_key(*k))
                .collect();
            if is_return && visible.is_empty() && self.outer.is_empty() {
                return Err(semantic("RETURN * needs variables in scope"));
            }
            for name in visible {
                items.push(ReturnItem {
                    expr: Expr::Var(name.clone()),
                    alias: None,
                    text: name.clone(),
                });
            }
        }
        items.extend(projection.items.iter().cloned());
        let mut names = BTreeSet::new();
        for item in &items {
            if !is_return && item.alias.is_none() && !matches!(item.expr, Expr::Var(_)) {
                return Err(semantic(format!(
                    "expression in WITH must be aliased (use AS): {}",
                    item.text
                )));
            }
            // RETURN may repeat an identical column; it shares one slot.
            let repeated = || {
                is_return
                    && items
                        .iter()
                        .take_while(|other| !std::ptr::eq(*other, item))
                        .any(|other| other.name() == item.name() && other.expr == item.expr)
            };
            if !names.insert(item.name().to_string()) && !repeated() {
                return Err(semantic(format!("duplicate column name {}", item.name())));
            }
            self.expr(&item.expr, scope, true)?;
        }
        let aggregating = items.iter().any(|i| i.expr.has_aggregate());
        let mut next = Scope::new();
        let mut plan_items = vec![];
        for item in &items {
            let kind = match &item.expr {
                Expr::Var(v) => scope.get(v).copied().unwrap_or(Kind::Any),
                Expr::Literal(Value::Null) => Kind::Any,
                Expr::Literal(_) | Expr::Map(_) => Kind::Value,
                Expr::List(_) if !item.expr.has_aggregate() => Kind::Value,
                _ => Kind::Any,
            };
            let slot = self.vars.add(item.name());
            next.insert(item.name().to_string(), kind);
            plan_items.push((item.expr.clone(), slot));
        }
        // ORDER BY sees the projected names, plus (without aggregation or
        // DISTINCT) every variable that was in scope before the projection.
        let mut order_scope = next.clone();
        if !aggregating && !projection.distinct {
            for (k, v) in scope {
                order_scope.entry(k.clone()).or_insert(*v);
            }
        }
        let mut aggregate = None;
        if aggregating {
            let mut aggs = vec![];
            let mut keys = vec![];
            for (index, (expr, _)) in plan_items.iter_mut().enumerate() {
                if expr.has_aggregate() {
                    let grouping = Grouping::new(&items, scope);
                    *expr = self.extract_aggregates(expr.clone(), &mut aggs, &grouping)?;
                } else {
                    keys.push(index);
                }
            }
            aggregate = Some(AggPlan { keys, aggs });
        }
        // Past an aggregate or DISTINCT only the columns are left. An expression may still spell
        // out what a column holds: `WITH a.name AS name, count(*) AS n ORDER BY a.name + 'x'`.
        let columns_for = |expr: &Expr| {
            (aggregating || projection.distinct).then(|| {
                let grouping = Grouping {
                    projected: true,
                    ..Grouping::new(&items, scope)
                };
                name_columns(expr.clone(), &grouping)
            })
        };
        let mut order = vec![];
        for sort in &projection.order {
            // An ORDER BY expression equal to an item sorts by that column.
            let by_item = items.iter().position(|i| {
                i.expr == sort.expr || matches!(&sort.expr, Expr::Var(v) if v == i.name())
            });
            let expr = match by_item {
                Some(index) => Expr::Var(items[index].name().to_string()),
                None if sort.expr.has_aggregate() => {
                    let Some(agg) = aggregate.as_mut() else {
                        return Err(semantic(
                            "ORDER BY can only use an aggregate when RETURN or WITH has one",
                        ));
                    };
                    let grouping = Grouping {
                        projected: true,
                        ..Grouping::new(&items, scope)
                    };
                    self.extract_aggregates(sort.expr.clone(), &mut agg.aggs, &grouping)?
                }
                None => match self.expr(&sort.expr, &order_scope, false) {
                    Ok(()) => sort.expr.clone(),
                    Err(e) => match columns_for(&sort.expr).transpose()? {
                        Some(named) if self.expr(&named, &order_scope, false).is_ok() => named,
                        _ => return Err(e),
                    },
                },
            };
            if aggregating {
                let mut free = BTreeSet::new();
                free_vars(&expr, &mut free);
                if free
                    .iter()
                    .any(|v| !next.contains_key(v) && !v.starts_with(' '))
                {
                    return Err(semantic(
                        "ORDER BY after aggregation can only use projected columns or aggregates",
                    ));
                }
            }
            order.push((expr, sort.descending));
        }
        let skip = self.row_count(projection.skip.as_ref(), "SKIP")?;
        let limit = self.row_count(projection.limit.as_ref(), "LIMIT")?;
        let mut where_ = projection.where_.clone();
        if let Some(predicate) = &projection.where_ {
            for (k, v) in &self.outer {
                order_scope.entry(k.clone()).or_insert(*v);
            }
            if let Err(e) = self.predicate(predicate, &order_scope) {
                match columns_for(predicate).transpose()? {
                    Some(named) if self.predicate(&named, &order_scope).is_ok() => {
                        where_ = Some(named)
                    }
                    _ => return Err(e),
                }
            }
        }
        let columns: Vec<String> = items.iter().map(|i| i.name().to_string()).collect();
        let outputs = plan_items.iter().map(|(_, slot)| *slot).collect();
        if !is_return {
            for name in next.keys() {
                if name.starts_with(' ') {
                    return Err(semantic("invalid variable name"));
                }
            }
        }
        Ok((
            ProjectPlan {
                items: plan_items,
                aggregate,
                distinct: projection.distinct,
                order,
                skip,
                limit,
                where_,
                presorted: false,
                by_entity: false,
                page: None,
            },
            next,
            columns,
            outputs,
        ))
    }

    /// SKIP or LIMIT, computed here once: it may use constants, parameters and functions of
    /// them, never a row, an aggregate or the graph.
    fn row_count(&mut self, e: Option<&Expr>, what: &str) -> Result<Option<Expr>, ExecError> {
        let Some(e) = e else {
            return Ok(None);
        };
        if !row_independent(e) {
            return Err(semantic(format!(
                "{what} must be row-independent: only constants, parameters and functions of them, no variable, aggregate, pattern or subquery"
            )));
        }
        self.expr(e, &Scope::new(), false)?;
        let ctx = Context {
            vars: &self.vars,
            ..*self.ctx
        };
        let n = eval::limit(e, &ctx)?;
        Ok(Some(Expr::Literal(Value::Int(
            i64::try_from(n).expect("limit comes from an i64"),
        ))))
    }

    /// Replace each aggregate call with a hidden variable holding its result, and each
    /// grouping key with the column that holds it.
    fn extract_aggregates(
        &mut self,
        expr: Expr,
        aggs: &mut Vec<AggSpec>,
        grouping: &Grouping<'_>,
    ) -> Result<Expr, ExecError> {
        let scope = grouping.scope;
        if let Some(name) = grouping.key(&expr) {
            return Ok(Expr::Var(name));
        }
        if !grouping.locals.is_empty()
            && (matches!(&expr, Expr::CountStar)
                || matches!(&expr, Expr::Call { name, .. } if crate::ast::AGGREGATES.contains(&name.as_str())))
        {
            return Err(semantic(
                "an aggregate cannot be used inside the body of a list comprehension, a predicate over a list or reduce; use it as the list, or compute it in a WITH first",
            ));
        }
        Ok(match expr {
            Expr::CountStar => {
                let slot = self.hidden("agg");
                aggs.push(AggSpec {
                    func: "count".into(),
                    distinct: false,
                    arg: None,
                    fraction: None,
                    slot,
                    partial: None,
                });
                Expr::Var(self.slot_name(slot))
            }
            Expr::Call {
                name,
                distinct,
                mut args,
            } if crate::ast::AGGREGATES.contains(&name.as_str()) => {
                let percentile = name.starts_with("percentile");
                if args.len() != 1 + usize::from(percentile) {
                    return Err(semantic(format!("wrong number of arguments for {name}")));
                }
                let fraction = if percentile {
                    let p = args.pop().expect("checked arity");
                    let mut read = BTreeSet::new();
                    free_vars(&p, &mut read);
                    if !read.is_empty() {
                        return Err(ExecError::statement(
                            super::ARGUMENT,
                            format!("the second argument of {name} is one number between 0.0 and 1.0 for the whole group"),
                        ));
                    }
                    self.expr(&p, &Scope::new(), false)?;
                    Some(p)
                } else {
                    None
                };
                let arg = args.remove(0);
                if arg.has_aggregate() {
                    return Err(semantic("aggregates cannot be nested"));
                }
                if arg.any(&|e| matches!(e, Expr::Call { name, .. } if name == "rand")) {
                    return Err(semantic(format!(
                        "rand() cannot be used inside {name}(): compute it in a WITH first"
                    )));
                }
                self.expr(&arg, scope, false)?;
                let slot = self.hidden("agg");
                aggs.push(AggSpec {
                    func: name,
                    distinct,
                    arg: Some(arg),
                    fraction,
                    slot,
                    partial: None,
                });
                Expr::Var(self.slot_name(slot))
            }
            Expr::Subquery { .. } | Expr::Exists(..) => {
                let mut read = BTreeSet::new();
                free_vars(&expr, &mut read);
                let lost = |name: &&String| {
                    scope.contains_key(*name)
                        && !grouping.locals.contains(name)
                        && grouping.key(&Expr::Var((*name).clone())).as_ref() != Some(name)
                };
                if let Some(name) = read.iter().find(lost) {
                    return Err(semantic(format!(
                        "a subquery or pattern that reads {name} cannot be used next to an aggregate: compute it in a WITH first"
                    )));
                }
                expr
            }
            Expr::Var(name) if grouping.locals.contains(&name) => Expr::Var(name),
            Expr::Var(name) => {
                return Err(semantic(format!(
                    "{name} must be a grouping key to be used next to an aggregate"
                )));
            }
            Expr::Prop(base, key) if !base.has_aggregate() => {
                let missing = semantic(format!(
                    "{}.{key} must be a grouping key to be used next to an aggregate",
                    match &*base {
                        Expr::Var(name) => name,
                        _ => "expression",
                    }
                ));
                match self.extract_aggregates(*base, aggs, grouping) {
                    Ok(base) => Expr::Prop(Box::new(base), key),
                    Err(_) => return Err(missing),
                }
            }
            Expr::MapProjection { var, items } => {
                let Expr::Var(var) = self.extract_aggregates(Expr::Var(var), aggs, grouping)?
                else {
                    unreachable!("a variable stays a variable")
                };
                let items = items
                    .into_iter()
                    .map(|item| {
                        Ok(match item {
                            MapItem::Entry(name, e) => {
                                MapItem::Entry(name, self.extract_aggregates(e, aggs, grouping)?)
                            }
                            other => other,
                        })
                    })
                    .collect::<Result<_, ExecError>>()?;
                Expr::MapProjection { var, items }
            }
            // The list is computed once per group; the body then runs per element.
            Expr::ListComp {
                var,
                list,
                filter,
                map,
            } => {
                let list = Box::new(self.extract_aggregates(*list, aggs, grouping)?);
                let inner = grouping.with([&var]);
                let mut body = |e: Option<Box<Expr>>| -> Result<Option<Box<Expr>>, ExecError> {
                    e.map(|e| Ok(Box::new(self.extract_aggregates(*e, aggs, &inner)?)))
                        .transpose()
                };
                let (filter, map) = (body(filter)?, body(map)?);
                Expr::ListComp {
                    var,
                    list,
                    filter,
                    map,
                }
            }
            Expr::Quantifier {
                kind,
                var,
                list,
                predicate,
            } => {
                let list = Box::new(self.extract_aggregates(*list, aggs, grouping)?);
                let inner = grouping.with([&var]);
                let predicate = Box::new(self.extract_aggregates(*predicate, aggs, &inner)?);
                Expr::Quantifier {
                    kind,
                    var,
                    list,
                    predicate,
                }
            }
            Expr::Reduce {
                acc,
                init,
                var,
                list,
                expr,
            } => {
                let init = Box::new(self.extract_aggregates(*init, aggs, grouping)?);
                let list = Box::new(self.extract_aggregates(*list, aggs, grouping)?);
                let inner = grouping.with([&acc, &var]);
                let expr = Box::new(self.extract_aggregates(*expr, aggs, &inner)?);
                Expr::Reduce {
                    acc,
                    init,
                    var,
                    list,
                    expr,
                }
            }
            other => map_children(other, &mut |child| {
                self.extract_aggregates(child, aggs, grouping)
            })?,
        })
    }

    pub(super) fn slot_name(&self, slot: usize) -> String {
        self.vars
            .names
            .iter()
            .find(|(_, s)| **s == slot)
            .map(|(name, _)| name.clone())
            .expect("slot has a name")
    }

    pub(super) fn match_clause(
        &mut self,
        optional: bool,
        patterns: &[Pattern],
        where_: Option<&Expr>,
        scope: &mut Scope,
    ) -> Result<MatchPlan, ExecError> {
        let before = scope.clone();
        let mut rels = BTreeSet::new();
        // Bind every pattern variable into the scope first, checking kinds.
        for pattern in patterns {
            let declare =
                |name: &Option<String>, kind: Kind, scope: &mut Scope| -> Result<(), ExecError> {
                    if let Some(name) = name {
                        match scope.get(name) {
                            // A list of relationships may be bound to `[r*]`.
                            Some(Kind::Value) if kind == Kind::RelList => {}
                            Some(existing) if *existing != kind && *existing != Kind::Any => {
                                return Err(semantic(format!(
                                    "{name} is already bound as a different kind"
                                )));
                            }
                            Some(_) => {}
                            None => {
                                scope.insert(name.clone(), kind);
                            }
                        }
                    }
                    Ok(())
                };
            declare(&pattern.start.var, Kind::Node, scope)?;
            for (rel, node) in &pattern.hops {
                let kind = if rel.length.is_some() {
                    Kind::RelList
                } else {
                    Kind::Rel
                };
                declare(&rel.var, kind, scope)?;
                // One MATCH never uses a relationship twice: such a pattern has no rows, ever.
                if let Some(name) = rel.var.as_ref().filter(|name| !rels.insert(*name)) {
                    return Err(semantic(format!(
                        "relationship variable {name} is used twice in one MATCH"
                    )));
                }
                declare(&node.var, Kind::Node, scope)?;
            }
            if let Some(path) = &pattern.path {
                if scope.contains_key(path) {
                    return Err(semantic(format!("variable {path} is already bound")));
                }
                scope.insert(path.clone(), Kind::Path);
            }
        }
        let mut conjunct_list = vec![];
        if let Some(predicate) = where_ {
            self.predicate(predicate, scope)?;
            conjuncts(predicate.clone(), &mut conjunct_list);
        }
        // Filtering the one path found is not finding the shortest path that passes.
        for pattern in patterns {
            if pattern.shortest != Some(Shortest::One) {
                continue;
            }
            let found: BTreeSet<&String> = (pattern.path.iter())
                .chain(pattern.hops.iter().filter_map(|(rel, _)| rel.var.as_ref()))
                .collect();
            for conjunct in &conjunct_list {
                let mut read = BTreeSet::new();
                free_vars(conjunct, &mut read);
                if let Some(name) = read.iter().find(|name| found.contains(name)) {
                    return Err(unsupported(format!(
                        "WHERE on {name} in the MATCH of shortestPath; filter the path found with WITH {name} WHERE ..."
                    )));
                }
            }
        }
        let mut steps: Vec<Step> = vec![];
        let mut bound: BTreeSet<String> = before.keys().cloned().collect();
        let mut binds = vec![];
        let mut clause_rels: Vec<usize> = vec![];
        let mut left: Vec<&Pattern> = patterns.iter().collect();
        while !left.is_empty() {
            let known = Known {
                before: &before,
                bound: &bound,
                conjuncts: &conjunct_list,
            };
            let next = self.next_pattern(&left, &known);
            self.pattern_steps(
                left.remove(next),
                &before,
                &mut bound,
                &conjunct_list,
                &mut steps,
                &mut binds,
                &mut clause_rels,
            )?;
        }
        // Place each conjunct after the first step that binds all its variables.
        let mut pre = vec![];
        for conjunct in conjunct_list {
            let mut free = BTreeSet::new();
            free_vars(&conjunct, &mut free);
            let needed: Vec<usize> = free
                .iter()
                // A name out of scope is a pattern's or a subquery's own.
                .filter(|v| scope.contains_key(*v) && !before.contains_key(*v))
                .filter_map(|v| self.vars.slot(v))
                .collect();
            let position = steps.iter().position(|_| true).and_then(|_| {
                let mut seen = BTreeSet::new();
                for (index, step) in steps.iter().enumerate() {
                    for slot in step_binds(step) {
                        seen.insert(slot);
                    }
                    if needed.iter().all(|s| seen.contains(s)) {
                        return Some(index);
                    }
                }
                None
            });
            match position {
                _ if needed.is_empty() => pre.push(conjunct),
                Some(index) => {
                    // A pattern is dearer to judge than whether two known nodes are joined.
                    let joins = |step: &&Step| matches!(&step.kind, StepKind::Expand(e) if e.to.bound && e.length.is_none());
                    let later = match conjunct.reads_graph() && !self.as_written() {
                        true => steps[index + 1..].iter().take_while(joins).count(),
                        false => 0,
                    };
                    steps[index + later].filters.push(conjunct)
                }
                None => steps
                    .last_mut()
                    .expect("a pattern step")
                    .filters
                    .push(conjunct),
            }
        }
        for step in &mut steps {
            self.index_first(step);
        }
        let meeting = self.meeting(&steps, &before);
        self.look_ahead(&mut steps, meeting.is_some());
        self.onward(&mut steps);
        Ok(MatchPlan {
            optional,
            pre,
            steps,
            binds,
            meeting,
        })
    }

    /// Tells each hop which follow from its end. `met`: the last one is not looked up by both ends.
    fn look_ahead(&self, steps: &mut [Step], met: bool) {
        /// Of a variable length.
        const MOST: u32 = 8;
        let last = steps.len() - 1;
        for at in 0..last {
            let mut then = vec![];
            let mut from = match &steps[at].kind {
                StepKind::Expand(expand) if !expand.to.bound => expand.to.slot,
                _ => continue,
            };
            for (next, step) in steps.iter().enumerate().skip(at + 1).take(2) {
                let StepKind::Expand(expand) = &step.kind else {
                    break;
                };
                let looked_up = expand.to.bound || !matches!(expand.to.access, Access::Bound);
                if expand.from != from
                    || expand.rel_bound
                    || expand.no_matching_types
                    || looked_up && !(met && next == last)
                {
                    break;
                }
                // Each hop of a variable length goes on from the ends of the one before.
                let most = expand
                    .length
                    .map_or(1, |(_, max)| max.unwrap_or(MOST).min(MOST));
                then.extend((0..most).map(|_| (expand.direction, expand.types.clone())));
                let name = self.slot_name(expand.to.slot);
                let labels = |test: &Expr| super::order::any_label(test, &name).is_some();
                // Past a condition, fewer are read than would be ahead.
                if expand.length.is_some()
                    || !expand.to.props.is_empty()
                    || !expand.rel_props.is_empty()
                    || !step.filters.iter().all(labels)
                {
                    break;
                }
                from = expand.to.slot;
            }
            let Step { kind, filters } = &mut steps[at];
            if let StepKind::Expand(expand) = kind {
                expand
                    .passes
                    .set(filters.is_empty() && expand.to.props.is_empty());
                let props = expand.to.props.iter().chain(&expand.rel_props);
                let mut asked = props.map(|(_, value)| value).chain(&*filters);
                expand.plain = asked.all(|e| self.reads(e).is_some());
                expand.then = then;
            }
        }
    }

    fn meeting(&self, steps: &[Step], before: &Scope) -> Option<super::meet::Meeting> {
        if self.as_written() {
            return None;
        }
        let bound: BTreeSet<usize> = before.keys().filter_map(|v| self.vars.slot(v)).collect();
        super::meet::Meeting::of(steps, &|slot| bound.contains(&slot), &|e| self.reads(e))
    }

    fn onward(&self, steps: &mut [Step]) {
        if self.as_written() {
            return;
        }
        let named = |slot| !self.slot_name(slot).starts_with(' ');
        for at in 0..steps.len() {
            let onward = super::onward::Onward::of(steps, at, &|e| self.reads(e), &named);
            if let StepKind::Expand(expand) = &mut steps[at].kind {
                expand.onward = onward;
            }
        }
    }

    /// The slots `e` reads. `None`: it gives another answer each time, or takes a search of its
    /// own.
    fn reads(&self, e: &Expr) -> Option<Vec<usize>> {
        let fickle = |e: &Expr| matches!(e, Expr::Call { name, .. } if matches!(name.as_str(), "rand" | "randomuuid") || name.ends_with(".realtime"));
        let mut names = BTreeSet::new();
        free_vars(e, &mut names);
        let slots = names.iter().filter_map(|name| self.vars.slot(name));
        (!e.reads_graph() && !e.any(&fickle)).then(|| slots.collect())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn pattern_steps(
        &mut self,
        pattern: &Pattern,
        before: &Scope,
        bound: &mut BTreeSet<String>,
        conjunct_list: &[Expr],
        steps: &mut Vec<Step>,
        binds: &mut Vec<usize>,
        clause_rels: &mut Vec<usize>,
    ) -> Result<(), ExecError> {
        if let Some(shortest) = pattern.shortest {
            return self.shortest_steps(
                pattern,
                shortest == Shortest::All,
                before,
                bound,
                conjunct_list,
                steps,
                binds,
                clause_rels,
            );
        }
        let chain: Vec<&NodePat> = std::iter::once(&pattern.start)
            .chain(pattern.hops.iter().map(|(_, n)| n))
            .collect();
        for node in &chain {
            let mut names = BTreeSet::new();
            for (name, value) in &node.props {
                if !names.insert(name) {
                    return Err(semantic(format!("duplicate property {name}")));
                }
                self.expr(value, before, false).map_err(|e| match e {
                    ExecError::Semantic(m) if m.starts_with("unknown variable") => {
                        semantic(format!(
                            "{m}: pattern properties may only use variables bound before the MATCH"
                        ))
                    }
                    other => other,
                })?;
            }
        }
        let mut node_slots = vec![];
        for node in &chain {
            node_slots.push(match &node.var {
                Some(var) => self.vars.add(var),
                None => self.hidden("n"),
            });
        }
        let mut rel_slots = vec![];
        let mut types = vec![];
        for (rel, _) in &pattern.hops {
            rel_slots.push(match &rel.var {
                Some(var) => self.vars.add(var),
                None => self.hidden("r"),
            });
            let mut ids = vec![];
            for name in &rel.types {
                if let Some(ty) = self.ctx.catalog.edge_type(name) {
                    if !ids.contains(&ty.id) {
                        ids.push(ty.id);
                    }
                }
            }
            types.push(ids);
            for (_, value) in &rel.props {
                self.expr(value, before, false)?;
            }
        }
        let known = Known {
            before,
            bound,
            conjuncts: conjunct_list,
        };
        let (anchor, access) = self.anchor(pattern, &known);
        let is_bound = |node: &NodePat, bound: &BTreeSet<String>| {
            node.var.as_ref().is_some_and(|v| bound.contains(v))
        };
        let anchor_bound = is_bound(chain[anchor], bound);
        steps.push(Step {
            kind: StepKind::Anchor(NodeStep {
                slot: node_slots[anchor],
                bound: anchor_bound,
                labels: chain[anchor].labels.clone(),
                props: chain[anchor].props.clone(),
                access,
                prefetch: RowHint::default(),
                batch: RowHint::default(),
            }),
            filters: vec![],
        });
        if !anchor_bound {
            binds.push(node_slots[anchor]);
        }
        if let Some(var) = &chain[anchor].var {
            bound.insert(var.clone());
        }
        // Expand right, then left, from the anchor.
        let order: Vec<(usize, usize, bool)> = (anchor..pattern.hops.len())
            .map(|hop| (hop, hop + 1, false))
            .chain((0..anchor).rev().map(|hop| (hop, hop, true)))
            .collect();
        for (hop, target, reversed) in order {
            let (rel, _) = &pattern.hops[hop];
            let from = if reversed {
                node_slots[hop + 1]
            } else {
                node_slots[hop]
            };
            let direction = match (rel.direction, reversed) {
                (Direction::Both, _) => Direction::Both,
                (Direction::Out, false) | (Direction::In, true) => Direction::Out,
                _ => Direction::In,
            };
            let node = chain[target];
            let to_bound = is_bound(node, bound);
            // An end the row already names by its id is looked for among the relationships.
            let to_access = match self.access(node, bound, before, conjunct_list) {
                named @ Access::EntityEq(_) if !to_bound => named,
                _ => Access::Bound,
            };
            let rel_bound = rel.var.as_ref().is_some_and(|v| before.contains_key(v));
            steps.push(Step {
                kind: StepKind::Expand(Expand {
                    from,
                    rel: rel_slots[hop],
                    rel_bound,
                    types: types[hop].clone(),
                    no_matching_types: !rel.types.is_empty() && types[hop].is_empty(),
                    direction,
                    to: NodeStep {
                        slot: node_slots[target],
                        bound: to_bound,
                        labels: node.labels.clone(),
                        props: node.props.clone(),
                        access: to_access,
                        prefetch: RowHint::default(),
                        batch: RowHint::default(),
                    },
                    rel_props: rel.props.clone(),
                    length: rel.length,
                    reversed,
                    distinct_from: clause_rels.clone(),
                    counted: false,
                    nearest: false,
                    onward: None,
                    page: None,
                    then: vec![],
                    passes: RowHint::default(),
                    sifts: RowHint::default(),
                    rests: Rests::default(),
                    plain: false,
                    rows: RowHint::default(),
                }),
                filters: vec![],
            });
            clause_rels.push(rel_slots[hop]);
            if !rel_bound {
                binds.push(rel_slots[hop]);
            }
            if !to_bound {
                binds.push(node_slots[target]);
            }
            if let Some(var) = &node.var {
                bound.insert(var.clone());
            }
            if let Some(var) = &rel.var {
                bound.insert(var.clone());
            }
        }
        if let Some(path) = &pattern.path {
            let slot = self.vars.add(path);
            binds.push(slot);
            steps.push(Step {
                kind: StepKind::Path {
                    slot,
                    nodes: node_slots,
                    rels: rel_slots,
                },
                filters: vec![],
            });
            bound.insert(path.clone());
        }
        Ok(())
    }

    /// Puts what an index answers before the other conditions of `step`. Whether the index or a
    /// scan names the candidates depends on how much the graph holds, and the others must raise
    /// their errors for the same ones. Nothing else moves, but for the values of the pattern
    /// (`{k: 1 / x}`) that can fail, which join the conditions behind it.
    fn index_first(&self, step: &mut Step) {
        let property = |e: &Expr, of: usize| match e {
            Expr::Prop(base, name) if matches!(base.as_ref(), Expr::Var(v) if self.vars.slot(v) == Some(of)) => {
                Some(name.clone())
            }
            _ => None,
        };
        // Whether `test` is `field op value`, either way round, for an `(op, value)` of `asked`.
        let compares = |test: &Expr, of, asked: &dyn Fn(&str, CmpOp, &Expr) -> bool| {
            let Expr::Cmp(a, op, b) = test else {
                return false;
            };
            [(a, *op, b), (b, flip(*op), a)]
                .into_iter()
                .any(|(a, op, b)| property(a, of).is_some_and(|field| asked(&field, op, b)))
        };
        let can_fail = |(_, e): &(String, Expr)| {
            !matches!(e, Expr::Param(_) | Expr::Literal(_) | Expr::Var(_))
        };
        let behind = |props: &mut Vec<(String, Expr)>, of: usize| -> Vec<Expr> {
            let (behind, stay) = std::mem::take(props).into_iter().partition(can_fail);
            *props = stay;
            let behind: Vec<(String, Expr)> = behind;
            let of = Box::new(Expr::Var(self.slot_name(of)));
            let equal = |(field, value)| {
                Expr::Cmp(
                    Box::new(Expr::Prop(of.clone(), field)),
                    CmpOp::Eq,
                    Box::new(value),
                )
            };
            behind.into_iter().map(equal).collect()
        };
        let filters = &mut step.filters;
        match &mut step.kind {
            StepKind::Anchor(node) => {
                let slot = node.slot;
                if let Access::IndexEq(field, value) = &node.access {
                    let asked = |(f, v): &(String, Expr)| f == field && v == value;
                    if node.props.iter().any(asked) {
                        node.props.sort_by_key(|prop| !asked(prop));
                        return;
                    }
                }
                let bound = |b: &Option<(Expr, bool)>, op: CmpOp, value: &Expr| {
                    let inclusive = matches!(op, CmpOp::Ge | CmpOp::Le);
                    b.as_ref().is_some_and(|b| *b == (value.clone(), inclusive))
                };
                let access = &node.access;
                let asked = |test: &Expr| match (access, test) {
                    (Access::IndexEq(field, value), _) => compares(test, slot, &|f, op, v| {
                        f == field && op == CmpOp::Eq && v == value
                    }),
                    (
                        Access::IndexRange {
                            field,
                            lower,
                            upper,
                        },
                        _,
                    ) => compares(test, slot, &|f, op, v| {
                        f == field
                            && match op {
                                CmpOp::Gt | CmpOp::Ge => bound(lower, op, v),
                                CmpOp::Lt | CmpOp::Le => bound(upper, op, v),
                                _ => false,
                            }
                    }),
                    (Access::IndexIn(field, list), Expr::In(a, b)) => {
                        property(a, slot).as_ref() == Some(field) && **b == *list
                    }
                    (Access::IndexHas(field, value), Expr::In(a, b)) => {
                        property(b, slot).as_ref() == Some(field) && **a == *value
                    }
                    (Access::IndexPrefix(field, text), Expr::Text(a, TextOp::StartsWith, b)) => {
                        property(a, slot).as_ref() == Some(field) && **b == *text
                    }
                    _ => false,
                };
                if !filters.iter().any(asked) {
                    return;
                }
                filters.sort_by_key(|test| !asked(test));
                let first = filters.iter().take_while(|test| asked(test)).count();
                filters.splice(first..first, behind(&mut node.props, slot));
            }
            // A relationship index is asked for a constant (`run::scan_relationship_index`).
            StepKind::Expand(expand) if expand.length.is_none() && !expand.rel_bound => {
                let constant = |e: &Expr| matches!(e, Expr::Param(_) | Expr::Literal(_));
                let rel = expand.rel;
                let asked =
                    |test: &Expr| compares(test, rel, &|_, op, v| op != CmpOp::Ne && constant(v));
                let first = filters.iter().filter(|test| asked(test)).count();
                if first == 0 && !expand.rel_props.iter().any(|(_, v)| constant(v)) {
                    return;
                }
                filters.sort_by_key(|test| !asked(test));
                let mut moved = behind(&mut expand.to.props, expand.to.slot);
                moved.extend(behind(&mut expand.rel_props, rel));
                filters.splice(first..first, moved);
            }
            _ => {}
        }
    }

    /// The best index or id access for one node pattern given the conjuncts.
    pub(super) fn access(
        &self,
        node: &NodePat,
        bound: &BTreeSet<String>,
        before: &Scope,
        conjunct_list: &[Expr],
    ) -> Access {
        if node
            .labels
            .iter()
            .any(|label| self.ctx.catalog.node_type(label).is_none())
        {
            return Access::Empty;
        }
        if node.var.as_ref().is_some_and(|v| bound.contains(v)) {
            return Access::Bound;
        }
        let ty = match node.labels.as_slice() {
            [label] => self.ctx.catalog.node_type(label),
            _ => None,
        };
        let indexed = |field: &str| ty.is_some_and(|ty| ty.index_online(field));
        // Every label is keyed by entity id: with no one label named (`(n)`, `(n:A|B)`, whose
        // labels are a filter) the key is looked up in each.
        let keyed = ty.is_some() || node.labels.is_empty();
        let var = node.var.as_deref();
        // Values usable for lookups may only depend on earlier rows.
        let usable = |e: &Expr| {
            let mut free = BTreeSet::new();
            free_vars(e, &mut free);
            free.iter().all(|v| before.contains_key(v)) && !e.has_aggregate()
        };
        let is_prop = |e: &Expr| -> Option<String> {
            match e {
                Expr::Prop(base, field) if matches!(base.as_ref(), Expr::Var(name) if Some(name.as_str()) == var) => {
                    Some(field.clone())
                }
                _ => None,
            }
        };
        let is_id = |e: &Expr| {
            matches!(e, Expr::Call { name, args, .. }
            if (name == "id" || name == "elementid") && args.len() == 1 && matches!(&args[0], Expr::Var(n) if Some(n.as_str()) == var))
        };
        let mut best = Access::Scan;
        let consider = |candidate: Access, best: &mut Access| {
            if candidate.score() < best.score() {
                *best = candidate;
            }
        };
        let mut ranges: BTreeMap<String, RangeBounds> = BTreeMap::new();
        for (field, value) in &node.props {
            if !usable(value) {
                continue;
            }
            if field == "entity_id" && keyed {
                consider(Access::EntityEq(value.clone()), &mut best);
            } else if indexed(field) {
                consider(Access::IndexEq(field.clone(), value.clone()), &mut best);
            }
        }
        if var.is_some() {
            for conjunct in conjunct_list {
                match conjunct {
                    Expr::Cmp(a, op, b) => {
                        for (left, right, op) in [(a, b, *op), (b, a, flip(*op))] {
                            if !usable(right) {
                                continue;
                            }
                            if op == CmpOp::Eq && is_id(left) {
                                consider(
                                    Access::NodeId(Expr::Call {
                                        name: match left.as_ref() {
                                            Expr::Call { name, .. } => name.clone(),
                                            _ => unreachable!(),
                                        },
                                        distinct: false,
                                        args: vec![(**right).clone()],
                                    }),
                                    &mut best,
                                );
                                continue;
                            }
                            let Some(field) = is_prop(left) else { continue };
                            match op {
                                CmpOp::Eq if field == "entity_id" && keyed => {
                                    consider(Access::EntityEq((**right).clone()), &mut best)
                                }
                                CmpOp::Eq if indexed(&field) => {
                                    consider(Access::IndexEq(field, (**right).clone()), &mut best)
                                }
                                CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le
                                    if (field == "entity_id" && ty.is_some())
                                        || indexed(&field) =>
                                {
                                    let entry = ranges.entry(field).or_default();
                                    let bound =
                                        ((**right).clone(), matches!(op, CmpOp::Ge | CmpOp::Le));
                                    if matches!(op, CmpOp::Gt | CmpOp::Ge) {
                                        entry.0.get_or_insert(bound);
                                    } else {
                                        entry.1.get_or_insert(bound);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Expr::In(a, list) if usable(list) => {
                        if let Some(field) = is_prop(a) {
                            if field == "entity_id" && keyed {
                                consider(Access::EntityIn((**list).clone()), &mut best);
                            } else if indexed(&field) {
                                consider(Access::IndexIn(field, (**list).clone()), &mut best);
                            }
                        }
                    }
                    Expr::In(value, list) if usable(value) => {
                        if let Some(field) = is_prop(list).filter(|field| {
                            indexed(field) && ty.is_some_and(|ty| ty.index_extended(field))
                        }) {
                            consider(Access::IndexHas(field, (**value).clone()), &mut best);
                        }
                    }
                    Expr::Text(a, TextOp::StartsWith, prefix) if usable(prefix) => {
                        if let Some(field) = is_prop(a) {
                            if field == "entity_id" && ty.is_some() {
                                consider(
                                    Access::EntityRange {
                                        lower: None,
                                        upper: None,
                                        prefix: Some((**prefix).clone()),
                                    },
                                    &mut best,
                                );
                            } else if indexed(&field) {
                                consider(Access::IndexPrefix(field, (**prefix).clone()), &mut best);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        for (field, (lower, upper)) in ranges {
            if field == "entity_id" {
                consider(
                    Access::EntityRange {
                        lower,
                        upper,
                        prefix: None,
                    },
                    &mut best,
                );
            } else {
                consider(
                    Access::IndexRange {
                        field,
                        lower,
                        upper,
                    },
                    &mut best,
                );
            }
        }
        best
    }
}

/// Lower and upper bound expressions (and whether each is inclusive).
type RangeBounds = (Option<(Expr, bool)>, Option<(Expr, bool)>);

/// `MERGE (n:L {entity_id: ..}) SET n.a = x, ...` where no value reads `n`:
/// fold the assignments into the MERGE so each row is one node write.
fn fuse_set_into_merge(ops: &mut [Op], items: &[SetPlan], vars: &Vars) -> bool {
    let Some(Op::Merge { pattern, .. }) = ops.last_mut() else {
        return false;
    };
    let [node] = pattern.nodes.as_mut_slice() else {
        return false;
    };
    if node.bound || !pattern.rels.is_empty() || !node.props.iter().any(|(k, _)| k == "entity_id") {
        return false;
    }
    let reads_node = |e: &Expr| {
        let mut free = BTreeSet::new();
        free_vars(e, &mut free);
        free.iter().any(|v| vars.slot(v) == Some(node.slot))
            || matches!(e, Expr::Exists(..))
            || e.has_subquery()
    };
    let fusible = items.iter().all(|item| {
        matches!(item, SetPlan::Prop { slot, prop, value } if *slot == node.slot && prop != "entity_id" && !reads_node(value))
    });
    if !fusible {
        return false;
    }
    for item in items {
        if let SetPlan::Prop { prop, value, .. } = item {
            node.props.retain(|(k, _)| k != prop);
            node.props.push((prop.clone(), value.clone()));
        }
    }
    true
}

fn flip(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::Le => CmpOp::Ge,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::Ge => CmpOp::Le,
        other => other,
    }
}

fn pattern_names(e: &Expr) -> Vec<String> {
    let mut out = vec![];
    fn walk(e: &Expr, out: &mut Vec<String>) {
        if let Expr::Exists(pattern, _) = e {
            pattern_vars(pattern, out);
        }
        for child in e.children() {
            walk(child, out);
        }
    }
    walk(e, &mut out);
    out
}

fn repeated_in_pattern(e: &Expr, name: &str) -> bool {
    let twice = matches!(e, Expr::Exists(pattern, _) if {
        let mut names = vec![];
        pattern_vars(pattern, &mut names);
        names.iter().filter(|n| *n == name).count() > 1
    });
    twice || e.children().iter().any(|c| repeated_in_pattern(c, name))
}

pub(super) fn step_binds(step: &Step) -> Vec<usize> {
    match &step.kind {
        StepKind::Anchor(node) => vec![node.slot],
        StepKind::Expand(expand) => vec![expand.rel, expand.to.slot],
        StepKind::Path { slot, .. } => vec![*slot],
        StepKind::Shortest(step) => std::iter::once(step.rel).chain(step.path).collect(),
    }
}

/// Whether `e` uses only constants, parameters and functions of them.
pub(super) fn row_independent(e: &Expr) -> bool {
    let mut free = BTreeSet::new();
    free_vars(e, &mut free);
    free.is_empty() && !e.reads_graph() && !e.has_aggregate()
}

/// `expr` with each part that a column holds replaced by that column.
fn name_columns(expr: Expr, grouping: &Grouping<'_>) -> Result<Expr, ExecError> {
    match grouping.key(&expr) {
        Some(name) => Ok(Expr::Var(name)),
        None => map_children(expr, &mut |child| name_columns(child, grouping)),
    }
}

/// What an expression next to an aggregate may read: the grouping keys and its own loop
/// variables.
struct Grouping<'a> {
    items: &'a [ReturnItem],
    scope: &'a Scope,
    locals: Vec<String>,
    /// ORDER BY, where the names of the columns can be read too.
    projected: bool,
}

impl<'a> Grouping<'a> {
    fn new(items: &'a [ReturnItem], scope: &'a Scope) -> Self {
        Self {
            items,
            scope,
            locals: vec![],
            projected: false,
        }
    }
    fn with<const N: usize>(&self, names: [&String; N]) -> Self {
        let mut locals = self.locals.clone();
        locals.extend(names.into_iter().cloned());
        Self { locals, ..*self }
    }
    /// The column holding `expr`, when it is a grouping key and no loop variable hides it.
    fn key(&self, expr: &Expr) -> Option<String> {
        let mut free = BTreeSet::new();
        free_vars(expr, &mut free);
        if free.is_empty() || free.iter().any(|name| self.locals.contains(name)) {
            return None;
        }
        if let Expr::Var(name) = expr {
            if self.projected && self.items.iter().any(|item| item.name() == name) {
                return Some(name.clone());
            }
        }
        self.items
            .iter()
            .find(|item| item.expr == *expr && !item.expr.has_aggregate())
            .map(|item| item.name().to_string())
            .filter(|name| !self.locals.contains(name))
    }
}

/// Rebuild an expression with each direct child transformed. List scopes and map projections
/// are left alone: their callers handle the names those bind.
fn map_children(
    expr: Expr,
    f: &mut dyn FnMut(Expr) -> Result<Expr, ExecError>,
) -> Result<Expr, ExecError> {
    let mut b = |e: Box<Expr>| -> Result<Box<Expr>, ExecError> { Ok(Box::new(f(*e)?)) };
    Ok(match expr {
        Expr::Prop(e, k) => Expr::Prop(b(e)?, k),
        Expr::Neg(e) => Expr::Neg(b(e)?),
        Expr::Not(e) => Expr::Not(b(e)?),
        Expr::IsNull(e, n) => Expr::IsNull(b(e)?, n),
        Expr::HasLabels(e, l) => Expr::HasLabels(b(e)?, l),
        Expr::Cmp(x, op, y) => Expr::Cmp(b(x)?, op, b(y)?),
        Expr::Chain(x, rest) => Expr::Chain(
            b(x)?,
            rest.into_iter()
                .map(|(op, e)| Ok((op, *b(Box::new(e))?)))
                .collect::<Result<_, ExecError>>()?,
        ),
        Expr::Arith(x, op, y) => Expr::Arith(b(x)?, op, b(y)?),
        Expr::Text(x, op, y) => Expr::Text(b(x)?, op, b(y)?),
        Expr::In(x, y) => Expr::In(b(x)?, b(y)?),
        Expr::And(x, y) => Expr::And(b(x)?, b(y)?),
        Expr::Or(x, y) => Expr::Or(b(x)?, b(y)?),
        Expr::Xor(x, y) => Expr::Xor(b(x)?, b(y)?),
        Expr::Index(x, y) => Expr::Index(b(x)?, b(y)?),
        Expr::Slice(x, y, z) => Expr::Slice(
            b(x)?,
            y.map(&mut b).transpose()?,
            z.map(&mut b).transpose()?,
        ),
        Expr::Call {
            name,
            distinct,
            args,
        } => Expr::Call {
            name,
            distinct,
            args: args.into_iter().map(&mut *f).collect::<Result<_, _>>()?,
        },
        Expr::List(items) => Expr::List(items.into_iter().map(&mut *f).collect::<Result<_, _>>()?),
        Expr::Map(items) => Expr::Map(
            items
                .into_iter()
                .map(|(k, v)| Ok((k, f(v)?)))
                .collect::<Result<_, ExecError>>()?,
        ),
        Expr::Case {
            operand,
            whens,
            otherwise,
        } => Expr::Case {
            operand: operand.map(&mut b).transpose()?,
            whens: whens
                .into_iter()
                .map(|(w, t)| Ok((*b(Box::new(w))?, *b(Box::new(t))?)))
                .collect::<Result<_, ExecError>>()?,
            otherwise: otherwise.map(&mut b).transpose()?,
        },
        other => other,
    })
}

#[cfg(test)]
mod tests {
    use super::Vars;

    #[test]
    fn a_name_keeps_its_slot_among_few_and_many() {
        let mut vars = Vars::default();
        for n in 0..40 {
            assert_eq!(vars.slot(&format!("v{n}")), None);
            assert_eq!(vars.add(&format!("v{n}")), n);
            assert_eq!(vars.add("v0"), 0);
        }
        assert!((0..40).all(|n| vars.slot(&format!("v{n}")) == Some(n)));
        assert_eq!(vars.len(), 40);
    }
}
