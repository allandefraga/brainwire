//! Hybrid graphs, M1 (docs/design/2026-12-04-hybrid-graphs.md): labels and relationship types
//! of one attached virtual graph inside a stored graph's queries.
//!
//! The planner splits each `MATCH` into stored patterns (planned as today) and one virtual
//! island, which becomes an [`Op::Remote`]: a fragment the attachment runs as SQL. An island
//! reaches the stored side through at most two links: the first link's stored endpoint is the
//! boundary, a second one's (stored, virtual, stored) is probed by key per fragment row. Two
//! links of two attached graphs (virtual, stored, virtual) cut the `MATCH` at the stored node.
//! A bind join sends the boundary keys of buffered rows in batches; a virtual anchor runs the
//! fragment first and probes the stored primary key per row. Virtual nodes and relationships
//! live in a per-RUN arena: `NodeId`s of partition 511 and relationships of type
//! [`VIRTUAL_EDGE`], which never reach the store.
use super::eval::predicate;
use super::plan::*;
use super::run::{stream, Emit, Flow, Row};
use super::val::Val;
use super::*;
use brainwire_core::ids::{EdgeId, EdgeTypeId, TypeId};
use brainwire_store::graph as store;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Virtual node ids use the partition virtual graphs use; stored nodes use partition 0.
pub(super) const PARTITION: u16 = 511;
/// The edge type of every virtual or link relationship value.
const VIRTUAL_EDGE: EdgeTypeId = EdgeTypeId(u16::MAX);
/// The first batch of a bind join is small, so a `LIMIT` does not pay for a large one.
pub const FIRST_BATCH: usize = 64;
/// Later batches; the attachment loads more than [`FIRST_BATCH`] keys into a key table.
pub const BATCH: usize = 65_536;

/// The kind of a mapped property's source column, as the attached graph describes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Number,
    Text,
    Boolean,
    /// Lists, unknown or undescribed columns, and names that are not mapped properties.
    Other,
}

/// What backs a relationship type of the attached graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachedType {
    /// An edge between two virtual labels.
    Virtual,
    /// A link: rows of a virtual table, one endpoint a stored label.
    Link {
        stored_label: String,
        virtual_label: String,
        /// The stored label is the relationship's source.
        stored_is_source: bool,
        /// The stored end's property the link's column matches (indexed); `None`: `entity_id`.
        stored_key: Option<String>,
    },
}

/// A deadline the fragment's watchdog thread reads while the query thread moves it: time a lazy
/// RUN spends waiting for its consumer does not count against it.
#[derive(Clone, Default)]
pub struct SharedDeadline(Option<(Instant, Arc<AtomicU64>)>);

impl SharedDeadline {
    pub fn new(deadline: Option<Instant>) -> Self {
        let base = Instant::now();
        Self(deadline.map(|d| (base, Arc::new(AtomicU64::new(nanos(d, base))))))
    }
    pub fn get(&self) -> Option<Instant> {
        let (base, n) = self.0.as_ref()?;
        base.checked_add(Duration::from_nanos(n.load(Ordering::Acquire)))
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    fn set(&self, deadline: Option<Instant>) {
        if let (Some((base, n)), Some(d)) = (&self.0, deadline) {
            n.store(nanos(d, *base), Ordering::Release);
        }
    }
    /// No deadline until the next [`SharedDeadline::set`].
    fn pause(&self) {
        if let Some((_, n)) = &self.0 {
            n.store(u64::MAX, Ordering::Release);
        }
    }
}

/// Runs `emit` with the fragment's watchdog paused, then gives it the query's deadline again:
/// a lazy RUN's `emit` can wait for the client's PULL (not counted, as for stored results),
/// and the query thread checks its own deadline meanwhile.
fn paused<T>(control: &FragmentControl<'_>, ctx: &Context<'_, '_>, emit: impl FnOnce() -> T) -> T {
    control.deadline.pause();
    let result = emit();
    control.deadline.set(ctx.budget.deadline());
    result
}

fn nanos(deadline: Instant, base: Instant) -> u64 {
    u64::try_from(deadline.saturating_duration_since(base).as_nanos()).unwrap_or(u64::MAX)
}

/// Deadline and cancellation a fragment observes (the attachment interrupts DuckDB on either),
/// and the query budget its rows are charged to.
pub struct FragmentControl<'a> {
    pub deadline: SharedDeadline,
    pub cancel: Option<Arc<AtomicBool>>,
    /// Bytes a row needs while it is converted.
    pub charge: &'a dyn Fn(usize) -> Result<(), ExecError>,
    /// Bytes kept until the fragment ends (the attachment's per-entity id table).
    pub keep: &'a dyn Fn(usize) -> Result<(), ExecError>,
    /// A lease for bytes held until it drops (a warehouse scan's temp table), counted against the
    /// query's memory allowance and pool.
    pub lease: &'a dyn Fn(usize) -> Result<QueryOutputLease, ExecError>,
}

/// Per label or relationship type a fragment reads: the properties its rows must carry (design
/// rule 7, projection). A name that is absent carries every mapped property.
pub type Kept = BTreeMap<String, BTreeSet<String>>;

/// Per variable name, the properties a query reads from it (`None`: the value is used whole).
/// A name that is absent is never read beyond its identity (counted, labelled, identified).
#[derive(Debug, Default)]
pub struct Needs {
    names: BTreeMap<String, Option<BTreeSet<String>>>,
    /// `RETURN *` or `WITH *`: every variable is used whole.
    all: bool,
}

impl Needs {
    /// `None`: whole; `Some(set)`: only these properties.
    fn of(&self, var: &str) -> Option<BTreeSet<String>> {
        if self.all {
            return None;
        }
        match self.names.get(var) {
            Some(set) => set.clone(),
            None => Some(BTreeSet::new()),
        }
    }
}

/// Whether `query`, or a subquery of it, has a `RETURN *` or `WITH *`.
fn stars(query: &Query) -> bool {
    fn nested(e: &Expr) -> bool {
        matches!(e, Expr::Subquery { query, .. } if stars(query))
            || children(e).into_iter().any(nested)
    }
    query.all_clauses().any(|c| match c {
        Clause::With(p) | Clause::Return(p) => p.star,
        Clause::Subquery { query, .. } => stars(query),
        _ => false,
    }) || query_exprs(query).into_iter().any(nested)
}

/// What every expression of `query` reads from each variable.
pub fn needs(query: &Query) -> Needs {
    fn walk(e: &Expr, out: &mut Needs) {
        match e {
            Expr::Prop(base, p) => {
                if let Expr::Var(v) = base.as_ref() {
                    let entry = out.names.entry(v.clone());
                    if let Some(set) = entry.or_insert_with(|| Some(BTreeSet::new())) {
                        set.insert(p.clone());
                    }
                    return;
                }
            }
            Expr::HasLabels(base, _) if matches!(base.as_ref(), Expr::Var(_)) => return,
            Expr::Call { name, args, .. }
                if matches!(
                    name.as_str(),
                    "count" | "labels" | "elementid" | "id" | "type"
                ) && matches!(args.as_slice(), [Expr::Var(_)]) =>
            {
                return
            }
            Expr::Var(v) | Expr::MapProjection { var: v, .. } => {
                out.names.insert(v.clone(), None);
            }
            // A node reached through a relationship or a path has no variable of its own.
            Expr::Call { name, .. }
                if matches!(
                    name.as_str(),
                    "startnode" | "endnode" | "nodes" | "relationships"
                ) =>
            {
                out.all = true;
            }
            _ => {}
        }
        for c in children(e) {
            walk(c, out);
        }
    }
    let mut out = Needs::default();
    for e in query_exprs(query) {
        walk(e, &mut out);
    }
    out.all |= stars(query);
    out
}

/// One fragment as `EXPLAIN` shows it.
pub struct FragmentExplain {
    pub source: String,
    pub snapshot: Option<u64>,
    pub sql: String,
}

/// What `db.schema()` reports of an attached graph.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AttachedSchema {
    /// The source kind (`files`, `unity`, `redshift`, ...).
    pub source: String,
    /// Each label and its properties (`entity_id` is implied).
    pub nodes: Vec<(String, Vec<String>)>,
    /// Each relationship type or link (by the name queries use), its source and target labels
    /// and its properties.
    pub relationships: Vec<(String, String, String, Vec<String>)>,
}

/// The attached virtual graphs of a stored graph, as the executor sees them, numbered from 0.
/// The implementation pins each source the first time a fragment runs on it and keeps it until
/// the transaction ends.
pub trait Attachments: Send {
    /// The first attached graph's name.
    fn graph(&self) -> &str;
    /// How many graphs are attached.
    fn graphs(&self) -> usize {
        1
    }
    /// The name of attached graph `graph`.
    fn graph_name(&self, graph: usize) -> &str {
        let _ = graph;
        self.graph()
    }
    /// The attached graph a label, relationship type or link belongs to.
    fn owner(&self, name: &str) -> Option<usize> {
        (self.has_label(name) || self.rel_type(name).is_some()).then_some(0)
    }
    /// Every link type, over all attached graphs.
    fn link_types(&self) -> Vec<String> {
        vec![]
    }
    /// Shared link types (a type several links, or stored relationships, have) to the
    /// internal names of their links. A read-only query naming one reads all of them and the
    /// stored type; its relationships report the shared type.
    fn shared_types(&self) -> BTreeMap<String, Vec<String>> {
        BTreeMap::new()
    }
    /// The relationship types between two virtual labels of attached graph `graph` (not its
    /// links): what an untyped hop inside that graph ranges over.
    fn virtual_types(&self, graph: usize) -> Vec<String> {
        let _ = graph;
        vec![]
    }
    /// The attached names are unknown (the definition or a mapping did not load): an
    /// unlabeled or untyped pattern could reach anything, so it fails like the attachment.
    fn names_unknown(&self) -> bool {
        false
    }
    /// Whether the reader may read attached graph `graph`: unlabeled and untyped patterns
    /// range only over the graphs it may read.
    fn readable(&self, graph: usize) -> bool {
        let _ = graph;
        true
    }
    /// The labels of attached graph `graph`.
    fn labels(&self, graph: usize) -> Vec<String> {
        let _ = graph;
        vec![]
    }
    /// The schema of attached graph `graph` (`None`: not known).
    fn schema(&self, graph: usize) -> Option<AttachedSchema> {
        let _ = graph;
        None
    }
    /// [`Attachments::check`] for one attached graph.
    fn check_graph(&mut self, graph: usize) -> Result<(), ExecError> {
        let _ = graph;
        self.check()
    }
    /// Whether `label` is a label of the attached graph.
    fn has_label(&self, label: &str) -> bool;
    /// A relationship type of the attached graph or one of its links.
    fn rel_type(&self, rel_type: &str) -> Option<AttachedType>;
    /// Runs `query` (one `MATCH` and a `RETURN`) on the attached graph. When `boundary` names
    /// a node variable of a stored label, the first returned column is its `entity_id`, and
    /// `keys` (if given) restricts it. Nodes and relationships carry the properties
    /// `projection` keeps. Each row goes to `row` until it returns `false`.
    #[allow(clippy::too_many_arguments)]
    fn fragment(
        &mut self,
        graph: usize,
        query: &Query,
        params: &BTreeMap<String, Value>,
        boundary: Option<&str>,
        keys: Option<&[String]>,
        projection: &Kept,
        control: &FragmentControl<'_>,
        row: &mut dyn FnMut(Vec<Out>) -> Result<bool, ExecError>,
    ) -> Result<(), ExecError>;
    /// A query that reads only the attached graph, run whole by its own translator (rule 5):
    /// `fields` gets its columns before the source is read (`false` reads nothing), then each
    /// row goes to `row` until it returns `false`.
    fn whole(
        &mut self,
        query: &Query,
        params: &BTreeMap<String, Value>,
        control: &FragmentControl<'_>,
        fields: &mut dyn FnMut(&[String]) -> bool,
        row: &mut dyn FnMut(Vec<Out>) -> Result<bool, ExecError>,
    ) -> Result<(), ExecError>;
    /// Pins the source (when not pinned yet) or says why it cannot be read: called before a
    /// plan with remote operators runs, so a query reading the attached graph fails even when
    /// no fragment would run (a bind join without keys).
    fn check(&mut self) -> Result<(), ExecError>;
    /// A name the stored catalog took after attach: it counts as attached (so a query naming
    /// it fails) instead of letting the stored side win.
    fn clashes(&self, _name: &str) -> bool {
        false
    }
    /// Attached graph `graph` aggregates a whole fragment at its source (a warehouse): a bind
    /// join's partial aggregates over every node of a label run better as one grouped fragment
    /// probed per key than as key batches.
    fn aggregates_whole(&self, graph: usize) -> bool {
        let _ = graph;
        false
    }
    /// The kind of property `property` of label or type `name`: aggregates whose result
    /// depends on it (`sum`, `avg`, `min`, `max`) are pushed only over the kinds where SQL
    /// and the row path agree.
    fn column_kind(&self, _name: &str, _property: &str) -> ColumnKind {
        ColumnKind::Other
    }
    /// The SQL of a fragment, without running it.
    fn explain(
        &mut self,
        graph: usize,
        query: &Query,
        params: &BTreeMap<String, Value>,
        boundary: Option<&str>,
        keyed: bool,
        projection: &Kept,
    ) -> Result<FragmentExplain, ExecError>;
}

/// `NotSupported` for a construct M1 refuses on a hybrid graph.
pub fn unsupported(construct: impl std::fmt::Display) -> ExecError {
    ExecError::External {
        code: "Neo.ClientError.Statement.NotSupported",
        message: format!("unsupported on a hybrid graph: {construct}"),
    }
}

// ---- per-RUN state -------------------------------------------------------------------------

struct VNode {
    label: String,
    element_id: String,
    props: BTreeMap<String, Value>,
}

struct VRel {
    rel_type: String,
    element_id: String,
    props: BTreeMap<String, Value>,
    start: NodeId,
    end: NodeId,
}

#[derive(Default)]
struct Arena {
    nodes: Vec<VNode>,
    node_ids: HashMap<String, NodeId>,
    rels: Vec<VRel>,
    rel_ids: HashMap<String, u64>,
    /// Entries whose properties were set since the last [`Run::strip`].
    touched: Vec<(bool, usize)>,
}

/// Rows a bind join holds until its batch is full or its input ends.
#[derive(Default)]
struct Buffer {
    /// Each buffered row with its boundary key.
    rows: Vec<(Row, Option<String>)>,
    keys: Vec<String>,
    seen: HashSet<String>,
    batches: usize,
    /// What the rows and keys retain, given back after the batch.
    bytes: usize,
}

/// What one RUN of a query with attached labels holds besides the stored executor's state.
pub(super) struct Run {
    attach: RefCell<Box<dyn Attachments>>,
    arena: RefCell<Arena>,
    buffers: RefCell<HashMap<usize, Buffer>>,
    /// A lazy RUN with one remote operator: once a fragment row's results have left the
    /// pipeline nothing holds its virtual values, so their properties are dropped (identity
    /// stays, as a virtual graph's interner keeps it) and memory follows the page.
    strip: std::cell::Cell<bool>,
    /// Internal link name to the shared type it reports ([`Attachments::shared_types`]).
    public: HashMap<String, String>,
}

impl Run {
    pub(super) fn new(attach: Box<dyn Attachments>) -> Self {
        let public = attach
            .shared_types()
            .into_iter()
            .flat_map(|(p, names)| names.into_iter().map(move |n| (n, p.clone())))
            .collect();
        Self {
            public,
            attach: RefCell::new(attach),
            arena: RefCell::default(),
            buffers: RefCell::default(),
            strip: std::cell::Cell::new(false),
        }
    }
    /// Lazy output of `ops`: strip arena properties after each fragment row when no remote
    /// operator feeds another (which could hold its values). Sibling branches of an
    /// alternative (`MATCH (n)`, one per label) never feed each other.
    pub(super) fn set_lazy(&self, ops: &[Op]) {
        self.strip.set(!remotes(ops).is_empty() && !chained(ops));
    }
    fn strip(&self, ctx: &Context<'_, '_>) {
        if !self.strip.get() {
            return;
        }
        let mut arena = self.arena.borrow_mut();
        let arena = &mut *arena;
        let mut bytes = 0;
        for (node, i) in arena.touched.drain(..) {
            let props = if node {
                &mut arena.nodes[i].props
            } else {
                &mut arena.rels[i].props
            };
            bytes += budget::map_bytes(props);
            *props = BTreeMap::new();
        }
        ctx.budget.release(bytes);
    }
    pub(super) fn into_inner(self) -> Box<dyn Attachments> {
        self.attach.into_inner()
    }
    pub(super) fn has_label(&self, label: &str) -> bool {
        self.attach.borrow().has_label(label)
    }
    pub(super) fn rel_type(&self, rel_type: &str) -> Option<AttachedType> {
        self.attach.borrow().rel_type(rel_type)
    }
    pub(super) fn clashes(&self, name: &str) -> bool {
        self.attach.borrow().clashes(name)
    }
    /// Pins (or checks) each attached graph in `graphs`.
    pub(super) fn check(&self, graphs: &BTreeSet<usize>) -> Result<(), ExecError> {
        let mut attach = self.attach.borrow_mut();
        for g in graphs {
            attach.check_graph(*g)?;
        }
        Ok(())
    }
    fn column_kind(&self, name: &str, property: &str) -> ColumnKind {
        self.attach.borrow().column_kind(name, property)
    }
    fn aggregates_whole(&self, graph: usize) -> bool {
        self.attach.borrow().aggregates_whole(graph)
    }
    pub(super) fn graph_name(&self, graph: usize) -> String {
        self.attach.borrow().graph_name(graph).to_string()
    }
    pub(super) fn graphs(&self) -> usize {
        self.attach.borrow().graphs()
    }
    pub(super) fn owner(&self, name: &str) -> Option<usize> {
        self.attach.borrow().owner(name)
    }
    fn link_types(&self) -> Vec<String> {
        self.attach.borrow().link_types()
    }
    fn names_unknown(&self) -> bool {
        self.attach.borrow().names_unknown()
    }
    fn readable(&self, graph: usize) -> bool {
        self.attach.borrow().readable(graph)
    }
    fn labels(&self, graph: usize) -> Vec<String> {
        self.attach.borrow().labels(graph)
    }
    fn virtual_types(&self, graph: usize) -> Vec<String> {
        self.attach.borrow().virtual_types(graph)
    }
    /// The name and schema of each attached graph the reader may read.
    pub(super) fn readable_schemas(&self) -> Vec<(String, AttachedSchema)> {
        let attach = self.attach.borrow();
        (0..attach.graphs())
            .filter(|g| attach.readable(*g))
            .filter_map(|g| Some((attach.graph_name(g).to_string(), attach.schema(g)?)))
            .collect()
    }
    /// The labels (`labels`), or relationship and link types, of the attached graphs the
    /// reader may read: an unreadable graph's names never reach it.
    pub(super) fn readable_names(&self, labels: bool) -> Vec<String> {
        let graphs = (0..self.graphs()).filter(|g| self.readable(*g));
        if labels {
            return graphs.flat_map(|g| self.labels(g)).collect();
        }
        let links = self.link_types().into_iter();
        let links = links
            .filter(|t| self.owner(t).is_some_and(|g| self.readable(g)))
            .map(|t| self.public.get(&t).cloned().unwrap_or(t));
        graphs
            .flat_map(|g| self.virtual_types(g))
            .chain(links)
            .collect()
    }
}

/// Every remote operator of `ops`, inside alternatives too.
pub(super) fn remotes(ops: &[Op]) -> Vec<&RemotePlan> {
    let mut out = vec![];
    for op in ops {
        match op {
            Op::Remote(r) => {
                out.push(&**r);
                out.extend(r.semi.iter().flatten());
            }
            Op::Alternatives(a) => {
                for b in &a.branches {
                    out.extend(remotes(b));
                }
            }
            _ => {}
        }
    }
    out
}

/// Whether `op` runs a fragment.
fn has_remote(op: &Op) -> bool {
    !remotes(std::slice::from_ref(op)).is_empty()
}

/// Whether a remote operator of `ops` runs before another on the same rows.
fn chained(ops: &[Op]) -> bool {
    ops.iter().enumerate().any(|(i, op)| {
        (has_remote(op) && ops[i + 1..].iter().any(has_remote))
            || matches!(op, Op::Alternatives(a) if a.branches.iter().any(|b| chained(b)))
    })
}

/// Pins every attached graph a plan's remote operators read (a source that is down fails here,
/// even when no fragment would run).
pub(super) fn check_plan(run: &Run, plan: &Plan) -> Result<(), ExecError> {
    let graphs = plan
        .parts
        .iter()
        .flat_map(|p| remotes(&p.ops))
        .map(|r| r.graph)
        .collect();
    run.check(&graphs)
}

/// Pins every attached graph whose labels or types the query names.
pub(super) fn check_touched(run: &Run, catalog: &Catalog, query: &Query) -> Result<(), ExecError> {
    let (labels, types) = names(query);
    let graphs = labels
        .iter()
        .filter(|l| virtual_label(run, catalog, l))
        .chain(
            types
                .iter()
                .filter(|t| attached_type(run, catalog, t).is_some()),
        )
        .filter_map(|n| run.owner(n))
        .collect();
    run.check(&graphs)
}

fn run_of<'a>(ctx: &Context<'a, '_>) -> Result<&'a Run, ExecError> {
    ctx.hybrid
        .ok_or_else(|| ExecError::Semantic("a virtual value outside its query".into()))
}

pub(super) fn is_virtual(id: NodeId) -> bool {
    id.partition() == PARTITION
}

pub(super) fn is_virtual_rel(rel: &Relationship) -> bool {
    rel.edge_type == VIRTUAL_EDGE
}

fn with_node<R>(
    ctx: &Context<'_, '_>,
    id: NodeId,
    f: impl FnOnce(&VNode) -> R,
) -> Result<R, ExecError> {
    let arena = run_of(ctx)?.arena.borrow();
    let node = arena
        .nodes
        .get(id.seq() as usize)
        .ok_or_else(|| ExecError::Semantic("unknown virtual node".into()))?;
    Ok(f(node))
}

fn with_rel<R>(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
    f: impl FnOnce(&VRel) -> R,
) -> Result<R, ExecError> {
    let arena = run_of(ctx)?.arena.borrow();
    let r = arena
        .rels
        .get(rel.id.0 as usize)
        .ok_or_else(|| ExecError::Semantic("unknown virtual relationship".into()))?;
    Ok(f(r))
}

pub(super) fn node_out(ctx: &Context<'_, '_>, id: NodeId) -> Result<NodeOut, ExecError> {
    let out = with_node(ctx, id, |n| NodeOut {
        id,
        label: n.label.clone(),
        props: n.props.clone(),
        element_id: Some(n.element_id.clone()),
    })?;
    ctx.budget
        .charge(budget::map_bytes(&out.props).saturating_add(out.label.len() + 128))?;
    Ok(out)
}

pub(super) fn node_property(
    ctx: &Context<'_, '_>,
    id: NodeId,
    name: &str,
) -> Result<Value, ExecError> {
    with_node(ctx, id, |n| {
        n.props.get(name).cloned().unwrap_or(Value::Null)
    })
}

pub(super) fn label(ctx: &Context<'_, '_>, id: NodeId) -> Result<String, ExecError> {
    with_node(ctx, id, |n| n.label.clone())
}

pub(super) fn element_id(ctx: &Context<'_, '_>, id: NodeId) -> Result<String, ExecError> {
    with_node(ctx, id, |n| n.element_id.clone())
}

pub(super) fn rel_type(ctx: &Context<'_, '_>, rel: &Relationship) -> Result<String, ExecError> {
    with_rel(ctx, rel, |r| r.rel_type.clone())
}

pub(super) fn rel_element_id(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
) -> Result<String, ExecError> {
    with_rel(ctx, rel, |r| r.element_id.clone())
}

pub(super) fn rel_props(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
) -> Result<BTreeMap<String, Value>, ExecError> {
    with_rel(ctx, rel, |r| r.props.clone())
}

pub(super) fn rel_out(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
) -> Result<RelationshipOut, ExecError> {
    let start_element = node_element(ctx, rel.source)?;
    let end_element = node_element(ctx, rel.target)?;
    with_rel(ctx, rel, |r| RelationshipOut {
        id: super::graph::shown_rel(ctx, rel),
        element_id: r.element_id.clone(),
        start: super::graph::shown_id(ctx, r.start),
        end: super::graph::shown_id(ctx, r.end),
        start_element_id: Some(start_element),
        end_element_id: Some(end_element),
        rel_type: r.rel_type.clone(),
        props: r.props.clone(),
    })
}

fn node_element(ctx: &Context<'_, '_>, id: NodeId) -> Result<String, ExecError> {
    if is_virtual(id) {
        element_id(ctx, id)
    } else {
        Ok(super::graph::shown_id(ctx, id).element_id())
    }
}

impl Arena {
    fn node(&mut self, out: NodeOut) -> Result<(NodeId, usize), ExecError> {
        let element = out.element_id.clone().unwrap_or_default();
        if let Some(id) = self.node_ids.get(&element) {
            // Another fragment may have read other properties of the same node.
            let index = id.seq() as usize;
            let node = &mut self.nodes[index];
            let mut added = BTreeMap::new();
            for (k, v) in out.props {
                if !node.props.contains_key(&k) {
                    added.insert(k, v);
                }
            }
            if added.is_empty() {
                return Ok((*id, 0));
            }
            let bytes = budget::map_bytes(&added);
            node.props.extend(added);
            self.touched.push((true, index));
            return Ok((*id, bytes));
        }
        let id = NodeId::new(PARTITION, TypeId(0), self.nodes.len() as u64)
            .map_err(|e| ExecError::Semantic(format!("virtual node id: {e:?}")))?;
        // The entry, its two copies of the element id, the label and the id map's slot.
        let bytes = 160 + element.len() * 2 + out.label.len() + budget::map_bytes(&out.props);
        self.touched.push((true, self.nodes.len()));
        self.node_ids.insert(element.clone(), id);
        self.nodes.push(VNode {
            label: out.label,
            element_id: element,
            props: out.props,
        });
        Ok((id, bytes))
    }

    fn rel(&mut self, out: RelationshipOut, start: NodeId, end: NodeId) -> (Relationship, usize) {
        let mut bytes = 0;
        let index = match self.rel_ids.get(&out.element_id) {
            Some(i) => {
                // Properties dropped by a strip, or read by another fragment, come back.
                let rel = &mut self.rels[*i as usize];
                let mut added = BTreeMap::new();
                for (k, v) in out.props {
                    if !rel.props.contains_key(&k) {
                        added.insert(k, v);
                    }
                }
                if !added.is_empty() {
                    bytes = budget::map_bytes(&added);
                    rel.props.extend(added);
                    self.touched.push((false, *i as usize));
                }
                *i
            }
            None => {
                bytes = 160
                    + out.element_id.len() * 2
                    + out.rel_type.len()
                    + budget::map_bytes(&out.props);
                self.touched.push((false, self.rels.len()));
                let i = self.rels.len() as u64;
                self.rel_ids.insert(out.element_id.clone(), i);
                self.rels.push(VRel {
                    rel_type: out.rel_type,
                    element_id: out.element_id,
                    props: out.props,
                    start,
                    end,
                });
                i
            }
        };
        (
            Relationship {
                source: start,
                edge_type: VIRTUAL_EDGE,
                target: end,
                id: EdgeId(index),
            },
            bytes,
        )
    }
}

// ---- the remote operator -------------------------------------------------------------------

/// One island of a `MATCH`, run as a fragment on the attached graph.
pub(super) struct RemotePlan {
    /// Index of this operator's bind-join buffer within the RUN.
    pub id: usize,
    /// `MATCH <island> WHERE <pushed> RETURN [boundary.entity_id,] <island variables>`.
    pub query: Query,
    pub boundary: Option<Boundary>,
    /// Stored first: the boundary is bound before this operator (bind join). Otherwise the
    /// fragment runs first and the boundary is probed by key (virtual anchor).
    pub bind: bool,
    /// Per returned island variable: its slot (`None`: hidden, only rechecked).
    pub outputs: Vec<Option<usize>>,
    /// Per link relationship variable: its index in `outputs`, whether the stored endpoint is
    /// its source, and whether that endpoint is the [`Extra`] end (else the boundary).
    pub links: Vec<(usize, bool, bool)>,
    /// A second link's stored end (stored, virtual, stored): its key is the fragment's second
    /// column, probed per row.
    pub extra: Option<Extra>,
    pub optional: bool,
    /// Slots this operator binds; `OPTIONAL MATCH` sets them to null on no match.
    pub binds: Vec<usize>,
    /// Conjuncts evaluated once the island is bound (not pushed into the fragment).
    pub filter: Vec<Expr>,
    /// Pushed conjuncts, for `EXPLAIN`.
    pub pushed: usize,
    /// Keys of the first bind-join batch: [`FIRST_BATCH`] when a later `LIMIT` without
    /// `ORDER BY` can stop the query early, else [`BATCH`] (each batch costs a scan).
    pub first_batch: usize,
    /// The island's variables, in `outputs` order.
    pub island: Vec<String>,
    /// The properties the fragment's nodes and relationships carry.
    pub projection: Kept,
    /// Rule 7: the fragment returns per-key partial aggregates, one entry per local aggregate,
    /// instead of rows; the operator binds them and nothing of the island.
    pub partial: Vec<PartialItem>,
    /// The attached graph the fragment runs on.
    pub graph: usize,
    /// A remote operator follows the [`Op::Alternatives`] this one is a branch of: it must not
    /// emit while its fragment runs (one source connection, one borrow of the attachments).
    pub later: bool,
    /// A cross-source semi join ([`Planner::semi_join`]): this plan and these others each read
    /// their link keys once, grouped at the source with a count; the keys are intersected here
    /// and the stored nodes they name are probed. Each plan's one partial is that count.
    pub semi: Option<Vec<RemotePlan>>,
}

/// One partial aggregate of a fragment: how it folds, the slot it is bound to, how many
/// fragment columns make it (`sum` and `avg` add a count), and whether it is `count(*)` (an
/// unmatched OPTIONAL row counts one).
pub(super) struct PartialItem {
    pub kind: Partial,
    pub slot: usize,
    pub columns: usize,
    pub star: bool,
}

pub(super) struct Extra {
    pub end: Boundary,
    /// Bound by an earlier clause: the probed node must be that one.
    pub bound: bool,
}

pub(super) struct Boundary {
    pub slot: usize,
    /// The variable's name inside the fragment query.
    pub var: String,
    pub label: String,
    /// The stored property the link matches (`None`: `entity_id`): a key names every
    /// visible node of the label whose property has that text.
    pub key: Option<String>,
}

fn control<'a>(
    ctx: &Context<'_, '_>,
    charge: &'a dyn Fn(usize) -> Result<(), ExecError>,
    keep: &'a dyn Fn(usize) -> Result<(), ExecError>,
    lease: &'a dyn Fn(usize) -> Result<QueryOutputLease, ExecError>,
) -> FragmentControl<'a> {
    FragmentControl {
        deadline: SharedDeadline::new(ctx.budget.deadline()),
        cancel: ctx.budget.cancellation(),
        charge,
        keep,
        lease,
    }
}

/// Retains what a fragment keeps until it ends; `release` gives it back afterwards.
struct KeptBytes<'c, 'a, 'db> {
    ctx: &'c Context<'a, 'db>,
    bytes: std::cell::Cell<usize>,
}

impl KeptBytes<'_, '_, '_> {
    fn keep(&self, bytes: usize) -> Result<(), ExecError> {
        self.ctx.budget.retain(bytes)?;
        self.bytes.set(self.bytes.get() + bytes);
        Ok(())
    }
    fn release(&self) {
        self.ctx.budget.release(self.bytes.take());
    }
}

/// The boundary key of a fragment row (its first column when the fragment has a boundary)
/// and the rest of the row.
fn split_key(remote: &RemotePlan, mut row: Vec<Out>) -> (Option<String>, Vec<Out>) {
    if remote.boundary.is_none() || row.is_empty() {
        return (None, row);
    }
    match row.remove(0) {
        Out::Value(Value::Str(k)) => (Some(k), row),
        _ => (None, row),
    }
}

/// The other stored end of a fragment row (its next column, when the operator has one),
/// probed by key: each node it names (several for a link by property); none drops the row (no
/// such stored node, or the reader cannot see it). `[None]` when the operator has no other
/// end. Whether it is the node an earlier clause bound is [`bind`]'s check.
fn extra_end(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    outs: &mut Vec<Out>,
) -> Result<Vec<Option<NodeId>>, ExecError> {
    let Some(x) = &remote.extra else {
        return Ok(vec![None]);
    };
    if outs.is_empty() {
        return Ok(vec![]);
    }
    Ok(match outs.remove(0) {
        Out::Value(Value::Str(k)) => probe(ctx, &x.end, &k)?.into_iter().map(Some).collect(),
        _ => vec![],
    })
}

/// Each (stored node, other end) pair of a fragment row with the row's values: moved into the
/// last pair, cloned for the others (a link by property can name several nodes per key).
fn each_pair<T: Copy>(
    pairs: &[T],
    outs: Vec<Out>,
    mut f: impl FnMut(T, Vec<Out>) -> Result<bool, ExecError>,
) -> Result<bool, ExecError> {
    let Some((last, rest)) = pairs.split_last() else {
        return Ok(true);
    };
    for p in rest {
        if !f(*p, outs.clone())? {
            return Ok(false);
        }
    }
    f(*last, outs)
}

/// Interns a fragment row's nodes and relationships; `stored` is the boundary's stored node and
/// `extra` the other stored end, the links' stored endpoints. The other end, when there is one,
/// is the last value.
fn convert(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    outs: Vec<Out>,
    stored: Option<NodeId>,
    extra: Option<NodeId>,
) -> Result<Vec<Val>, ExecError> {
    let run = run_of(ctx)?;
    let mut arena = run.arena.borrow_mut();
    let mut values = vec![Val::Null; outs.len()];
    let mut elements: HashMap<String, NodeId> = HashMap::new();
    let mut charged = 0usize;
    for (i, o) in outs.iter().enumerate() {
        if let Out::Node(n) = o {
            let (id, bytes) = arena.node(n.clone())?;
            charged += bytes;
            elements.insert(n.element_id.clone().unwrap_or_default(), id);
            values[i] = Val::Node(id);
        }
    }
    for (i, o) in outs.into_iter().enumerate() {
        if let Out::Relationship(r) = o {
            let link = remote.links.iter().find(|(index, ..)| *index == i);
            let end = |element: &Option<String>, stored_side: bool| -> Result<NodeId, ExecError> {
                if stored_side {
                    let node = if link.is_some_and(|l| l.2) {
                        extra
                    } else {
                        stored
                    };
                    return node
                        .ok_or_else(|| ExecError::Semantic("link without its stored node".into()));
                }
                element
                    .as_ref()
                    .and_then(|e| elements.get(e).copied())
                    .ok_or_else(|| {
                        ExecError::Semantic("virtual endpoint not in the fragment".into())
                    })
            };
            let start = end(&r.start_element_id, link.is_some_and(|l| l.1))?;
            let finish = end(&r.end_element_id, link.is_some_and(|l| !l.1))?;
            let mut r = r;
            // A link by property: one row is an edge to each stored node with the value, so
            // the stored node is part of the relationship's identity.
            if let Some((_, stored_is_source, is_extra)) = link {
                let end = if *is_extra {
                    remote.extra.as_ref().map(|x| &x.end)
                } else {
                    remote.boundary.as_ref()
                };
                if end.is_some_and(|b| b.key.is_some()) {
                    let node = if *stored_is_source { start } else { finish };
                    r.element_id = {
                        let node = super::graph::shown_id(ctx, node);
                        format!("{}@{}", r.element_id, node.element_id())
                    };
                }
            }
            if let Some(p) = run.public.get(&r.rel_type) {
                r.rel_type = p.clone();
            }
            let (rel, bytes) = arena.rel(r, start, finish);
            charged += bytes;
            values[i] = Val::Rel(rel);
        }
    }
    if !run.strip.get() {
        arena.touched.clear();
    }
    drop(arena);
    ctx.budget.retain(charged)?;
    values.extend(extra.map(Val::Node));
    Ok(values)
}

/// Binds `values` into `row` and applies the operator's local filter.
fn bind(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    mut row: Row,
    mut values: Vec<Val>,
    stored: Option<NodeId>,
) -> Result<Option<Row>, ExecError> {
    if let (Some(b), Some(id)) = (&remote.boundary, stored) {
        row[b.slot] = Val::Node(id);
    }
    if let Some(x) = &remote.extra {
        let end = values.pop().unwrap_or(Val::Null);
        if !x.bound {
            row[x.end.slot] = end;
        } else if row[x.end.slot] != end {
            return Ok(None);
        }
    }
    for (slot, value) in remote.outputs.iter().zip(values) {
        if let Some(slot) = slot {
            row[*slot] = value;
        }
    }
    for test in &remote.filter {
        if !predicate(test, &row, ctx)? {
            return Ok(None);
        }
    }
    Ok(Some(row))
}

fn null_row(remote: &RemotePlan, mut row: Row) -> Row {
    for slot in &remote.binds {
        row[*slot] = Val::Null;
    }
    for p in &remote.partial {
        row[p.slot] = if p.star { Val::Int(1) } else { Val::Null };
    }
    row
}

/// A partial-aggregate fragment row (after its key) as one value per [`PartialItem`]: a sum
/// over no values is null (Cypher's sum over nothing stays an integer 0), `avg` a
/// `[sum, count]` pair.
fn partials(remote: &RemotePlan, outs: Vec<Out>) -> Result<Vec<Val>, ExecError> {
    let bad = || ExecError::Semantic("malformed partial aggregate row".into());
    let mut cols = outs.into_iter().map(|o| match o {
        Out::Value(v) => Ok(Val::from(v)),
        _ => Err(bad()),
    });
    let mut next = || cols.next().ok_or_else(bad)?;
    let mut values = vec![];
    for p in &remote.partial {
        let first = next()?;
        values.push(match (p.kind, p.columns) {
            (Partial::Avg, 2) => match next()? {
                Val::Int(0) | Val::Null => Val::Null,
                n => Val::List(vec![first, n].into()),
            },
            (_, 2) => match next()? {
                Val::Int(0) | Val::Null => Val::Null,
                _ => first,
            },
            _ => first,
        });
    }
    Ok(values)
}

/// Binds a key's partial aggregates (and the boundary's stored node) into `row`.
fn bind_partial(remote: &RemotePlan, mut row: Row, values: &[Val], stored: Option<NodeId>) -> Row {
    if let (Some(b), Some(id)) = (&remote.boundary, stored) {
        row[b.slot] = Val::Node(id);
    }
    for (p, v) in remote.partial.iter().zip(values) {
        row[p.slot] = v.clone();
    }
    row
}

/// The stored nodes a fragment row's key names: the one with that `entity_id`, or (a link by
/// property) every node of the label whose indexed property has that text; those visible.
fn probe(ctx: &Context<'_, '_>, b: &Boundary, key: &str) -> Result<Vec<NodeId>, ExecError> {
    let Some(ty) = ctx.catalog.node_type(&b.label) else {
        return Ok(vec![]);
    };
    let mut ids = vec![];
    match &b.key {
        None => ids.extend(store::find_typed_entity_id(ctx.txn, key, ty.id)?),
        Some(property) => {
            // Compared as text, as the bind join sends it: an integer property matches its
            // canonical text too.
            let mut values = vec![Value::Str(key.to_string())];
            values.extend(
                key.parse::<i64>()
                    .ok()
                    .filter(|n| n.to_string() == key)
                    .map(Value::Int),
            );
            for value in values {
                let ready = store::visit_by_indexed_property::<ExecError>(
                    ctx.txn,
                    ty,
                    property,
                    &value,
                    |id| {
                        ids.push(id);
                        Ok(())
                    },
                )?;
                if !ready {
                    return Err(ExecError::External {
                        code: "Neo.ClientError.Schema.IndexNotFound",
                        message: format!(
                            "a link matches {}.{property}, which has no online index (create one, or wait until it is online)",
                            b.label
                        ),
                    });
                }
            }
        }
    }
    if ctx.visibility.is_some() {
        let mut visible = Vec::with_capacity(ids.len());
        for id in ids {
            if graph::visible(ctx, id)?
                && !graph::node_property_hidden(ctx, id, b.key.as_deref().unwrap_or("entity_id"))?
            {
                visible.push(id);
            }
        }
        ids = visible;
    }
    Ok(ids)
}

/// The boundary's key in a bind join's input row: a stored node of the link's label, by its
/// `entity_id` or the link's property (as text; none when it has no such property). A value
/// that has no key text is an error: "no relationships" would be a wrong answer.
fn bound_key(ctx: &Context<'_, '_>, b: &Boundary, row: &Row) -> Result<Option<String>, ExecError> {
    let Val::Node(id) = &row[b.slot] else {
        return Ok(None);
    };
    if is_virtual(*id) || *graph::label_of(ctx, *id)? != *b.label {
        return Ok(None);
    }
    let property = b.key.as_deref().unwrap_or("entity_id");
    Ok(match graph::node_property(ctx, *id, property)? {
        Value::Str(k) => Some(k),
        Value::Int(n) => Some(n.to_string()),
        Value::Null => None,
        Value::Bool(_) | Value::Float(_) | Value::Bytes(_) | Value::List(_) | Value::Map(_) | Value::Temporal(_) => {
            return Err(ExecError::Semantic(format!(
                "a link matches {}.{property}, which must be a string or an integer on every node; a node holds another type",
                b.label
            )))
        }
    })
}

/// Runs the remote operator for one input row: a virtual anchor runs its fragment now; a bind
/// join buffers the row and runs a batch once it is full.
pub(super) fn remote(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    rest: &[Op],
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    if remote.semi.is_some() {
        return semi(ctx, remote, row, emit);
    }
    if !remote.bind {
        return anchor(ctx, remote, rest, row, emit);
    }
    let b = remote
        .boundary
        .as_ref()
        .expect("a bind join has a boundary");
    let key = bound_key(ctx, b, &row)?;
    let full = {
        let run = run_of(ctx)?;
        let mut buffers = run.buffers.borrow_mut();
        let buffer = buffers.entry(remote.id).or_default();
        let mut bytes = Budget::row_bytes(&row) + 64;
        if let Some(k) = &key {
            if buffer.seen.insert(k.clone()) {
                bytes += k.len() * 3 + 128;
                buffer.keys.push(k.clone());
            }
        }
        ctx.budget.retain(bytes)?;
        buffer.bytes += bytes;
        buffer.rows.push((row, key));
        let limit = if buffer.batches == 0 {
            remote.first_batch
        } else {
            BATCH
        };
        // Buffered rows stay under 1/16 of the query's memory (design). Larger batches for
        // partial aggregates (fewer scans) were measured slower: one batch of 1,000,000 keys
        // made DuckDB's semi join and grouping cost more than 16 batches of 65,536.
        buffer.keys.len() >= limit || buffer.bytes >= ctx.budget.limit() / 16
    };
    if full {
        return batch(ctx, remote, streams(remote, rest), emit);
    }
    Ok(())
}

/// Whether a remote operator may emit while its fragment runs: no later remote operator in the
/// segment needs the source connection (or buffers what it emits).
fn streams(remote: &RemotePlan, rest: &[Op]) -> bool {
    !remote.later && !rest.iter().any(has_remote)
}

/// One row through every branch of an [`Op::Alternatives`]. An `OPTIONAL` one runs each
/// branch's bind joins for this row at once, so it knows whether any branch matched.
pub(super) fn alternatives(
    ctx: &Context<'_, '_>,
    alt: &AlternativesPlan,
    rest: &[Op],
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let mut found = false;
    for branch in &alt.branches {
        let mut next = |r: Row| {
            found = true;
            stream(ctx, rest, r, emit)
        };
        stream(ctx, branch, row.clone(), &mut next)?;
        if alt.optional {
            // ponytail: one fragment per row and link for an ambiguous OPTIONAL MATCH; batch
            // across rows (tracking matches per row) if it shows up with many input rows.
            flush(ctx, branch, &mut next)?;
        }
    }
    if alt.optional && !found {
        let mut row = row;
        for slot in &alt.binds {
            row[*slot] = Val::Null;
        }
        stream(ctx, rest, row, emit)?;
    }
    Ok(())
}

/// Runs every buffered bind join of `segment`, in order: a batch can feed a later one.
pub(super) fn flush(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let Some(run) = ctx.hybrid else {
        return Ok(());
    };
    for (i, op) in segment.iter().enumerate() {
        let rest = &segment[i + 1..];
        match op {
            Op::Remote(r) if r.bind => {
                let mut forward = |row: Row| stream(ctx, rest, row, emit);
                batch(ctx, r, streams(r, rest), &mut forward)?;
                run.buffers.borrow_mut().remove(&r.id);
            }
            // An optional one flushed each row's branches already.
            Op::Alternatives(a) if !a.optional => {
                for branch in &a.branches {
                    flush(ctx, branch, &mut |row: Row| stream(ctx, rest, row, emit))?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Charges a fragment row while it is converted, without keeping the charge: what it becomes
/// is retained by the arena (or the batch), and the rest is gone once the row is.
fn leaser<'c>(
    ctx: &'c Context<'_, '_>,
) -> impl Fn(usize) -> Result<QueryOutputLease, ExecError> + 'c {
    |bytes| ctx.budget.lease(bytes)
}

fn transient<'c>(ctx: &'c Context<'_, '_>) -> impl Fn(usize) -> Result<(), ExecError> + 'c {
    |bytes| {
        let _scope = ctx.budget.scope();
        ctx.budget.charge(bytes)
    }
}

/// Maps the outcome of an `emit` inside a fragment callback: `Ok(false)` stops the fragment.
fn emitted(result: Result<(), Flow>, stop: &mut bool) -> Result<bool, ExecError> {
    match result {
        Ok(()) => Ok(true),
        Err(Flow::Stop) => {
            *stop = true;
            Ok(false)
        }
        Err(Flow::Error(e)) => Err(e),
    }
}

/// One bind-join batch: the buffered rows' keys go to the fragment, and each fragment row is
/// joined to the buffered rows of its key. When `streams`, rows continue down the segment as
/// the fragment produces them (a `LIMIT` stops DuckDB, a lazy RUN pages); otherwise the
/// batch's rows are collected first and continue in input order. Partial aggregates are one
/// row per key and always collected.
fn batch(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    streams: bool,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let run = run_of(ctx)?;
    let buffer = {
        let mut buffers = run.buffers.borrow_mut();
        let buffer = buffers.entry(remote.id).or_default();
        let batches = buffer.batches + 1;
        let taken = std::mem::take(buffer);
        buffer.batches = batches;
        taken
    };
    let result = join(ctx, run, remote, &buffer, streams, emit);
    ctx.budget.release(buffer.bytes);
    result
}

fn join(
    ctx: &Context<'_, '_>,
    run: &Run,
    remote: &RemotePlan,
    buffer: &Buffer,
    streams: bool,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    if buffer.rows.is_empty() {
        return Ok(());
    }
    let b = remote
        .boundary
        .as_ref()
        .expect("a bind join has a boundary");
    // Buffered rows by key (in input order), per stored node: a link by property can key
    // several nodes alike.
    let mut by_key: HashMap<&str, Vec<(NodeId, Vec<usize>)>> = HashMap::new();
    for (i, (row, key)) in buffer.rows.iter().enumerate() {
        if let (Some(k), Val::Node(id)) = (key, &row[b.slot]) {
            let nodes = by_key.entry(k.as_str()).or_default();
            match nodes.iter_mut().find(|(n, _)| n == id) {
                Some((_, rows)) => rows.push(i),
                None => nodes.push((*id, vec![i])),
            }
        }
    }
    let streams = streams && remote.partial.is_empty();
    let mut found = vec![false; buffer.rows.len()];
    let mut stop = false;
    // Collected fragment rows by key and stored node, in fragment order (when not streaming).
    let mut matched: HashMap<(String, NodeId), Vec<Vec<Val>>> = HashMap::new();
    let kept = KeptBytes {
        ctx,
        bytes: Default::default(),
    };
    if !buffer.keys.is_empty() {
        let charge = transient(ctx);
        let keep = |bytes| kept.keep(bytes);
        let lease = leaser(ctx);
        let control = control(ctx, &charge, &keep, &lease);
        let mut attach = run.attach.borrow_mut();
        attach.fragment(
            remote.graph,
            &remote.query,
            ctx.params,
            Some(&b.var),
            Some(&buffer.keys),
            &remote.projection,
            &control,
            &mut |out| {
                ctx.budget.tick()?;
                let (key, mut outs) = split_key(remote, out);
                let Some(key) = key else { return Ok(true) };
                let Some(nodes) = by_key.get(key.as_str()) else {
                    return Ok(true);
                };
                let extras = extra_end(ctx, remote, &mut outs)?;
                if extras.is_empty() {
                    return Ok(true);
                }
                if !remote.partial.is_empty() {
                    let values = partials(remote, outs)?;
                    for (id, _) in nodes {
                        ctx.budget.retain(Budget::row_bytes(&values))?;
                        matched
                            .entry((key.clone(), *id))
                            .or_default()
                            .push(values.clone());
                    }
                    return Ok(true);
                }
                let pairs: Vec<(usize, Option<NodeId>)> = (0..nodes.len())
                    .flat_map(|n| extras.iter().map(move |x| (n, *x)))
                    .collect();
                let more = each_pair(&pairs, outs, |(n, extra), outs| {
                    let (id, rows) = &nodes[n];
                    let values = convert(ctx, remote, outs, Some(*id), extra)?;
                    if !streams {
                        ctx.budget.retain(Budget::row_bytes(&values))?;
                        matched.entry((key.clone(), *id)).or_default().push(values);
                        return Ok(true);
                    }
                    for &i in rows {
                        let row = buffer.rows[i].0.clone();
                        if let Some(next) = bind(ctx, remote, row, values.clone(), Some(*id))? {
                            found[i] = true;
                            if !emitted(paused(&control, ctx, || emit(next)), &mut stop)? {
                                return Ok(false);
                            }
                        }
                    }
                    Ok(true)
                })?;
                if streams {
                    run.strip(ctx);
                }
                Ok(more)
            },
        )?;
    }
    kept.release();
    if stop {
        return Err(Flow::Stop);
    }
    for (i, (row, key)) in buffer.rows.iter().enumerate() {
        let values = match (key, &row[b.slot]) {
            (Some(k), Val::Node(id)) => matched.get(&(k.clone(), *id)),
            _ => None,
        };
        if !remote.partial.is_empty() {
            match values.and_then(|v| v.first()) {
                Some(values) => emit(bind_partial(remote, row.clone(), values, None))?,
                None if remote.optional => emit(null_row(remote, row.clone()))?,
                None => {}
            }
            continue;
        }
        let id = match &row[b.slot] {
            Val::Node(id) => Some(*id),
            _ => None,
        };
        for values in values.into_iter().flatten() {
            if let Some(next) = bind(ctx, remote, row.clone(), values.clone(), id)? {
                found[i] = true;
                emit(next)?;
            }
        }
        if remote.optional && !found[i] {
            emit(null_row(remote, row.clone()))?;
        }
    }
    let kept: usize = matched
        .values()
        .flatten()
        .map(|v| Budget::row_bytes(v))
        .sum();
    ctx.budget.release(kept);
    Ok(())
}

/// A virtual anchor: the fragment runs for this row; each of its rows probes the boundary's
/// stored node by key. With no later remote operator in the segment it streams, so a `LIMIT`
/// stops DuckDB; otherwise its rows are collected first (one source connection).
fn anchor(
    ctx: &Context<'_, '_>,
    remote: &RemotePlan,
    rest: &[Op],
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let run = run_of(ctx)?;
    let mut found = false;
    let mut stop = false;
    let streams = streams(remote, rest);
    let mut pending: Vec<(Option<NodeId>, Vec<Val>)> = vec![];
    let mut pending_partial: Vec<Row> = vec![];
    // The stored endpoints (several for a link by property); none: the row does not match.
    let resolve = |key: Option<String>| -> Result<Vec<Option<NodeId>>, ExecError> {
        Ok(match (&remote.boundary, key) {
            (Some(b), Some(k)) => probe(ctx, b, &k)?.into_iter().map(Some).collect(),
            (Some(_), None) => vec![],
            (None, _) => vec![None],
        })
    };
    let each = |stored: Option<NodeId>,
                values: Vec<Val>,
                found: &mut bool,
                emit: &mut Emit<'_>|
     -> Result<(), Flow> {
        if let Some(next) = bind(ctx, remote, row.clone(), values, stored)? {
            *found = true;
            emit(next)?;
        }
        Ok(())
    };
    let kept = KeptBytes {
        ctx,
        bytes: Default::default(),
    };
    {
        let charge = transient(ctx);
        let keep = |bytes| kept.keep(bytes);
        let lease = leaser(ctx);
        let control = control(ctx, &charge, &keep, &lease);
        let mut attach = run.attach.borrow_mut();
        let boundary = remote.boundary.as_ref().map(|b| b.var.as_str());
        attach.fragment(
            remote.graph,
            &remote.query,
            ctx.params,
            boundary,
            None,
            &remote.projection,
            &control,
            &mut |out| {
                ctx.budget.tick()?;
                let (key, mut outs) = split_key(remote, out);
                let stored = resolve(key)?;
                if stored.is_empty() {
                    return Ok(true);
                }
                let extras = extra_end(ctx, remote, &mut outs)?;
                if extras.is_empty() {
                    return Ok(true);
                }
                if !remote.partial.is_empty() {
                    let values = partials(remote, outs)?;
                    for s in stored {
                        let next = bind_partial(remote, row.clone(), &values, s);
                        found = true;
                        if !streams {
                            pending_partial.push(next);
                        } else if !emitted(paused(&control, ctx, || emit(next)), &mut stop)? {
                            return Ok(false);
                        }
                    }
                    return Ok(true);
                }
                let pairs: Vec<(Option<NodeId>, Option<NodeId>)> = stored
                    .iter()
                    .flat_map(|s| extras.iter().map(move |x| (*s, *x)))
                    .collect();
                let more = each_pair(&pairs, outs, |(s, extra), outs| {
                    let values = convert(ctx, remote, outs, s, extra)?;
                    if !streams {
                        pending.push((s, values));
                        return Ok(true);
                    }
                    emitted(
                        paused(&control, ctx, || each(s, values, &mut found, emit)),
                        &mut stop,
                    )
                })?;
                if streams {
                    run.strip(ctx);
                }
                Ok(more)
            },
        )?;
    }
    kept.release();
    if stop {
        return Err(Flow::Stop);
    }
    for (stored, values) in pending {
        each(stored, values, &mut found, emit)?;
    }
    for next in pending_partial {
        emit(next)?;
    }
    if remote.optional && !found {
        emit(null_row(remote, row))?;
    }
    Ok(())
}

/// A cross-source semi join for one input row. Each plan's fragment runs once without keys and
/// returns one row per link key with its count (grouped at a warehouse). Plans that key the
/// stored node alike intersect by key text before any probe; the surviving keys are probed with
/// the reader's visibility (a dangling key, or a node the reader does not see, drops out), and
/// groups keyed differently intersect by stored node. Each node is bound once, with the product
/// of its counts (how many rows the bind joins would have made). What the key maps hold is
/// retained against the query's memory, so a key set larger than the pool fails as
/// `MemoryPressure` instead of growing.
fn semi(
    ctx: &Context<'_, '_>,
    first: &RemotePlan,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let held = KeptBytes {
        ctx,
        bytes: Default::default(),
    };
    let nodes = semi_nodes(ctx, first, &held);
    held.release();
    let b = first.boundary.as_ref().expect("a semi join has a boundary");
    let weight = first.partial[0].slot;
    for (id, n) in nodes? {
        let mut next = row.clone();
        next[b.slot] = Val::Node(id);
        next[weight] = Val::Int(n);
        emit(next)?;
    }
    Ok(())
}

/// The stored nodes of a semi join with their match counts, in id order.
fn semi_nodes(
    ctx: &Context<'_, '_>,
    first: &RemotePlan,
    held: &KeptBytes<'_, '_, '_>,
) -> Result<Vec<(NodeId, i64)>, ExecError> {
    let run = run_of(ctx)?;
    let plans: Vec<&RemotePlan> = std::iter::once(first)
        .chain(first.semi.iter().flatten())
        .collect();
    let key_of = |p: &RemotePlan| p.boundary.as_ref().and_then(|b| b.key.clone());
    let mut groups: Vec<Option<String>> = vec![];
    for p in &plans {
        if !groups.contains(&key_of(p)) {
            groups.push(key_of(p));
        }
    }
    let overflow = || ExecError::Semantic("a semi join count overflowed".into());
    let mut nodes: Option<HashMap<NodeId, i64>> = None;
    for key in groups {
        let group: Vec<&RemotePlan> = plans.iter().copied().filter(|p| key_of(p) == key).collect();
        // Per key: its count so far, and the current plan's.
        let mut keys: HashMap<String, (i64, i64)> = HashMap::new();
        for (n, plan) in group.iter().enumerate() {
            key_counts(ctx, run, plan, &mut |k, c| {
                if n == 0 {
                    let entry = keys.entry(k);
                    if let std::collections::hash_map::Entry::Vacant(_) = &entry {
                        held.keep(entry.key().len() + 64)?;
                    }
                    entry.or_default().0 += c;
                } else if let Some(e) = keys.get_mut(&k) {
                    e.1 += c;
                }
                Ok(())
            })?;
            if n > 0 {
                keys.retain(|_, e| e.1 > 0);
                for e in keys.values_mut() {
                    e.0 = e.0.checked_mul(e.1).ok_or_else(overflow)?;
                    e.1 = 0;
                }
            }
            if keys.is_empty() {
                return Ok(vec![]);
            }
        }
        let b = group[0]
            .boundary
            .as_ref()
            .expect("a semi join has a boundary");
        let mut found: HashMap<NodeId, i64> = HashMap::new();
        for (k, (c, _)) in keys {
            ctx.budget.tick()?;
            for id in probe(ctx, b, &k)? {
                if nodes.as_ref().is_none_or(|m| m.contains_key(&id)) {
                    held.keep(32)?;
                    *found.entry(id).or_default() += c;
                }
            }
        }
        if let Some(prev) = nodes {
            found.retain(|id, _| prev.contains_key(id));
            for (id, c) in found.iter_mut() {
                *c = c.checked_mul(prev[id]).ok_or_else(overflow)?;
            }
        }
        if found.is_empty() {
            return Ok(vec![]);
        }
        nodes = Some(found);
    }
    let mut out: Vec<(NodeId, i64)> = nodes.unwrap_or_default().into_iter().collect();
    out.sort_unstable();
    Ok(out)
}

/// Runs one semi-join plan's fragment once, without keys: each row is a link key and how many
/// matches it has.
fn key_counts(
    ctx: &Context<'_, '_>,
    run: &Run,
    plan: &RemotePlan,
    each: &mut dyn FnMut(String, i64) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    let b = plan.boundary.as_ref().expect("a semi join has a boundary");
    let kept = KeptBytes {
        ctx,
        bytes: Default::default(),
    };
    let charge = transient(ctx);
    let keep = |bytes| kept.keep(bytes);
    let lease = leaser(ctx);
    let control = control(ctx, &charge, &keep, &lease);
    let result = run.attach.borrow_mut().fragment(
        plan.graph,
        &plan.query,
        ctx.params,
        Some(&b.var),
        None,
        &plan.projection,
        &control,
        &mut |out| {
            ctx.budget.tick()?;
            let (key, outs) = split_key(plan, out);
            let Some(key) = key else { return Ok(true) };
            if let Some(Val::Int(n)) = partials(plan, outs)?.first() {
                if *n > 0 {
                    each(key, *n)?;
                }
            }
            Ok(true)
        },
    );
    kept.release();
    result
}

// ---- planning ------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Back {
    Stored,
    Virtual,
}

/// Per pattern: each node's backing and each hop's, `None` until inferred.
type Classified = (Vec<Option<Back>>, Vec<Option<Hop>>);

#[derive(Clone, PartialEq, Eq, Debug)]
enum Hop {
    Stored,
    Virtual,
    Link {
        stored_is_source: bool,
        stored_label: String,
    },
}

/// A label of the attached graph that the stored catalog does not hold (one name, one
/// backing: a stored label wins).
fn virtual_label(run: &Run, catalog: &Catalog, label: &str) -> bool {
    run.has_label(label) && (catalog.node_type(label).is_none() || run.clashes(label))
}

/// What backs `rel_type` when the attached graph has it and the stored catalog does not.
fn attached_type(run: &Run, catalog: &Catalog, rel_type: &str) -> Option<AttachedType> {
    match catalog.edge_type(rel_type) {
        Some(_) if !run.clashes(rel_type) => None,
        _ => run.rel_type(rel_type),
    }
}

/// The direct sub-expressions of `e`, including the property values of a pattern predicate.
fn children(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::Literal(_) | Expr::Param(_) | Expr::Var(_) | Expr::CountStar => vec![],
        Expr::Prop(a, _)
        | Expr::Neg(a)
        | Expr::Not(a)
        | Expr::IsNull(a, _)
        | Expr::HasLabels(a, _) => {
            vec![a]
        }
        Expr::Cmp(a, _, b)
        | Expr::Arith(a, _, b)
        | Expr::Text(a, _, b)
        | Expr::In(a, b)
        | Expr::And(a, b)
        | Expr::Or(a, b)
        | Expr::Xor(a, b)
        | Expr::Index(a, b) => vec![a, b],
        Expr::Chain(..) => e.children(),
        Expr::Call { args, .. } | Expr::List(args) => args.iter().collect(),
        Expr::Map(entries) => entries.iter().map(|(_, v)| v).collect(),
        Expr::Slice(a, b, c) => std::iter::once(a.as_ref())
            .chain(b.as_deref())
            .chain(c.as_deref())
            .collect(),
        Expr::Case {
            operand,
            whens,
            otherwise,
        } => operand
            .as_deref()
            .into_iter()
            .chain(whens.iter().flat_map(|(w, t)| [w, t]))
            .chain(otherwise.as_deref())
            .collect(),
        Expr::ListComp {
            list, filter, map, ..
        } => std::iter::once(list.as_ref())
            .chain(filter.as_deref())
            .chain(map.as_deref())
            .collect(),
        Expr::Quantifier {
            list, predicate, ..
        } => vec![list, predicate],
        Expr::Reduce {
            init, list, expr, ..
        } => vec![init, list, expr],
        Expr::MapProjection { items, .. } => items
            .iter()
            .filter_map(|i| match i {
                MapItem::Entry(_, e) => Some(e),
                _ => None,
            })
            .collect(),
        Expr::Exists(p, _) => pattern_exprs(p),
        Expr::Subquery { query, .. } => query_exprs(query),
    }
}

fn pattern_exprs(p: &Pattern) -> Vec<&Expr> {
    node_pats(p)
        .flat_map(|n| n.props.iter().map(|(_, e)| e))
        .chain(
            p.hops
                .iter()
                .flat_map(|(r, _)| r.props.iter().map(|(_, e)| e)),
        )
        .collect()
}

/// Every pattern predicate (`exists(...)` or a bare pattern) and subquery pattern in `e`,
/// outermost first.
fn predicates<'a>(e: &'a Expr, out: &mut Vec<&'a Pattern>) {
    match e {
        Expr::Exists(p, _) => out.push(p),
        Expr::Subquery { query, .. } => subquery_patterns(query, true, out),
        _ => {}
    }
    for c in children(e) {
        predicates(c, out);
    }
}

/// The patterns that the subqueries among `query`'s clauses read or write, and with `own` its
/// own too: like a pattern predicate, a subquery reads the stored graph only.
fn subquery_patterns<'a>(query: &'a Query, own: bool, out: &mut Vec<&'a Pattern>) {
    for c in query.all_clauses() {
        match c {
            Clause::Match { patterns, .. } | Clause::Create(patterns) if own => {
                out.extend(patterns)
            }
            Clause::Merge { pattern, .. } if own => out.push(pattern),
            Clause::Subquery { query, .. } => subquery_patterns(query, true, out),
            _ => {}
        }
    }
}

fn set_values(items: &[SetItem]) -> impl Iterator<Item = &Expr> {
    items.iter().filter_map(|i| match i {
        SetItem::Prop { value, .. }
        | SetItem::Replace { value, .. }
        | SetItem::Merge { value, .. } => Some(value),
        SetItem::Labels { .. } => None,
    })
}

/// Every expression a query evaluates: clause expressions, pattern property values, `SET`
/// values, projections, `ORDER BY`, `SKIP`, `LIMIT` and `WHERE`.
pub fn query_exprs(query: &Query) -> Vec<&Expr> {
    let mut out = vec![];
    for c in query
        .clauses
        .iter()
        .chain(query.unions.iter().flat_map(|(_, c)| c))
    {
        match c {
            Clause::Call { args, where_, .. } => out.extend(args.iter().chain(where_)),
            Clause::Match {
                patterns, where_, ..
            } => {
                out.extend(patterns.iter().flat_map(pattern_exprs));
                out.extend(where_);
            }
            Clause::Merge {
                pattern,
                on_create,
                on_match,
            } => {
                out.extend(pattern_exprs(pattern));
                out.extend(set_values(on_create).chain(set_values(on_match)));
            }
            Clause::Create(patterns) => out.extend(patterns.iter().flat_map(pattern_exprs)),
            Clause::Set(items) | Clause::Remove(items) => out.extend(set_values(items)),
            Clause::Delete { targets, .. } => out.extend(targets),
            Clause::Unwind { expr, .. } => out.push(expr),
            Clause::With(p) | Clause::Return(p) => {
                out.extend(p.items.iter().map(|i| &i.expr));
                out.extend(p.order.iter().map(|o| &o.expr));
                out.extend(p.skip.iter().chain(&p.limit).chain(&p.where_));
            }
            Clause::Subquery { query, .. } => out.extend(query_exprs(query)),
        }
    }
    out
}

/// Every pattern predicate and subquery pattern of the query.
fn query_predicates(query: &Query) -> Vec<&Pattern> {
    let mut out = vec![];
    subquery_patterns(query, false, &mut out);
    for e in query_exprs(query) {
        predicates(e, &mut out);
    }
    out
}

/// A pattern that names an attached label or type, or has an untyped relationship (whose
/// backing is ambiguous on a hybrid graph).
fn virtual_pattern(run: &Run, catalog: &Catalog, p: &Pattern) -> bool {
    node_pats(p).any(|n| n.labels.iter().any(|l| virtual_label(run, catalog, l)))
        || p.hops.iter().any(|(r, _)| {
            r.types.is_empty()
                || r.types.iter().any(|t| {
                    attached_type(run, catalog, t).is_some() || run.public.values().any(|p| p == t)
                })
        })
}

pub(super) fn predicate_refusal() -> ExecError {
    unsupported("EXISTS, pattern predicates and subqueries with a virtual part")
}

/// Refuses pattern predicates whose pattern reaches the attached graph: the stored engine
/// would evaluate them against RocksDB only and answer `false`.
pub(super) fn check_predicates(
    run: &Run,
    catalog: &Catalog,
    query: &Query,
) -> Result<(), ExecError> {
    if query_predicates(query)
        .into_iter()
        .any(|p| virtual_pattern(run, catalog, p))
    {
        return Err(predicate_refusal());
    }
    let calls = query_exprs(query)
        .into_iter()
        .find_map(|e| partial_degree(run, catalog, e));
    if let Some(name) = calls {
        return Err(unsupported(format!(
            "{name} counts stored relationships only: name each type as text, and only stored ones"
        )));
    }
    if let Some(name) = whole_graph_call(query) {
        return Err(unsupported(format!(
            "{name}, which reads the stored part only"
        )));
    }
    Ok(())
}

/// `inDegree` or `outDegree` in `e` whose count could miss a virtual relationship.
fn partial_degree<'a>(run: &Run, catalog: &Catalog, e: &'a Expr) -> Option<&'a str> {
    if let Expr::Call { name, args, .. } = e {
        let stored = |t: &Expr| match t {
            Expr::Literal(Value::Str(t)) => {
                attached_type(run, catalog, t).is_none() && !run.public.values().any(|p| p == t)
            }
            _ => false,
        };
        if (name == "indegree" || name == "outdegree")
            && (args.len() < 2 || !args[1..].iter().all(stored))
        {
            return Some(name);
        }
    }
    children(e)
        .into_iter()
        .find_map(|e| partial_degree(run, catalog, e))
}

fn whole_graph_call(query: &Query) -> Option<&str> {
    let parts = std::iter::once(&query.clauses).chain(query.unions.iter().map(|(_, c)| c));
    parts.flatten().find_map(|c| match c {
        Clause::Call { name, .. } if name.to_ascii_lowercase().starts_with("algo.") => {
            Some(name.as_str())
        }
        Clause::Subquery { query, .. } => whole_graph_call(query),
        _ => None,
    })
}

impl Planner<'_, '_, '_> {
    /// Refuses a pattern predicate over a variable bound to a virtual node.
    pub(super) fn check_virtual_predicates(&self, e: &Expr) -> Result<(), ExecError> {
        if self.virtual_vars.is_empty() {
            return Ok(());
        }
        let mut found = vec![];
        predicates(e, &mut found);
        let uses_virtual = |p: &Pattern| {
            node_pats(p).any(|n| {
                n.var
                    .as_ref()
                    .is_some_and(|v| self.virtual_vars.contains(v))
            })
        };
        if found.into_iter().any(uses_virtual) {
            return Err(predicate_refusal());
        }
        Ok(())
    }
}

/// `query` with each shared link type a `MATCH` names widened to its links' internal names
/// (the stored type stays); `None` when nothing changes. A query that writes is left as it is:
/// it reads and writes the stored relationships of a shared type only.
pub(super) fn expand_shared(run: &Run, query: &Query) -> Option<Query> {
    if run.public.is_empty() {
        return None;
    }
    let shared = run.attach.borrow().shared_types();
    let parts = || {
        query
            .clauses
            .iter()
            .chain(query.unions.iter().flat_map(|(_, c)| c))
    };
    let writes = query.deep_clauses().iter().any(|c| c.writes());
    let names = |p: &Pattern| {
        p.hops
            .iter()
            .any(|(r, _)| r.types.iter().any(|t| shared.contains_key(t)))
    };
    let touched =
        parts().any(|c| matches!(c, Clause::Match { patterns, .. } if patterns.iter().any(names)));
    if writes || !touched {
        return None;
    }
    let mut q = query.clone();
    for c in q
        .clauses
        .iter_mut()
        .chain(q.unions.iter_mut().flat_map(|(_, c)| c))
    {
        if let Clause::Match { patterns, .. } = c {
            for (r, _) in patterns.iter_mut().flat_map(|p| p.hops.iter_mut()) {
                let mut types = vec![];
                for t in &r.types {
                    types.push(t.clone());
                    types.extend(shared.get(t).into_iter().flatten().cloned());
                }
                r.types = types;
            }
        }
    }
    Some(q)
}

/// Every node label and relationship type a query names, in its patterns and pattern
/// predicates.
pub fn names(query: &Query) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut patterns: Vec<&Pattern> = query_predicates(query);
    for c in query
        .clauses
        .iter()
        .chain(query.unions.iter().flat_map(|(_, c)| c))
    {
        match c {
            Clause::Match { patterns: p, .. } | Clause::Create(p) => patterns.extend(p),
            Clause::Merge { pattern, .. } => patterns.push(pattern),
            _ => {}
        }
    }
    let labels = patterns
        .iter()
        .flat_map(|p| node_pats(p).flat_map(|n| n.labels.iter().cloned()))
        .collect();
    let types = patterns
        .iter()
        .flat_map(|p| p.hops.iter().flat_map(|(r, _)| r.types.iter().cloned()))
        .collect();
    (labels, types)
}

/// Whether the query names any attached label or relationship type, in a pattern or a
/// pattern predicate.
pub(super) fn touches(run: &Run, catalog: &Catalog, query: &Query) -> bool {
    let mut patterns: Vec<&Pattern> = query_predicates(query);
    for c in query
        .clauses
        .iter()
        .chain(query.unions.iter().flat_map(|(_, c)| c))
    {
        match c {
            Clause::Match { patterns: p, .. } | Clause::Create(p) => patterns.extend(p),
            Clause::Merge { pattern, .. } => patterns.push(pattern),
            _ => {}
        }
    }
    patterns.into_iter().any(|p| {
        node_pats(p).any(|n| n.labels.iter().any(|l| virtual_label(run, catalog, l)))
            || p.hops.iter().any(|(r, _)| {
                r.types
                    .iter()
                    .any(|t| attached_type(run, catalog, t).is_some())
            })
    })
}

/// Whether every label and type the query names is attached and no stored one is named: the
/// whole query can run on the attached graph (rule 5).
pub(super) fn whole_virtual(run: &Run, catalog: &Catalog, query: &Query) -> bool {
    let clauses: Vec<&Clause> = query
        .clauses
        .iter()
        .chain(query.unions.iter().flat_map(|(_, c)| c))
        .collect();
    let mut ok = true;
    let mut any = false;
    for c in &clauses {
        match c {
            Clause::Match { patterns, .. } => {
                for p in patterns {
                    ok &= p.shortest.is_none();
                    for n in std::iter::once(&p.start).chain(p.hops.iter().map(|(_, n)| n)) {
                        for l in &n.labels {
                            any = true;
                            ok &= virtual_label(run, catalog, l);
                        }
                        ok &=
                            !n.labels.is_empty() || p.hops.iter().any(|(r, _)| !r.types.is_empty());
                    }
                    for (r, _) in &p.hops {
                        ok &= !r.types.is_empty();
                        for t in &r.types {
                            // A virtual type names the attached graph as a label does: an
                            // edge count or sample runs (and aggregates) at its source.
                            any = true;
                            ok &= matches!(
                                attached_type(run, catalog, t),
                                Some(AttachedType::Virtual)
                            );
                        }
                    }
                }
            }
            Clause::Unwind { .. } | Clause::With(_) | Clause::Return(_) => {}
            _ => ok = false,
        }
    }
    // One attached graph runs it: names of several are the hybrid planner's to refuse.
    let (labels, types) = names(query);
    let graphs: BTreeSet<Option<usize>> =
        labels.iter().chain(&types).map(|n| run.owner(n)).collect();
    // Pattern predicates may name stored labels; leave them to the hybrid planner.
    ok && any && graphs.len() == 1 && query_predicates(query).is_empty()
}

/// Whether one island of a completion (virtual nodes joined by virtual hops, a link with its
/// virtual end, one node per variable) names two attached graphs: it matches nothing. Names
/// of two graphs in separate islands do match (a product, two links of one stored node).
fn island_spans(run: &Run, catalog: &Catalog, pats: &[Pattern], cl: &[Classified]) -> bool {
    // Union-find over elements; each root keeps the attached graph its island names.
    struct Islands {
        parent: Vec<usize>,
        graph: Vec<Option<usize>>,
        spans: bool,
    }
    impl Islands {
        fn root(&self, mut i: usize) -> usize {
            while self.parent[i] != i {
                i = self.parent[i];
            }
            i
        }
        fn join(&mut self, a: usize, b: usize) {
            let (a, b) = (self.root(a), self.root(b));
            if a != b {
                self.spans |=
                    matches!((self.graph[a], self.graph[b]), (Some(x), Some(y)) if x != y);
                self.graph[a] = self.graph[a].or(self.graph[b]);
                self.parent[b] = a;
            }
        }
        fn element(&mut self, graphs: impl Iterator<Item = Option<usize>>) -> usize {
            let i = self.parent.len();
            self.parent.push(i);
            self.graph.push(None);
            for g in graphs {
                let j = self.parent.len();
                self.parent.push(j);
                self.graph.push(g);
                self.join(i, j);
            }
            i
        }
    }
    let mut is = Islands {
        parent: vec![],
        graph: vec![],
        spans: false,
    };
    let mut by_var: BTreeMap<&str, usize> = BTreeMap::new();
    for (p, (nodes, hops)) in pats.iter().zip(cl) {
        let mut ids: Vec<Option<usize>> = vec![];
        for (n, b) in node_pats(p).zip(nodes) {
            if *b != Some(Back::Virtual) {
                ids.push(None);
                continue;
            }
            let id = is.element(
                n.labels
                    .iter()
                    .filter(|l| virtual_label(run, catalog, l))
                    .map(|l| run.owner(l)),
            );
            if let Some(v) = &n.var {
                match by_var.get(v.as_str()) {
                    Some(&other) => is.join(other, id),
                    None => {
                        by_var.insert(v, id);
                    }
                }
            }
            ids.push(Some(id));
        }
        for (i, ((r, _), h)) in p.hops.iter().zip(hops).enumerate() {
            if matches!(h, None | Some(Hop::Stored)) {
                continue;
            }
            let id = is.element(
                r.types
                    .iter()
                    .filter(|t| attached_type(run, catalog, t).is_some())
                    .map(|t| run.owner(t)),
            );
            for end in [ids[i], ids[i + 1]].into_iter().flatten() {
                is.join(id, end);
            }
        }
    }
    is.spans
}

/// Lone unlabeled virtual nodes (`MATCH (n)`) as one completion per label of graph `g`: each
/// branch reads one table, so a `LIMIT` reaches its scan (as on a virtual graph's single
/// table), and no lone node can reach a link's stored pseudo vertex. Kept unlabeled when the
/// labels are unknown or too many.
fn by_label(run: &Run, pats: &[Pattern], cl: &[Classified], g: usize) -> Vec<Vec<Pattern>> {
    let lone: Vec<usize> = pats
        .iter()
        .zip(cl)
        .enumerate()
        .filter(|(_, (p, (n, _)))| {
            p.hops.is_empty() && p.start.labels.is_empty() && n[0] == Some(Back::Virtual)
        })
        .map(|(i, _)| i)
        .collect();
    let labels = run.labels(g);
    let total = labels
        .len()
        .checked_pow(lone.len() as u32)
        .unwrap_or(usize::MAX);
    if lone.is_empty() || labels.is_empty() || total > MAX_ALTERNATIVES / 2 {
        return vec![pats.to_vec()];
    }
    let mut out = vec![pats.to_vec()];
    for i in lone {
        out = out
            .into_iter()
            .flat_map(|p| {
                labels.iter().map(move |l| {
                    let mut p = p.clone();
                    p[i].start.labels = vec![l.clone()];
                    p
                })
            })
            .collect();
    }
    out
}

/// The attached graph an island's labels and types belong to; `None` when it names none.
fn island_graph(
    run: &Run,
    catalog: &Catalog,
    island: &[Pattern],
    boundary: Option<&str>,
) -> Result<Option<usize>, ExecError> {
    let mut graph = None;
    for p in island {
        let labels = node_pats(p)
            .filter(|n| n.var.is_none() || n.var.as_deref() != boundary)
            .flat_map(|n| n.labels.iter())
            .filter(|l| virtual_label(run, catalog, l));
        let types = p
            .hops
            .iter()
            .flat_map(|(r, _)| r.types.iter())
            .filter(|t| attached_type(run, catalog, t).is_some());
        for name in labels.chain(types) {
            let Some(g) = run.owner(name) else { continue };
            if graph.is_some_and(|x| x != g) {
                return Err(unsupported("one MATCH reading two attached graphs"));
            }
            graph = Some(g);
        }
    }
    Ok(graph)
}

fn node_pats(p: &Pattern) -> impl Iterator<Item = &NodePat> {
    std::iter::once(&p.start).chain(p.hops.iter().map(|(_, n)| n))
}

/// The pattern read from its last node to its first.
fn reversed(p: &Pattern) -> Pattern {
    let nodes: Vec<&NodePat> = node_pats(p).collect();
    let mut hops = vec![];
    for i in (0..p.hops.len()).rev() {
        let mut rel = p.hops[i].0.clone();
        rel.direction = match rel.direction {
            Direction::Out => Direction::In,
            Direction::In => Direction::Out,
            Direction::Both => Direction::Both,
        };
        hops.push((rel, nodes[i].clone()));
    }
    Pattern {
        shortest: None,
        path: None,
        start: nodes[nodes.len() - 1].clone(),
        hops,
    }
}

fn is_const(e: &Expr) -> bool {
    matches!(e, Expr::Literal(_) | Expr::Param(_))
}

fn is_island_prop(e: &Expr, vars: &BTreeSet<String>) -> bool {
    matches!(e, Expr::Prop(base, _) if matches!(base.as_ref(), Expr::Var(v) if vars.contains(v)))
}

/// The pushable set of the design (rule 3): property comparisons with a literal or parameter,
/// boolean connectives, null tests, string predicates, `IN` a literal or parameter list, and
/// label tests. Arithmetic and functions stay local.
fn pushable(e: &Expr, vars: &BTreeSet<String>) -> bool {
    let prop = |e: &Expr| is_island_prop(e, vars);
    match e {
        Expr::And(a, b) | Expr::Or(a, b) => pushable(a, vars) && pushable(b, vars),
        Expr::Not(a) => pushable(a, vars),
        Expr::IsNull(a, _) => prop(a),
        Expr::Cmp(a, _, b) => (prop(a) && is_const(b)) || (is_const(a) && prop(b)),
        Expr::Text(a, _, b) => prop(a) && is_const(b),
        Expr::In(a, b) => {
            prop(a)
                && match b.as_ref() {
                    Expr::Param(_) => true,
                    Expr::List(items) => items.iter().all(|i| matches!(i, Expr::Literal(_))),
                    _ => false,
                }
        }
        Expr::HasLabels(a, _) => matches!(a.as_ref(), Expr::Var(v) if vars.contains(v)),
        _ => false,
    }
}

fn and_all(mut list: Vec<Expr>) -> Option<Expr> {
    let first = if list.is_empty() {
        return None;
    } else {
        list.remove(0)
    };
    Some(
        list.into_iter()
            .fold(first, |a, b| Expr::And(Box::new(a), Box::new(b))),
    )
}

/// The label of each virtual node variable of `patterns` that names exactly one attached label:
/// its table carries that label only (one table, one label), so `labels(v)` is `[label]`.
fn known_labels(
    run: &Run,
    catalog: &Catalog,
    patterns: &[Pattern],
    classified: &[Classified],
) -> BTreeMap<String, String> {
    let mut out: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (p, (nodes, _)) in patterns.iter().zip(classified) {
        for (n, b) in node_pats(p).zip(nodes) {
            let (Some(v), Some(Back::Virtual)) = (&n.var, b) else {
                continue;
            };
            let label = match n.labels.as_slice() {
                [l] if virtual_label(run, catalog, l) => Some(l.clone()),
                [] => continue,
                _ => None,
            };
            let entry = out.entry(v.clone()).or_insert(label.clone());
            if *entry != label {
                *entry = None;
            }
        }
    }
    out.into_iter()
        .filter_map(|(v, l)| l.map(|l| (v, l)))
        .collect()
}

/// `e` with each label test of a `known` variable (`v:X`, `'X' IN labels(v)`) replaced by its
/// value, then `NOT`, `AND` and `OR` over those values simplified. Only values certain for
/// every row of the branch are folded; everything else stays as written.
fn fold_labels(e: &Expr, known: &BTreeMap<String, String>) -> Expr {
    let lit = |b: bool| Expr::Literal(Value::Bool(b));
    let label_of = |a: &Expr| match a {
        Expr::Var(v) => known.get(v),
        _ => None,
    };
    let as_bool = |e: &Expr| match e {
        Expr::Literal(Value::Bool(b)) => Some(*b),
        _ => None,
    };
    match e {
        Expr::HasLabels(a, labels) => match label_of(a) {
            Some(l) => lit(labels.iter().all(|x| x == l)),
            None => e.clone(),
        },
        Expr::In(a, b) => match (a.as_ref(), b.as_ref()) {
            (
                Expr::Literal(Value::Str(s)),
                Expr::Call {
                    name,
                    distinct: false,
                    args,
                },
            ) if name == "labels" && args.len() == 1 => match label_of(&args[0]) {
                Some(l) => lit(s == l),
                None => e.clone(),
            },
            _ => e.clone(),
        },
        Expr::Not(a) => {
            let a = fold_labels(a, known);
            match as_bool(&a) {
                Some(b) => lit(!b),
                None => Expr::Not(Box::new(a)),
            }
        }
        Expr::And(a, b) | Expr::Or(a, b) => {
            let and = matches!(e, Expr::And(..));
            let (a, b) = (fold_labels(a, known), fold_labels(b, known));
            // false AND x is false, true OR x is true (also when x is null); the neutral
            // value leaves the other side.
            match (as_bool(&a), as_bool(&b)) {
                (Some(v), _) | (_, Some(v)) if v != and => lit(v),
                (Some(_), _) => b,
                (_, Some(_)) => a,
                _ if and => Expr::And(Box::new(a), Box::new(b)),
                _ => Expr::Or(Box::new(a), Box::new(b)),
            }
        }
        _ => e.clone(),
    }
}

fn return_item(expr: Expr, name: &str) -> ReturnItem {
    ReturnItem {
        expr,
        alias: Some(name.to_string()),
        text: name.to_string(),
    }
}

/// One way to back an element of a `MATCH` whose backing its labels and types leave open.
#[derive(Clone, Debug)]
enum Choice {
    Node(Back),
    /// A hop over these relationship types (empty: every type of the backing).
    Hop(Hop, Vec<String>),
}

/// Completions of one ambiguous `MATCH` are bounded: each is one more plan to run per row.
const MAX_ALTERNATIVES: usize = 64;

/// The "attached graph" of a completion that reads two, through a stored node between their
/// links ([`cross_cut`]): each part names its own.
const SPANS: usize = usize::MAX;

/// A `MATCH` whose unlabeled nodes or untyped relationships range over several backings: one
/// branch per backing (stored, each attached graph, each link). Every input row goes through
/// every branch; `OPTIONAL` emits its null row only when no branch matched.
pub(super) struct AlternativesPlan {
    pub branches: Vec<Vec<Op>>,
    pub optional: bool,
    /// Slots the branches bind, set to null on an unmatched `OPTIONAL` row.
    pub binds: Vec<usize>,
}

impl Planner<'_, '_, '_> {
    fn backing_of_label(
        &self,
        run: &Run,
        n: &NodePat,
        scope: &Scope,
    ) -> Result<Option<Back>, ExecError> {
        if let Some(v) = &n.var {
            if scope.contains_key(v) {
                if self.mixed_vars.contains(v) {
                    return Err(unsupported(format!(
                        "node {v} of an unlabeled pattern used again in a pattern (give it a label)"
                    )));
                }
                return Ok(Some(if self.virtual_vars.contains(v) {
                    Back::Virtual
                } else {
                    Back::Stored
                }));
            }
        }
        let Some(first) = n.labels.first() else {
            return Ok(None);
        };
        Ok(Some(if virtual_label(run, self.ctx.catalog, first) {
            Back::Virtual
        } else {
            Back::Stored
        }))
    }

    /// Each node's and hop's backing in `p`, `None` where labels and types leave it open (an
    /// unlabeled node, an untyped hop, types of several backings, an undirected link).
    fn classify(&self, run: &Run, p: &Pattern, scope: &Scope) -> Result<Classified, ExecError> {
        let mut nodes: Vec<Option<Back>> = node_pats(p)
            .map(|n| self.backing_of_label(run, n, scope))
            .collect::<Result<_, _>>()?;
        let mut hops = vec![];
        // Typed hops left open: never inferred from their neighbours.
        let mut typed_open = vec![false; p.hops.len()];
        for (i, (r, _)) in p.hops.iter().enumerate() {
            let kinds: Vec<Option<AttachedType>> = r
                .types
                .iter()
                .map(|t| attached_type(run, self.ctx.catalog, t))
                .collect();
            let hop = if kinds.is_empty() {
                None
            } else if kinds.iter().all(|k| k.is_none()) {
                Some(Hop::Stored)
            } else if kinds
                .iter()
                .all(|k| matches!(k, Some(AttachedType::Virtual)))
            {
                Some(Hop::Virtual)
            } else if let (
                [Some(AttachedType::Link {
                    stored_is_source,
                    stored_label,
                    ..
                })],
                false,
            ) = (kinds.as_slice(), r.direction == Direction::Both)
            {
                let (left_stored, right_stored) = match r.direction {
                    Direction::In => (!*stored_is_source, *stored_is_source),
                    _ => (*stored_is_source, !*stored_is_source),
                };
                let side = |s: bool| if s { Back::Stored } else { Back::Virtual };
                for (index, s) in [(i, left_stored), (i + 1, right_stored)] {
                    match nodes[index] {
                        None => nodes[index] = Some(side(s)),
                        Some(b) if b != side(s) => {
                            return Err(unsupported(format!(
                                "link {} between nodes of the wrong backing",
                                r.types[0]
                            )))
                        }
                        _ => {}
                    }
                }
                Some(Hop::Link {
                    stored_is_source: *stored_is_source,
                    stored_label: stored_label.clone(),
                })
            } else {
                // Types of several backings, or an undirected link: one branch per backing.
                typed_open[i] = true;
                None
            };
            if hop.as_ref().is_some_and(|h| *h != Hop::Stored) && r.length.is_some() {
                return Err(unsupported(
                    "variable-length relationships through a virtual island or a link",
                ));
            }
            hops.push(hop);
        }
        // Infer untyped hops and unlabeled nodes from their neighbours.
        for _ in 0..=p.hops.len() {
            for i in 0..hops.len() {
                match hops[i] {
                    Some(Hop::Stored) => {
                        nodes[i].get_or_insert(Back::Stored);
                        nodes[i + 1].get_or_insert(Back::Stored);
                    }
                    Some(Hop::Virtual) => {
                        nodes[i].get_or_insert(Back::Virtual);
                        nodes[i + 1].get_or_insert(Back::Virtual);
                    }
                    Some(Hop::Link { .. }) => {}
                    None if typed_open[i] => {}
                    None => match (nodes[i], nodes[i + 1]) {
                        (Some(Back::Stored), Some(Back::Stored)) => hops[i] = Some(Hop::Stored),
                        (Some(Back::Virtual), Some(Back::Virtual)) => hops[i] = Some(Hop::Virtual),
                        _ => {}
                    },
                }
            }
        }
        Ok((nodes, hops))
    }

    /// Splits a `MATCH` touching attached labels into stored patterns and one island, and
    /// plans both. `None`: the clause has nothing attached (plan it as today).
    pub(super) fn hybrid_match(
        &mut self,
        optional: bool,
        patterns: &[Pattern],
        where_: Option<&Expr>,
        scope: &mut Scope,
    ) -> Result<Option<Vec<Op>>, ExecError> {
        let Some(run) = self.ctx.hybrid else {
            return Ok(None);
        };
        let mut any_virtual = false;
        let mut open = false;
        let mut classified: Vec<Classified> = vec![];
        for p in patterns {
            let (nodes, hops) = self.classify(run, p, scope)?;
            any_virtual |= nodes.contains(&Some(Back::Virtual))
                || hops
                    .iter()
                    .any(|h| matches!(h, Some(Hop::Virtual | Hop::Link { .. })));
            open |= nodes.contains(&None) || hops.contains(&None);
            classified.push((nodes, hops));
        }
        if open || any_virtual {
            // A MATCH over the attached graph is planned in pieces, each with part of the scope.
            if patterns.iter().any(|p| p.shortest.is_some()) {
                return Err(unsupported("shortestPath with a virtual part"));
            }
            let props = patterns.iter().flat_map(pattern_exprs);
            if props.chain(where_).any(Expr::has_subquery) {
                return Err(unsupported(
                    "a subquery inside a MATCH that can read a virtual label; put it after a WITH",
                ));
            }
        }
        if open {
            return self
                .alternatives(run, optional, patterns, &classified, where_, scope)
                .map(Some);
        }
        if !any_virtual {
            return Ok(None);
        }
        self.split(optional, patterns, &classified, where_, scope, None)
            .map(Some)
    }

    /// The backings an open element can take, given the hop's relationship pattern.
    fn hop_choices(&self, run: &Run, r: &RelPat) -> Vec<Choice> {
        let catalog = self.ctx.catalog;
        let mut out = vec![];
        // An untyped hop ranges over the attached graphs the reader may read; a typed one
        // keeps its names (an unreadable one is refused when the branch runs).
        let readable = |name: &str| run.owner(name).is_none_or(|g| run.readable(g));
        let links: Vec<(String, AttachedType)> = if r.types.is_empty() {
            run.link_types()
                .into_iter()
                .filter(|t| readable(t))
                .filter_map(|t| run.rel_type(&t).map(|k| (t, k)))
                .collect()
        } else {
            r.types
                .iter()
                .filter_map(|t| match attached_type(run, catalog, t) {
                    Some(k @ AttachedType::Link { .. }) => Some((t.clone(), k)),
                    _ => None,
                })
                .collect()
        };
        if r.types.is_empty() {
            out.push(Choice::Hop(Hop::Stored, vec![]));
            for g in (0..run.graphs()).filter(|g| run.readable(*g)) {
                let types = run.virtual_types(g);
                if !types.is_empty() {
                    out.push(Choice::Hop(Hop::Virtual, types));
                }
            }
        } else {
            let stored: Vec<String> = r
                .types
                .iter()
                .filter(|t| attached_type(run, catalog, t).is_none())
                .cloned()
                .collect();
            if !stored.is_empty() {
                out.push(Choice::Hop(Hop::Stored, stored));
            }
            let mut by_graph: BTreeMap<usize, Vec<String>> = BTreeMap::new();
            for t in &r.types {
                if let Some(AttachedType::Virtual) = attached_type(run, catalog, t) {
                    by_graph
                        .entry(run.owner(t).unwrap_or(0))
                        .or_default()
                        .push(t.clone());
                }
            }
            for (_, types) in by_graph {
                out.push(Choice::Hop(Hop::Virtual, types));
            }
        }
        for (t, k) in links {
            if let AttachedType::Link {
                stored_is_source,
                stored_label,
                ..
            } = k
            {
                out.push(Choice::Hop(
                    Hop::Link {
                        stored_is_source,
                        stored_label,
                    },
                    vec![t],
                ));
            }
        }
        out
    }

    /// Plans an ambiguous `MATCH` as [`Op::Alternatives`]: every consistent completion of its
    /// open nodes and hops, one attached graph per completion, each planned as an ordinary
    /// stored or hybrid `MATCH` over the same slots.
    fn alternatives(
        &mut self,
        run: &Run,
        optional: bool,
        patterns: &[Pattern],
        classified: &[Classified],
        where_: Option<&Expr>,
        scope: &mut Scope,
    ) -> Result<Vec<Op>, ExecError> {
        let catalog = self.ctx.catalog;
        // Unknown attached names: the pattern could reach the attachment, so fail as it does.
        if run.names_unknown() {
            run.check(&BTreeSet::from([0]))?;
            return Err(unsupported(
                "an unlabeled pattern over an unknown attachment",
            ));
        }
        // The open elements and what each can be.
        let mut open: Vec<(usize, bool, usize)> = vec![]; // (pattern, is_hop, index)
        let mut choices: Vec<Vec<Choice>> = vec![];
        for (pi, (nodes, hops)) in classified.iter().enumerate() {
            for (ni, n) in nodes.iter().enumerate() {
                if n.is_none() {
                    open.push((pi, false, ni));
                    choices.push(vec![
                        Choice::Node(Back::Stored),
                        Choice::Node(Back::Virtual),
                    ]);
                }
            }
            for (hi, h) in hops.iter().enumerate() {
                if h.is_none() {
                    open.push((pi, true, hi));
                    choices.push(self.hop_choices(run, &patterns[pi].hops[hi].0));
                }
            }
        }
        // The attached graph a name belongs to; a completion reads one attached graph.
        let names_graph = |pats: &[Pattern], cl: &[Classified]| -> Result<Option<usize>, ()> {
            let mut graph = None;
            let mut see = |name: &str| -> Result<(), ()> {
                if let Some(g) = run.owner(name) {
                    if graph.is_some_and(|x| x != g) {
                        return Err(());
                    }
                    graph = Some(g);
                }
                Ok(())
            };
            for (p, (nodes, hops)) in pats.iter().zip(cl) {
                for (n, b) in node_pats(p).zip(nodes) {
                    if *b == Some(Back::Virtual) {
                        for l in &n.labels {
                            if virtual_label(run, catalog, l) {
                                see(l)?;
                            }
                        }
                    }
                }
                for ((r, _), h) in p.hops.iter().zip(hops) {
                    if !matches!(h, Some(Hop::Stored)) {
                        for t in &r.types {
                            if attached_type(run, catalog, t).is_some() {
                                see(t)?;
                            }
                        }
                    }
                }
            }
            Ok(graph)
        };
        let total: usize = choices
            .iter()
            .map(|c| c.len().max(1))
            .try_fold(1usize, |a, n| a.checked_mul(n))
            .unwrap_or(usize::MAX);
        if total.saturating_mul(run.graphs()) > MAX_ALTERNATIVES * 16 {
            return Err(unsupported(
                "an unlabeled or untyped pattern with too many possible backings",
            ));
        }
        // Every consistent completion.
        let mut completions: Vec<(Vec<Pattern>, Vec<Classified>, Option<usize>)> = vec![];
        let mut pick = vec![0usize; choices.len()];
        'next: loop {
            let mut pats: Vec<Pattern> = patterns.to_vec();
            let mut cl: Vec<Classified> = classified.to_vec();
            for (k, &(pi, is_hop, i)) in open.iter().enumerate() {
                match (&choices[k].get(pick[k]), is_hop) {
                    (Some(Choice::Node(b)), false) => cl[pi].0[i] = Some(*b),
                    (Some(Choice::Hop(h, types)), true) => {
                        cl[pi].1[i] = Some(h.clone());
                        pats[pi].hops[i].0.types = types.clone();
                    }
                    _ => {}
                }
            }
            if self.consistent(&mut pats, &cl) {
                // Patterns of one MATCH whose virtual part no name ties to a graph could each
                // be on another attached graph: one MATCH reads one, so refuse rather than
                // leave the mixed combinations out.
                let readable = (0..run.graphs()).filter(|g| run.readable(*g)).count();
                let mut free = 0;
                let mut named = 0;
                for (p, c) in pats.iter().zip(&cl) {
                    let virtual_part = c.0.contains(&Some(Back::Virtual))
                        || c.1
                            .iter()
                            .any(|h| matches!(h, Some(Hop::Virtual | Hop::Link { .. })));
                    match names_graph(std::slice::from_ref(p), std::slice::from_ref(c)) {
                        Ok(None) if virtual_part => free += 1,
                        Ok(Some(_)) => named += 1,
                        _ => {}
                    }
                }
                if readable > 1 && free > 0 && free + named.min(1) > 1 {
                    return Err(unsupported("one MATCH reading two attached graphs"));
                }
                // A completion whose names span two attached graphs matches nothing when one
                // island holds both. Across islands it matches: a stored node between links of
                // the two graphs joins them (cut there when planned, each part on one graph);
                // otherwise one MATCH reads one graph.
                match names_graph(&pats, &cl) {
                    Ok(named) => completions.push((pats, cl, named)),
                    Err(()) if island_spans(run, catalog, &pats, &cl) => {}
                    Err(()) if cuts_into_one_graph_each(run, &pats, &cl, names_graph) => {
                        completions.push((pats, cl, Some(SPANS)))
                    }
                    Err(()) => return Err(unsupported("one MATCH reading two attached graphs")),
                }
            }
            // The next combination.
            for k in 0..pick.len() {
                pick[k] += 1;
                if pick[k] < choices[k].len() {
                    continue 'next;
                }
                pick[k] = 0;
            }
            break;
        }
        // One completion per readable attached graph when its names do not fix one; lone
        // unlabeled virtual nodes one per label, unless that makes too many branches.
        let mut planned: Vec<(Vec<Pattern>, Vec<Classified>, Option<usize>)> = vec![];
        for expand in [true, false] {
            planned.clear();
            for (pats, cl, named) in &completions {
                let virtual_part = cl.iter().any(|(n, h)| {
                    n.contains(&Some(Back::Virtual))
                        || h.iter()
                            .any(|h| matches!(h, Some(Hop::Virtual | Hop::Link { .. })))
                });
                if !virtual_part {
                    planned.push((pats.clone(), cl.clone(), None));
                    continue;
                }
                // A virtual hop's types already name their graph; an untyped virtual part does
                // not. The attached graphs the reader may not read are left out (it sees none
                // of their rows); a name of one of them is refused when the branch runs.
                let graphs: Vec<usize> = match named {
                    Some(g) => vec![*g],
                    None => (0..run.graphs()).filter(|g| run.readable(*g)).collect(),
                };
                let var_length = pats.iter().zip(cl).any(|(p, (_, h))| {
                    p.hops
                        .iter()
                        .zip(h)
                        .any(|((r, _), h)| r.length.is_some() && h != &Some(Hop::Stored))
                });
                if var_length && !graphs.is_empty() {
                    return Err(unsupported(
                        "variable-length relationships through a virtual island or a link",
                    ));
                }
                for g in graphs {
                    let variants = if expand {
                        by_label(run, pats, cl, g)
                    } else {
                        vec![pats.clone()]
                    };
                    for pats in variants {
                        planned.push((pats, cl.clone(), Some(g)));
                    }
                }
            }
            if planned.len() <= MAX_ALTERNATIVES {
                break;
            }
        }
        if planned.len() > MAX_ALTERNATIVES {
            return Err(unsupported(
                "an unlabeled or untyped pattern with too many possible backings",
            ));
        }
        // Plan each completion on its own copy of the scope, over the same slots.
        let before = scope.clone();
        let virtual_before = self.virtual_vars.clone();
        let mut branches = vec![];
        let mut virtual_in: BTreeMap<String, usize> = BTreeMap::new();
        let mut merged = before.clone();
        for (pats, cl, graph) in &planned {
            let mut branch_scope = before.clone();
            self.virtual_vars = virtual_before.clone();
            let virtual_part = graph.is_some();
            let ops = if virtual_part {
                self.split(false, pats, cl, where_, &mut branch_scope, *graph)?
            } else {
                vec![Op::Match(self.match_clause(
                    false,
                    pats,
                    where_,
                    &mut branch_scope,
                )?)]
            };
            for (k, v) in branch_scope {
                merged.entry(k).or_insert(v);
            }
            // A branch whose label tests fail for its labels matches nothing.
            let never = virtual_part
                && where_.is_some_and(|w| {
                    let known = known_labels(run, catalog, pats, cl);
                    matches!(fold_labels(w, &known), Expr::Literal(Value::Bool(false)))
                });
            if never {
                continue;
            }
            for v in self.virtual_vars.difference(&virtual_before) {
                *virtual_in.entry(v.clone()).or_default() += 1;
            }
            branches.push(ops);
        }
        self.virtual_vars = virtual_before;
        for (v, n) in virtual_in {
            if n < branches.len() {
                self.mixed_vars.insert(v.clone());
            }
            self.virtual_vars.insert(v);
        }
        let binds: Vec<usize> = merged
            .keys()
            .filter(|k| !before.contains_key(*k) && !k.starts_with(' '))
            .filter_map(|k| self.vars.slot(k))
            .collect();
        merged.retain(|k, _| !k.starts_with(' ') || before.contains_key(k));
        *scope = merged;
        if branches.is_empty() {
            // Nothing can match: an OPTIONAL MATCH still keeps its rows.
            return Ok(vec![Op::Alternatives(Box::new(AlternativesPlan {
                branches,
                optional,
                binds,
            }))]);
        }
        if branches.len() == 1 && !optional {
            return Ok(branches.pop().expect("one branch"));
        }
        Ok(vec![Op::Alternatives(Box::new(AlternativesPlan {
            branches,
            optional,
            binds,
        }))])
    }

    /// Whether a completion's backings agree along every hop; orients the undirected links
    /// (a link is stored to virtual, so only one orientation can match) and drops a link
    /// whose labelled ends name other labels (it matches nothing).
    fn consistent(&self, pats: &mut [Pattern], cl: &[Classified]) -> bool {
        for (p, (nodes, hops)) in pats.iter_mut().zip(cl) {
            let labels: Vec<Vec<String>> = node_pats(p).map(|n| n.labels.clone()).collect();
            for (i, h) in hops.iter().enumerate() {
                let (l, r) = (nodes[i], nodes[i + 1]);
                match h {
                    Some(Hop::Stored) if l != Some(Back::Stored) || r != Some(Back::Stored) => {
                        return false
                    }
                    Some(Hop::Virtual) if l != Some(Back::Virtual) || r != Some(Back::Virtual) => {
                        return false
                    }
                    Some(Hop::Link {
                        stored_is_source,
                        stored_label,
                    }) => {
                        let left_stored = match (l, r) {
                            (Some(Back::Stored), Some(Back::Virtual)) => true,
                            (Some(Back::Virtual), Some(Back::Stored)) => false,
                            _ => return false,
                        };
                        let (stored_at, virtual_at) =
                            if left_stored { (i, i + 1) } else { (i + 1, i) };
                        if !labels[stored_at].is_empty()
                            && !labels[stored_at].contains(stored_label)
                        {
                            return false;
                        }
                        let rel = &mut p.hops[i].0;
                        if let (Some(t), false) = (rel.types.first(), labels[virtual_at].is_empty())
                        {
                            let virtual_label =
                                match self.ctx.hybrid.and_then(|run| run.rel_type(t)) {
                                    Some(AttachedType::Link { virtual_label, .. }) => virtual_label,
                                    _ => return false,
                                };
                            if !labels[virtual_at].contains(&virtual_label) {
                                return false;
                            }
                        }
                        // Out walks left to right: left is the source.
                        let want = if left_stored == *stored_is_source {
                            Direction::Out
                        } else {
                            Direction::In
                        };
                        match rel.direction {
                            Direction::Both => rel.direction = want,
                            d if d != want => return false,
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
        true
    }

    /// Plans a `MATCH` whose every node and hop has a backing: stored patterns and one island
    /// on attached graph `graph` (`None`: the graph its names belong to).
    fn split(
        &mut self,
        optional: bool,
        patterns: &[Pattern],
        classified: &[Classified],
        where_: Option<&Expr>,
        scope: &mut Scope,
        graph: Option<usize>,
    ) -> Result<Vec<Op>, ExecError> {
        let Some(run) = self.ctx.hybrid else {
            return Err(ExecError::Semantic(
                "a hybrid MATCH outside a hybrid graph".into(),
            ));
        };
        if let Some((pi, i)) = cross_cut(run, patterns, classified) {
            return self.split_at(optional, patterns, classified, (pi, i), where_, scope);
        }
        // Split each pattern into stored chains and island chains.
        let mut stored_patterns: Vec<Pattern> = vec![];
        let mut island: Vec<Pattern> = vec![];
        // The links' stored ends (stored pattern node, var): at most two distinct nodes.
        let mut bounds: Vec<(NodePat, String)> = vec![];
        // Per link: its relationship variable, whether the stored end is its source, and the
        // stored end's variable.
        let mut link_rels: Vec<(Option<String>, bool, String)> = vec![];
        // Per stored end: the property its links match (`None`: `entity_id`).
        let mut end_keys: BTreeMap<String, Option<String>> = BTreeMap::new();
        let name = |this: &mut Self, prefix: &str| {
            this.hidden += 1;
            format!(" {prefix}{}", this.hidden)
        };
        for (p, (nodes, hops)) in patterns.iter().zip(classified) {
            if p.path.is_some()
                && (nodes.contains(&Some(Back::Virtual))
                    || hops.iter().any(|h| h != &Some(Hop::Stored)))
            {
                return Err(unsupported("a path variable through a virtual island"));
            }
            let mut pats: Vec<NodePat> = node_pats(p).cloned().collect();
            // Name the boundary of a link so both sides can refer to it.
            for (i, h) in hops.iter().enumerate() {
                if let Some(Hop::Link {
                    stored_is_source,
                    stored_label,
                }) = h
                {
                    if link_rels.len() == 2 {
                        return Err(unsupported("more than two links in a MATCH"));
                    }
                    let stored_index = if nodes[i] == Some(Back::Stored) {
                        i
                    } else {
                        i + 1
                    };
                    if pats[stored_index].var.is_none() {
                        pats[stored_index].var = Some(name(self, "bwb"));
                    }
                    if pats[stored_index].labels.is_empty() {
                        pats[stored_index].labels = vec![stored_label.clone()];
                    }
                    let n = pats[stored_index].clone();
                    let var = n.var.clone().expect("named above");
                    if n.labels.len() != 1 {
                        return Err(unsupported("a link endpoint without its stored label"));
                    }
                    match bounds.iter().find(|(_, v)| *v == var) {
                        Some((b, _)) if b.labels != n.labels => {
                            return Err(unsupported("a stored node linked under two labels"))
                        }
                        Some(_) => {}
                        None => bounds.push((n, var.clone())),
                    }
                    let key = link_key(run, &p.hops[i].0);
                    if end_keys
                        .insert(var.clone(), key.clone())
                        .is_some_and(|k| k != key)
                    {
                        // One fragment compares both links' columns: they must key it alike
                        // (a path through it is cut there instead).
                        return Err(unsupported(
                            "a stored node reached by two links that match different properties",
                        ));
                    }
                    link_rels.push((p.hops[i].0.var.clone(), *stored_is_source, var));
                }
            }
            // Stored chains: maximal runs of stored hops; lone stored nodes stay as patterns.
            let mut start = 0;
            let mut covered = vec![false; pats.len()];
            while start <= hops.len() {
                let mut end = start;
                while end < hops.len() && hops[end] == Some(Hop::Stored) {
                    end += 1;
                }
                if end > start {
                    stored_patterns.push(Pattern {
                        shortest: None,
                        path: p.path.clone(),
                        start: pats[start].clone(),
                        hops: (start..end)
                            .map(|h| (p.hops[h].0.clone(), pats[h + 1].clone()))
                            .collect(),
                    });
                    for c in covered.iter_mut().take(end + 1).skip(start) {
                        *c = true;
                    }
                }
                start = end + 1;
            }
            for (i, n) in pats.iter().enumerate() {
                if nodes[i] == Some(Back::Stored) && !covered[i] {
                    stored_patterns.push(Pattern {
                        shortest: None,
                        path: None,
                        start: n.clone(),
                        hops: vec![],
                    });
                }
            }
            // Island chains: maximal runs of virtual or link hops, plus lone virtual nodes.
            let mut start = 0;
            let mut in_island = vec![false; pats.len()];
            while start < hops.len() {
                if hops[start] == Some(Hop::Stored) {
                    start += 1;
                    continue;
                }
                let mut end = start;
                while end < hops.len() && hops[end] != Some(Hop::Stored) {
                    end += 1;
                }
                let mut chain_nodes: Vec<NodePat> =
                    (start..=end).map(|i| pats[i].clone()).collect();
                for (k, n) in chain_nodes.iter_mut().enumerate() {
                    in_island[start + k] = true;
                    if nodes[start + k] == Some(Back::Stored) {
                        // The boundary inside the fragment: its label only.
                        n.props.clear();
                    } else if n.var.is_none() {
                        n.var = Some(name(self, "bwv"));
                    }
                }
                let mut chain = Pattern {
                    shortest: None,
                    path: None,
                    start: chain_nodes[0].clone(),
                    hops: (start..end)
                        .map(|h| (p.hops[h].0.clone(), chain_nodes[h - start + 1].clone()))
                        .collect(),
                };
                // The translator reaches a stored endpoint through its link only: a chain never
                // starts on one. Stored at both ends: two patterns from the first virtual node.
                if nodes[start] == Some(Back::Stored) && nodes[end] == Some(Back::Stored) {
                    let k = (start..=end)
                        .position(|i| nodes[i] == Some(Back::Virtual))
                        .expect("a link reaches a virtual node");
                    island.push(reversed(&Pattern {
                        shortest: None,
                        path: None,
                        start: chain.start.clone(),
                        hops: chain.hops[..k].to_vec(),
                    }));
                    chain = Pattern {
                        shortest: None,
                        path: None,
                        start: chain_nodes[k].clone(),
                        hops: chain.hops[k..].to_vec(),
                    };
                } else if nodes[start] == Some(Back::Stored) {
                    chain = reversed(&chain);
                }
                island.push(chain);
                start = end;
            }
            for (i, n) in pats.iter().enumerate() {
                if nodes[i] == Some(Back::Virtual) && !in_island[i] {
                    let mut n = n.clone();
                    if n.var.is_none() {
                        n.var = Some(name(self, "bwv"));
                    }
                    island.push(Pattern {
                        shortest: None,
                        path: None,
                        start: n,
                        hops: vec![],
                    });
                }
            }
        }
        // Two stored ends: the boundary (the bind join's key, or the probed one) is the end
        // bound earlier or anchored by properties; the other is probed by key per fragment row.
        if let [(a, va), (b, vb)] = bounds.as_slice() {
            let rank = |n: &NodePat, v: &String| (scope.contains_key(v), !n.props.is_empty());
            if rank(b, vb) > rank(a, va) {
                bounds.swap(0, 1);
            }
        }
        let extra = bounds.get(1).cloned();
        let boundary = bounds.into_iter().next();
        let boundary_var = boundary.as_ref().map(|(_, v)| v.clone());
        let extra_var = extra.as_ref().map(|(_, v)| v.clone());
        let extra_bound = extra_var.as_ref().is_some_and(|v| scope.contains_key(v));
        // Stored patterns that read the other end run once the fragment bound it; its lone
        // label pattern is the probe itself.
        let mut late_patterns = vec![];
        if let Some((n, v)) = &extra {
            let reads = |p: &Pattern| node_pats(p).any(|x| x.var.as_ref() == Some(v));
            stored_patterns.retain(|p| {
                !(p.hops.is_empty()
                    && reads(p)
                    && p.start.props.is_empty()
                    && p.start.labels == n.labels)
            });
            (late_patterns, stored_patterns) = stored_patterns.into_iter().partition(reads);
        }
        // Island variables: virtual nodes and relationships (not the stored ends).
        let mut island_vars: Vec<(String, Kind)> = vec![];
        for p in &island {
            for n in node_pats(p) {
                if let Some(v) = &n.var {
                    if Some(v) != boundary_var.as_ref()
                        && Some(v) != extra_var.as_ref()
                        && !island_vars.iter().any(|(x, _)| x == v)
                    {
                        if scope.contains_key(v) {
                            return Err(unsupported(format!(
                                "virtual variable {v} bound by an earlier clause"
                            )));
                        }
                        island_vars.push((v.clone(), Kind::Node));
                    }
                }
                for (k, e) in &n.props {
                    if !is_const(e) {
                        return Err(unsupported(format!(
                            "a non-constant property {k} on a virtual node"
                        )));
                    }
                }
            }
            for (r, _) in &p.hops {
                if let Some(v) = &r.var {
                    if scope.contains_key(v) {
                        return Err(unsupported(format!(
                            "relationship {v} bound by an earlier clause"
                        )));
                    }
                    island_vars.push((v.clone(), Kind::Rel));
                }
                if r.props.iter().any(|(_, e)| !is_const(e)) {
                    return Err(unsupported(
                        "a non-constant property on a virtual relationship",
                    ));
                }
            }
        }
        // A named relationship needs its endpoints returned; every island node already has a
        // variable, so the fragment returns them all.
        let before = scope.clone();
        for (v, k) in &island_vars {
            scope.insert(v.clone(), *k);
            if *k == Kind::Node {
                self.virtual_vars.insert(v.clone());
            }
        }
        // Stored pattern variables enter the scope through `match_clause` below; check the
        // WHERE against the full scope first.
        let mut full = scope.clone();
        if let Some(v) = &extra_var {
            full.entry(v.clone()).or_insert(Kind::Node);
        }
        for p in stored_patterns.iter().chain(&late_patterns) {
            for n in node_pats(p) {
                if let Some(v) = &n.var {
                    full.entry(v.clone()).or_insert(Kind::Node);
                }
            }
            for (r, _) in &p.hops {
                if let Some(v) = &r.var {
                    full.entry(v.clone()).or_insert(if r.length.is_some() {
                        Kind::RelList
                    } else {
                        Kind::Rel
                    });
                }
            }
            if let Some(path) = &p.path {
                full.entry(path.clone()).or_insert(Kind::Path);
            }
        }
        let mut conjunct_list = vec![];
        if let Some(predicate) = where_ {
            self.predicate(predicate, &full)?;
            // Label tests of single-label virtual nodes are decided here: what is left may be
            // pushable, and a fragment with no local filter can carry a LIMIT.
            let known = known_labels(run, self.ctx.catalog, patterns, classified);
            conjuncts_of(fold_labels(predicate, &known), &mut conjunct_list);
            conjunct_list.retain(|c| !matches!(c, Expr::Literal(Value::Bool(true))));
        }
        let island_set: BTreeSet<String> = island_vars.iter().map(|(v, _)| v.clone()).collect();
        let mut pushed = vec![];
        let mut local = vec![];
        for c in conjunct_list {
            let mut free = BTreeSet::new();
            free_vars(&c, &mut free);
            if !free.is_empty() && free.is_subset(&island_set) && pushable(&c, &island_set) {
                pushed.push(c);
            } else {
                local.push(c);
            }
        }
        // Variables bound only after the fragment: the other stored end and what the stored
        // patterns reading it add.
        let mut late: BTreeSet<String> = BTreeSet::new();
        if let Some(v) = &extra_var {
            if !extra_bound {
                late.insert(v.clone());
            }
            let early: BTreeSet<&String> = stored_patterns
                .iter()
                .flat_map(|p| {
                    node_pats(p)
                        .filter_map(|n| n.var.as_ref())
                        .chain(p.hops.iter().filter_map(|(r, _)| r.var.as_ref()))
                })
                .collect();
            for p in &late_patterns {
                let vars = node_pats(p)
                    .filter_map(|n| n.var.as_ref())
                    .chain(p.hops.iter().filter_map(|(r, _)| r.var.as_ref()))
                    .chain(p.path.as_ref());
                for v in vars {
                    if !before.contains_key(v) && !early.contains(v) {
                        late.insert(v.clone());
                    }
                }
            }
        }
        // Rule 4: the start side.
        let bound_before = boundary_var
            .as_ref()
            .is_some_and(|v| before.contains_key(v));
        let bind = match &boundary {
            None => false,
            Some(_) if bound_before => true,
            Some(_) => {
                // The trial sees the WHERE conjuncts on stored variables, so an anchor written
                // as `WHERE c.entity_id = $k` counts like `{entity_id: $k}`.
                let stored_names: BTreeSet<&String> = full
                    .keys()
                    .filter(|k| !island_set.contains(*k) && !late.contains(*k))
                    .collect();
                let stored_only: Vec<Expr> = local
                    .iter()
                    .filter(|c| {
                        let mut free = BTreeSet::new();
                        free_vars(c, &mut free);
                        free.iter().all(|v| stored_names.contains(v))
                    })
                    .cloned()
                    .collect();
                let mut trial = before.clone();
                let plan = self.match_clause(
                    false,
                    &stored_patterns,
                    and_all(stored_only).as_ref(),
                    &mut trial,
                )?;
                let anchored = plan.steps.first().is_some_and(
                    |s| matches!(&s.kind, StepKind::Anchor(n) if n.access.score() <= 4),
                );
                // 4.1 a stored anchor; 4.2 a pushed filter on the island; 4.3 (sizes) is not
                // estimated in M1: the stored side starts.
                anchored || pushed.is_empty()
            }
        };
        // OPTIONAL MATCH: the island is optional for rows whose stored side is already bound;
        // new stored variables would need the whole pattern optional at once.
        if optional
            && !stored_patterns.iter().chain(&late_patterns).all(|p| {
                p.hops.is_empty()
                    && p.start.props.is_empty()
                    && p.start.var.as_ref().is_some_and(|v| before.contains_key(v))
            })
        {
            return Err(unsupported(
                "OPTIONAL MATCH binding new stored and virtual variables together",
            ));
        }
        if optional {
            stored_patterns.clear();
            late_patterns.clear();
        }
        // The fragment query.
        let mut items = vec![];
        if let Some(v) = &boundary_var {
            items.push(return_item(
                Expr::Prop(Box::new(Expr::Var(v.clone())), "entity_id".into()),
                "bw_key",
            ));
        }
        if let Some(v) = &extra_var {
            items.push(return_item(
                Expr::Prop(Box::new(Expr::Var(v.clone())), "entity_id".into()),
                "bw_key2",
            ));
        }
        let mut outputs = vec![];
        let mut links = vec![];
        let mut binds = vec![];
        for (v, _) in &island_vars {
            let slot = if v.starts_with(' ') {
                None
            } else {
                Some(self.vars.add(v))
            };
            for (rv, stored_is_source, end) in &link_rels {
                if rv.as_ref() == Some(v) {
                    links.push((
                        outputs.len(),
                        *stored_is_source,
                        Some(end) == extra_var.as_ref(),
                    ));
                }
            }
            if let Some(s) = slot {
                binds.push(s);
            }
            outputs.push(slot);
            items.push(return_item(Expr::Var(v.clone()), v));
        }
        let pushed_count = pushed.len();
        let graph = island_graph(run, self.ctx.catalog, &island, boundary_var.as_deref())?
            .or(graph)
            .unwrap_or(0);
        let ends: BTreeSet<String> = boundary_var.iter().chain(&extra_var).cloned().collect();
        let projection = self.island_projection(&island, &ends);
        let query = Query {
            clauses: vec![
                Clause::Match {
                    optional: false,
                    patterns: island,
                    where_: and_all(pushed),
                },
                Clause::Return(Projection {
                    distinct: false,
                    star: false,
                    items,
                    order: vec![],
                    skip: None,
                    limit: None,
                    where_: None,
                }),
            ],
            unions: vec![],
        };
        let id = self.remotes;
        self.remotes += 1;
        let mut remote = RemotePlan {
            id,
            query,
            boundary: None,
            bind,
            outputs,
            links,
            extra: None,
            optional,
            binds,
            filter: vec![],
            pushed: pushed_count,
            first_batch: FIRST_BATCH,
            island: island_vars.iter().map(|(v, _)| v.clone()).collect(),
            projection,
            partial: vec![],
            graph,
            later: false,
            semi: None,
        };
        // The other stored end: probed by key per fragment row, compared when bound earlier.
        if let Some((n, var)) = &extra {
            let slot = self.vars.add(var);
            if !extra_bound {
                remote.binds.push(slot);
                scope.insert(var.clone(), Kind::Node);
            }
            remote.extra = Some(Extra {
                end: Boundary {
                    slot,
                    var: var.clone(),
                    label: n.labels[0].clone(),
                    key: end_keys.get(var).cloned().flatten(),
                },
                bound: extra_bound,
            });
        }
        let mut ops = vec![];
        match (&boundary, bind) {
            (Some((_, var)), true) => {
                // Stored first, then the bind join; conjuncts on stored variables only run in
                // the stored match, the rest after the island is bound (and after the stored
                // patterns reading the other end, when there are some).
                let stored_names: BTreeSet<String> = full
                    .keys()
                    .filter(|k| !island_set.contains(*k) && !late.contains(*k))
                    .cloned()
                    .collect();
                let (stored_only, rest): (Vec<Expr>, Vec<Expr>) =
                    local.into_iter().partition(|c| {
                        let mut free = BTreeSet::new();
                        free_vars(c, &mut free);
                        free.is_subset(&stored_names)
                    });
                if !stored_patterns.is_empty() {
                    ops.push(Op::Match(self.match_clause(
                        false,
                        &stored_patterns,
                        and_all(stored_only).as_ref(),
                        scope,
                    )?));
                } else if !stored_only.is_empty() {
                    remote.filter.extend(stored_only);
                }
                let slot = self.vars.slot(var).expect("the boundary has a slot");
                remote.boundary = Some(Boundary {
                    slot,
                    var: var.clone(),
                    label: boundary.as_ref().expect("checked").0.labels[0].clone(),
                    key: end_keys.get(var).cloned().flatten(),
                });
                if late_patterns.is_empty() {
                    remote.filter.extend(rest);
                    ops.push(Op::Remote(Box::new(remote)));
                } else {
                    ops.push(Op::Remote(Box::new(remote)));
                    ops.push(Op::Match(self.match_clause(
                        false,
                        &late_patterns,
                        and_all(rest).as_ref(),
                        scope,
                    )?));
                }
            }
            (Some((n, var)), false) => {
                // Virtual anchor: the fragment first, the boundary probed by key, then the
                // stored patterns with the boundary bound.
                let slot = self.vars.add(var);
                remote.boundary = Some(Boundary {
                    slot,
                    var: var.clone(),
                    label: n.labels[0].clone(),
                    key: end_keys.get(var).cloned().flatten(),
                });
                remote.binds.push(slot);
                scope.insert(var.clone(), Kind::Node);
                ops.push(Op::Remote(Box::new(remote)));
                stored_patterns.extend(late_patterns);
                ops.push(Op::Match(self.match_clause(
                    false,
                    &stored_patterns,
                    and_all(local).as_ref(),
                    scope,
                )?));
            }
            (None, _) => {
                // An island without a link: the fragment once per input row, then any stored
                // patterns (a cross product), then the conjuncts.
                if stored_patterns.is_empty() {
                    remote.filter = local;
                    ops.push(Op::Remote(Box::new(remote)));
                } else {
                    ops.push(Op::Remote(Box::new(remote)));
                    ops.push(Op::Match(self.match_clause(
                        false,
                        &stored_patterns,
                        and_all(local).as_ref(),
                        scope,
                    )?));
                }
            }
        }
        for v in boundary_var.iter().chain(&extra_var) {
            if v.starts_with(' ') {
                scope.remove(v);
            }
        }
        Ok(ops)
    }
}

/// A stored node between links of two attached graphs (virtual, stored, virtual): `(pattern,
/// node)`. One fragment reads one attached graph, so the `MATCH` is cut there.
fn cross_cut(run: &Run, patterns: &[Pattern], classified: &[Classified]) -> Option<(usize, usize)> {
    let owner = |r: &RelPat| r.types.first().and_then(|t| run.owner(t));
    for (pi, (p, (nodes, hops))) in patterns.iter().zip(classified).enumerate() {
        for i in 1..hops.len() {
            let links = matches!(hops[i - 1], Some(Hop::Link { .. }))
                && matches!(hops[i], Some(Hop::Link { .. }));
            let (a, b) = (&p.hops[i - 1].0, &p.hops[i].0);
            if links
                && nodes[i] == Some(Back::Stored)
                && (owner(a) != owner(b) || link_key(run, a) != link_key(run, b))
            {
                return Some((pi, i));
            }
        }
    }
    None
}

/// The stored property a link hop matches its stored end by (`None`: `entity_id`).
fn link_key(run: &Run, r: &RelPat) -> Option<String> {
    match r.types.first().and_then(|t| run.rel_type(t)) {
        Some(AttachedType::Link { stored_key, .. }) => stored_key,
        _ => None,
    }
}

/// Whether `patterns` cut at their [`cross_cut`] leave each part naming at most one attached
/// graph ([`Planner::split_at`] plans the parts as two `MATCH`es).
fn cuts_into_one_graph_each(
    run: &Run,
    patterns: &[Pattern],
    classified: &[Classified],
    names_graph: impl Fn(&[Pattern], &[Classified]) -> Result<Option<usize>, ()>,
) -> bool {
    let Some((pi, i)) = cross_cut(run, patterns, classified) else {
        return false;
    };
    let p = &patterns[pi];
    let (nodes, hops) = &classified[pi];
    let mut first = patterns.to_vec();
    first[pi].hops.truncate(i);
    let mut first_cl = classified.to_vec();
    first_cl[pi] = (nodes[..=i].to_vec(), hops[..i].to_vec());
    let tail = Pattern {
        shortest: None,
        path: None,
        start: p.hops[i - 1].1.clone(),
        hops: p.hops[i..].to_vec(),
    };
    let tail_cl = (nodes[i..].to_vec(), hops[i..].to_vec());
    names_graph(&first, &first_cl).is_ok()
        && names_graph(std::slice::from_ref(&tail), std::slice::from_ref(&tail_cl)).is_ok()
}

impl Planner<'_, '_, '_> {
    /// Plans a `MATCH` cut at stored node `i` of pattern `pi` ([`cross_cut`]): the part up to
    /// the node, then the rest as a bind join from it. Relationships of the two parts are of
    /// different attached graphs (the rest has no stored one), so they never repeat.
    fn split_at(
        &mut self,
        optional: bool,
        patterns: &[Pattern],
        classified: &[Classified],
        (pi, i): (usize, usize),
        where_: Option<&Expr>,
        scope: &mut Scope,
    ) -> Result<Vec<Op>, ExecError> {
        if optional {
            return Err(unsupported(
                "OPTIONAL MATCH through links of two attached graphs",
            ));
        }
        let p = &patterns[pi];
        if p.path.is_some() {
            return Err(unsupported("a path variable through a virtual island"));
        }
        let mut middle = p.hops[i - 1].1.clone();
        let hidden = middle.var.is_none();
        if hidden {
            self.hidden += 1;
            middle.var = Some(format!(" bwc{}", self.hidden));
        }
        let var = middle.var.clone().expect("named above");
        let mut head_hops = p.hops[..i].to_vec();
        head_hops[i - 1].1 = middle.clone();
        let tail = Pattern {
            shortest: None,
            path: None,
            start: middle,
            hops: p.hops[i..].to_vec(),
        };
        let (nodes, hops) = &classified[pi];
        let mut first = patterns.to_vec();
        first[pi] = Pattern {
            shortest: None,
            path: None,
            start: p.start.clone(),
            hops: head_hops,
        };
        let mut first_cl = classified.to_vec();
        first_cl[pi] = (nodes[..=i].to_vec(), hops[..i].to_vec());
        let rest_cl = vec![(nodes[i..].to_vec(), hops[i..].to_vec())];
        // Conjuncts reading the rest's variables wait for it.
        let mut later_vars = BTreeSet::new();
        for n in node_pats(&tail).skip(1) {
            later_vars.extend(n.var.clone());
        }
        later_vars.extend(tail.hops.iter().filter_map(|(r, _)| r.var.clone()));
        let mut conjuncts = vec![];
        if let Some(w) = where_ {
            conjuncts_of(w.clone(), &mut conjuncts);
        }
        let (rest_where, first_where): (Vec<Expr>, Vec<Expr>) =
            conjuncts.into_iter().partition(|c| reads(c, &later_vars));
        let mut ops = self.split(
            false,
            &first,
            &first_cl,
            and_all(first_where).as_ref(),
            scope,
            None,
        )?;
        if hidden {
            scope.insert(var.clone(), Kind::Node);
        }
        ops.extend(self.split(
            false,
            std::slice::from_ref(&tail),
            &rest_cl,
            and_all(rest_where).as_ref(),
            scope,
            None,
        )?);
        if hidden {
            scope.remove(&var);
        }
        Ok(ops)
    }

    /// Per label and type of an island, the properties its fragment must return: what the
    /// query reads of each variable, plus the island's own pattern properties (they filter in
    /// SQL). Nothing is trimmed when a node has no label or a hop no type (its table is the
    /// translator's to infer), or for a label read whole anywhere in the island.
    fn island_projection(&self, island: &[Pattern], ends: &BTreeSet<String>) -> Kept {
        let mut keep: Kept = BTreeMap::new();
        let mut whole = BTreeSet::new();
        let mut add = |names: &[String], var: Option<&String>, props: &[(String, Expr)]| {
            let need = var.map_or(Some(BTreeSet::new()), |v| self.needs.of(v));
            for name in names {
                let set = keep.entry(name.clone()).or_default();
                set.extend(props.iter().map(|(k, _)| k.clone()));
                match &need {
                    Some(n) => set.extend(n.iter().cloned()),
                    None => {
                        whole.insert(name.clone());
                    }
                }
            }
        };
        for p in island {
            for n in node_pats(p) {
                if n.var.as_ref().is_some_and(|v| ends.contains(v)) {
                    continue;
                }
                if n.labels.len() != 1 {
                    return BTreeMap::new();
                }
                add(&n.labels, n.var.as_ref(), &n.props);
            }
            for (r, _) in &p.hops {
                if r.types.is_empty() {
                    return BTreeMap::new();
                }
                add(&r.types, r.var.as_ref(), &r.props);
            }
        }
        keep.retain(|name, _| !whole.contains(name));
        keep
    }

    /// Rule 7: a remote operator whose rows only feed an aggregation grouped by stored values
    /// returns per-key partial aggregates instead of rows, and the aggregation folds them in.
    /// The aggregation must follow it directly (a bind join), or after stored matches that only
    /// filter the probed boundary (a virtual anchor); the operator has no local filter; no
    /// grouping key reads the island; every aggregate is `count`, `sum`, `avg`, `min` or `max`
    /// of an island variable or property (`DISTINCT` too).
    pub(super) fn push_aggregates(&mut self, ops: &mut Vec<Op>) {
        // Two sources or more first: rule 7 would make the last of them partial on its own.
        for i in 0..ops.len() {
            self.semi_join(ops, i, 2);
        }
        let mut i = 0;
        while i < ops.len() {
            if self.push_aggregate(ops, i) && self.flip_to_anchor(ops, i) {
                ops.remove(i - 1);
                continue;
            }
            i += 1;
        }
        // One source whose aggregate rule 7 could not fold (a `DISTINCT` of the stored node).
        for i in 0..ops.len() {
            self.semi_join(ops, i, 1);
        }
    }

    /// A cross-source semi join: from `i`, a scan of every stored node of a label (or a virtual
    /// anchor probing it), then remote operators each joining that node to one island, then an
    /// aggregation (or `DISTINCT`) that reads only the stored node: what each island adds is
    /// how often the node matched. `count(*)` and `count` of an island variable fold that
    /// number; an aggregate that ignores repeats (`DISTINCT`, `min`, `max`) reads the node.
    /// Each island then becomes a keyless fragment grouped by its link key with a count, and
    /// the operators become one ([`semi`]). At least `min` islands; otherwise nothing changes.
    fn semi_join(&mut self, ops: &mut Vec<Op>, i: usize, min: usize) -> bool {
        // A lone label anchor of the stored node: a scan of all of it, or a check of it bound.
        let anchor_of = |m: &MatchPlan, bound: bool| -> Option<(usize, String)> {
            let [Step {
                kind: StepKind::Anchor(n),
                filters,
            }] = m.steps.as_slice()
            else {
                return None;
            };
            let ok = !m.optional
                && m.pre.is_empty()
                && filters.is_empty()
                && n.props.is_empty()
                && n.bound == bound
                && n.labels.len() == 1
                && (bound || (m.binds == [n.slot] && matches!(n.access, Access::Scan)));
            ok.then(|| (n.slot, n.labels[0].clone()))
        };
        let joins = |r: &RemotePlan, slot: usize, label: &str| {
            r.boundary
                .as_ref()
                .is_some_and(|b| b.slot == slot && b.label == label)
                && r.extra.is_none()
                && r.filter.is_empty()
                && !r.optional
                && r.partial.is_empty()
                && r.semi.is_none()
                && !r.later
        };
        let (slot, label, mut j, mut plans) = match ops.get(i) {
            Some(Op::Match(m)) => match anchor_of(m, false) {
                Some((slot, label)) => (slot, label, i + 1, vec![]),
                None => return false,
            },
            // A virtual anchor (its island had a pushed filter).
            Some(Op::Remote(r)) if !r.bind => {
                let Some(b) = &r.boundary else { return false };
                let (slot, label) = (b.slot, b.label.clone());
                if !joins(r, slot, &label) {
                    return false;
                }
                (slot, label, i + 1, vec![i])
            }
            _ => return false,
        };
        // Bind joins on the node, and the label checks of the node bound (the probe makes them).
        loop {
            match ops.get(j) {
                Some(Op::Remote(r)) if r.bind && joins(r, slot, &label) => plans.push(j),
                Some(Op::Match(m))
                    if anchor_of(m, true).is_some_and(|(s, l)| s == slot && l == label) => {}
                _ => break,
            }
            j += 1;
        }
        if plans.len() < min.max(1) {
            return false;
        }
        let island: BTreeSet<String> = plans
            .iter()
            .flat_map(|&k| match &ops[k] {
                Op::Remote(r) => r.island.clone(),
                _ => vec![],
            })
            .collect();
        // Which aggregates count matches: the rest must not read an island.
        let mut counts = vec![];
        {
            let Some(Op::Project(p)) = ops.get(j) else {
                return false;
            };
            let after = p.order.iter().map(|(e, _)| e).chain(&p.where_);
            if after.into_iter().any(|e| reads(e, &island)) {
                return false;
            }
            match &p.aggregate {
                Some(agg) => {
                    if agg.keys.iter().any(|&k| reads(&p.items[k].0, &island)) {
                        return false;
                    }
                    for (n, s) in agg.aggs.iter().enumerate() {
                        let counted = s.func == "count"
                            && !s.distinct
                            && s.arg
                                .as_ref()
                                .is_none_or(|a| matches!(a, Expr::Var(v) if island.contains(v)));
                        let repeats_ignored = (s.distinct
                            || matches!(s.func.as_str(), "min" | "max"))
                            && s.arg.as_ref().is_some_and(|a| !reads(a, &island));
                        if s.partial.is_some() || !(counted || repeats_ignored) {
                            return false;
                        }
                        if counted {
                            counts.push(n);
                        }
                    }
                }
                None if p.distinct => {
                    if p.items.iter().any(|(e, _)| reads(e, &island)) {
                        return false;
                    }
                }
                None => return false,
            }
        }
        self.hidden += 1;
        let name = format!(" bwp{}", self.hidden);
        let weight = self.vars.add(&name);
        if let Some(Op::Project(p)) = ops.get_mut(j) {
            if let Some(agg) = &mut p.aggregate {
                for n in counts {
                    agg.aggs[n].arg = Some(Expr::Var(name.clone()));
                    agg.aggs[n].partial = Some(Partial::Count);
                }
            }
        }
        let mut taken: Vec<Op> = ops.splice(i..j, []).collect();
        let mut converted = vec![];
        for &k in plans.iter().rev() {
            let Op::Remote(mut r) = taken.swap_remove(k - i) else {
                unreachable!("a remote operator")
            };
            if let Some(Clause::Return(projection)) = r.query.clauses.get_mut(1) {
                projection.items.truncate(1);
                projection.items.push(return_item(Expr::CountStar, "bwp1"));
            }
            r.outputs.clear();
            r.links.clear();
            r.bind = false;
            r.binds = vec![slot, weight];
            r.partial = vec![PartialItem {
                kind: Partial::Count,
                slot: weight,
                columns: 1,
                star: true,
            }];
            converted.push(*r);
        }
        converted.reverse();
        let mut first = converted.remove(0);
        first.semi = Some(converted);
        ops.insert(i, Op::Remote(Box::new(first)));
        true
    }

    /// A bind join that now returns partial aggregates, after a `MATCH` that only scans the
    /// boundary's label (every stored node of it), over a warehouse: the fragment runs once,
    /// grouped by key at the source, and each key's stored nodes are probed (a dangling key,
    /// or a node the reader does not see, matches nothing, as in the bind join). The scan's
    /// `MATCH` at `i - 1` is then removed by the caller.
    fn flip_to_anchor(&mut self, ops: &mut [Op], i: usize) -> bool {
        let Some(run) = self.ctx.hybrid else {
            return false;
        };
        let (Some(Op::Match(m)), Some(Op::Remote(r))) =
            (i.checked_sub(1).map(|j| &ops[j]), ops.get(i))
        else {
            return false;
        };
        let Some(b) = &r.boundary else {
            return false;
        };
        let scan_only = !m.optional
            && m.pre.is_empty()
            && m.binds == [b.slot]
            && matches!(m.steps.as_slice(), [Step { kind: StepKind::Anchor(n), filters }]
                if filters.is_empty()
                    && n.slot == b.slot
                    && !n.bound
                    && n.props.is_empty()
                    && n.labels == [b.label.clone()]
                    && matches!(n.access, Access::Scan));
        if !r.bind
            || r.optional
            || r.partial.is_empty()
            || !scan_only
            || !run.aggregates_whole(r.graph)
        {
            return false;
        }
        let slot = b.slot;
        let Op::Remote(r) = &mut ops[i] else {
            unreachable!("matched above")
        };
        r.bind = false;
        if !r.binds.contains(&slot) {
            r.binds.push(slot);
        }
        true
    }

    /// Rule 7 for the remote operator at `i`, if it is one; whether it now returns partials.
    fn push_aggregate(&mut self, ops: &mut [Op], i: usize) -> bool {
        {
            let (head, tail) = ops.split_at_mut(i + 1);
            let Op::Remote(r) = &mut head[i] else {
                return false;
            };
            let island: BTreeSet<String> = r.island.iter().cloned().collect();
            let mut j = 0;
            if !r.bind {
                while j < tail.len() && filter_only(&tail[j], &island) {
                    j += 1;
                }
            }
            let Some(Op::Project(p)) = tail.get_mut(j) else {
                return false;
            };
            let Some(agg) = &mut p.aggregate else {
                return false;
            };
            if !r.filter.is_empty()
                || r.boundary.is_none()
                || r.extra.is_some()
                || !r.partial.is_empty()
            {
                return false;
            }
            if agg.keys.iter().any(|&k| reads(&p.items[k].0, &island)) {
                return false;
            }
            // A link by property is one relationship per stored node with the key: its
            // fragment knows the row, not the node, so a DISTINCT over it stays local.
            let by_property = r.boundary.as_ref().is_some_and(|b| b.key.is_some());
            let link_vars: BTreeSet<String> = r
                .links
                .iter()
                .filter_map(|(i, ..)| r.island.get(*i).cloned())
                .collect();
            if by_property
                && agg
                    .aggs
                    .iter()
                    .any(|s| s.distinct && s.arg.as_ref().is_some_and(|a| reads(a, &link_vars)))
            {
                return false;
            }
            let items = {
                let query = &r.query;
                let run = self.ctx.hybrid;
                // The source column's kind behind `var.prop`, when `var` has one label or type.
                let kind = |e: &Expr| match (e, run) {
                    (Expr::Prop(base, prop), Some(run)) => match (base.as_ref(), query) {
                        (Expr::Var(v), q) => match names_of(q, v).as_slice() {
                            [name] => run.column_kind(name, prop),
                            _ => ColumnKind::Other,
                        },
                        _ => ColumnKind::Other,
                    },
                    _ => ColumnKind::Other,
                };
                agg.aggs
                    .iter()
                    .map(|s| partial_items(s, &island, &kind))
                    .collect::<Option<Vec<_>>>()
            };
            let Some(items) = items else {
                return false;
            };
            let Some(Clause::Return(projection)) = r.query.clauses.get_mut(1) else {
                return false;
            };
            projection.items.truncate(1);
            r.outputs.clear();
            r.links.clear();
            for (spec, (kind, exprs)) in agg.aggs.iter_mut().zip(items) {
                self.hidden += 1;
                let name = format!(" bwp{}", self.hidden);
                let slot = self.vars.add(&name);
                r.partial.push(PartialItem {
                    kind,
                    slot,
                    columns: exprs.len(),
                    star: spec.arg.is_none(),
                });
                for e in exprs {
                    let alias = format!("bwp{}", projection.items.len());
                    projection.items.push(return_item(e, &alias));
                }
                spec.arg = Some(Expr::Var(name));
                spec.partial = Some(kind);
            }
        }
        true
    }
}

/// Whether `e` reads one of `vars`.
fn reads(e: &Expr, vars: &BTreeSet<String>) -> bool {
    let mut free = BTreeSet::new();
    free_vars(e, &mut free);
    !free.is_disjoint(vars)
}

/// A stored match after a virtual anchor that only checks the probed boundary: every step a
/// bound node, nothing reading the island. It keeps or drops a row, never repeats it.
fn filter_only(op: &Op, island: &BTreeSet<String>) -> bool {
    let Op::Match(m) = op else {
        return false;
    };
    !m.optional
        && !m.pre.iter().any(|e| reads(e, island))
        && m.steps.iter().all(|s| {
            matches!(&s.kind, StepKind::Anchor(n) if n.bound && !n.props.iter().any(|(_, e)| reads(e, island)))
                && !s.filters.iter().any(|e| reads(e, island))
        })
}

/// The labels or types of `var` in a fragment's patterns.
fn names_of(query: &Query, var: &str) -> Vec<String> {
    let mut out = vec![];
    for c in &query.clauses {
        if let Clause::Match { patterns, .. } = c {
            for p in patterns {
                for n in node_pats(p) {
                    if n.var.as_deref() == Some(var) {
                        out.extend(n.labels.iter().cloned());
                    }
                }
                for (r, _) in &p.hops {
                    if r.var.as_deref() == Some(var) {
                        out.extend(r.types.iter().cloned());
                    }
                }
            }
        }
    }
    out
}

/// The fragment columns that compute `spec` per key, and how they fold. `kind` gives the
/// source column behind an argument: `sum` and `avg` are pushed over numbers only and
/// `min`/`max` over numbers, text and booleans, so SQL never accepts or refuses a type the
/// row path would not (`DISTINCT` values fold through the row path's own checks).
fn partial_items(
    spec: &AggSpec,
    island: &BTreeSet<String>,
    kind: &dyn Fn(&Expr) -> ColumnKind,
) -> Option<(Partial, Vec<Expr>)> {
    let call = |name: &str, distinct: bool, arg: Expr| Expr::Call {
        name: name.into(),
        distinct,
        args: vec![arg],
    };
    let Some(arg) = &spec.arg else {
        return (spec.func == "count").then(|| (Partial::Count, vec![Expr::CountStar]));
    };
    let var = matches!(arg, Expr::Var(v) if island.contains(v));
    let prop =
        matches!(arg, Expr::Prop(b, _) if matches!(b.as_ref(), Expr::Var(v) if island.contains(v)));
    let a = || arg.clone();
    Some(match (spec.func.as_str(), spec.distinct) {
        ("count", false) if var || prop => (Partial::Count, vec![call("count", false, a())]),
        // A node or relationship is distinct by its element id.
        ("count", true) if var => (
            Partial::Distinct,
            vec![call("collect", true, call("elementid", false, a()))],
        ),
        ("count" | "sum" | "avg" | "min" | "max", true) if prop => {
            (Partial::Distinct, vec![call("collect", true, a())])
        }
        ("sum", false) if prop && kind(arg) == ColumnKind::Number => (
            Partial::Value,
            vec![call("sum", false, a()), call("count", false, a())],
        ),
        // The row path adds floats: an integer sum could overflow where it does not.
        ("avg", false) if prop && kind(arg) == ColumnKind::Number => (
            Partial::Avg,
            vec![
                call("sum", false, call("tofloat", false, a())),
                call("count", false, a()),
            ],
        ),
        ("min" | "max", false) if prop && kind(arg) != ColumnKind::Other => {
            (Partial::Value, vec![call(&spec.func, false, a())])
        }
        _ => return None,
    })
}

fn conjuncts_of(e: Expr, out: &mut Vec<Expr>) {
    match e {
        Expr::And(a, b) => {
            conjuncts_of(*a, out);
            conjuncts_of(*b, out);
        }
        e => out.push(e),
    }
}

/// Rule 6: a bind join starts with a small batch only when a later `LIMIT` without `ORDER BY`
/// or aggregation can stop the pipeline; otherwise its first batch is a full one.
pub(super) fn tune(plan: &mut Plan) {
    for part in &mut plan.parts {
        tune_ops(&mut part.ops, false, false);
        push_limits(&mut part.ops);
    }
}

/// A `LIMIT` without `ORDER BY`, `DISTINCT`, aggregate or `WHERE` right after a fragment that
/// is the whole of its branch (no stored part, no local filter): the fragment returns at most
/// that many rows, so a warehouse table's scan carries the `LIMIT` (rule of the virtual graph's
/// single table). The rows the LIMIT keeps stay any of the matches, as Cypher allows.
fn push_limits(ops: &mut [Op]) {
    for i in 0..ops.len().saturating_sub(1) {
        let (head, tail) = ops.split_at_mut(i + 1);
        let Some(Op::Project(p)) = tail.first() else {
            continue;
        };
        let plain = p.order.is_empty()
            && p.aggregate.is_none()
            && !p.distinct
            && p.where_.is_none()
            && p.skip.is_none();
        let Some(limit) = p.limit.clone().filter(|_| plain) else {
            continue;
        };
        let set = |r: &mut RemotePlan| {
            if r.bind
                || r.boundary.is_some()
                || !r.filter.is_empty()
                || !r.partial.is_empty()
                || r.optional
            {
                return;
            }
            if let Some(Clause::Return(ret)) = r.query.clauses.get_mut(1) {
                ret.limit = Some(limit.clone());
            }
        };
        match &mut head[i] {
            Op::Remote(r) => set(r),
            Op::Alternatives(a) if !a.optional => {
                for branch in &mut a.branches {
                    if let [Op::Remote(r)] = branch.as_mut_slice() {
                        set(r);
                    }
                }
            }
            _ => {}
        }
    }
}

/// [`tune`] over `ops`; `stops` and `later` say what follows them (outside an alternative).
fn tune_ops(ops: &mut [Op], stops_after: bool, later_after: bool) {
    for i in 0..ops.len() {
        let (head, tail) = ops.split_at_mut(i + 1);
        let stops = stops_after
            || tail.iter().any(|op| {
                matches!(op, Op::Project(p) if p.limit.is_some() && p.order.is_empty() && p.aggregate.is_none())
            });
        match &mut head[i] {
            Op::Remote(r) => {
                r.first_batch = if stops { FIRST_BATCH } else { BATCH };
                r.later |= later_after;
            }
            Op::Alternatives(a) => {
                let later = later_after || tail.iter().any(has_remote);
                for branch in &mut a.branches {
                    tune_ops(branch, stops, later);
                }
            }
            _ => {}
        }
    }
}

/// Refuses an online catalog change (`db.createLabel`, `db.createRelationshipType`) that
/// would give the stored graph a name of the attached graph.
pub(super) fn check_catalog_change(
    run: &Run,
    query: &Query,
    params: &BTreeMap<String, Value>,
) -> Result<(), ExecError> {
    for c in &query.clauses {
        let Clause::Call { name, args, .. } = c else {
            continue;
        };
        if name != "db.createLabel" && name != "db.createRelationshipType" {
            continue;
        }
        let new = match args.first() {
            Some(Expr::Literal(Value::Str(s))) => s.clone(),
            Some(Expr::Param(p)) => match params.get(p) {
                Some(Value::Str(s)) => s.clone(),
                _ => continue,
            },
            _ => continue,
        };
        if run.has_label(&new) || run.rel_type(&new).is_some() {
            return Err(unsupported(format!(
                "{new} is a name of the attached graph {}",
                run.graph_name(run.owner(&new).unwrap_or(0))
            )));
        }
    }
    Ok(())
}

/// Refuses writes in a statement that reads an attached label, naming the virtual label a
/// write targets when there is one.
pub(super) fn check_writes(run: &Run, catalog: &Catalog, query: &Query) -> Result<(), ExecError> {
    let clauses: Vec<&Clause> = query
        .clauses
        .iter()
        .chain(query.unions.iter().flat_map(|(_, c)| c))
        .collect();
    let writes = query.deep_clauses().iter().any(|c| {
        c.writes() || matches!(c, Clause::Call { name, .. } if name == "db.setNodeAcl" || name == "db.setNodeAcls")
    });
    if !writes || !touches(run, catalog, query) {
        return Ok(());
    }
    let graph = |name: &str| run.graph_name(run.owner(name).unwrap_or(0));
    for c in &clauses {
        let pats: Vec<&Pattern> = match c {
            Clause::Create(p) => p.iter().collect(),
            Clause::Merge { pattern, .. } => vec![pattern],
            _ => continue,
        };
        for p in pats {
            for n in node_pats(p) {
                if let Some(l) = n.labels.iter().find(|l| virtual_label(run, catalog, l)) {
                    return Err(read_only(l, &graph(l)));
                }
            }
            for (r, _) in &p.hops {
                if let Some(t) = r
                    .types
                    .iter()
                    .find(|t| attached_type(run, catalog, t).is_some())
                {
                    return Err(read_only(t, &graph(t)));
                }
            }
        }
    }
    Err(unsupported(
        "writes in a statement that reads a virtual label",
    ))
}

fn read_only(label: &str, graph: &str) -> ExecError {
    ExecError::External {
        code: "Neo.ClientError.Statement.NotSupported",
        message: format!("label {label} is virtual (graph {graph}); write to its source table"),
    }
}

// ---- EXPLAIN -------------------------------------------------------------------------------

/// `EXPLAIN` rows: `id, parent, operator, tier, detail, source, snapshot, sql`.
pub(super) fn explain(
    ctx: &Context<'_, '_>,
    plan: &Plan,
    sequence: Option<u64>,
) -> Result<QueryOutput, ExecError> {
    let mut rows = vec![];
    let mut parent: Option<i64> = None;
    let stored_snapshot = sequence.map_or(Value::Null, |s| Value::Int(s as i64));
    let push = |rows: &mut Vec<Vec<Out>>,
                parent: &mut Option<i64>,
                operator: &str,
                tier: &str,
                detail: String,
                source: Value,
                snapshot: Value,
                sql: Value| {
        let id = rows.len() as i64 + 1;
        rows.push(vec![
            Out::Value(Value::Int(id)),
            Out::Value(parent.map_or(Value::Null, Value::Int)),
            Out::Value(Value::Str(operator.into())),
            Out::Value(Value::Str(tier.into())),
            Out::Value(Value::Str(detail)),
            Out::Value(source),
            Out::Value(snapshot),
            Out::Value(sql),
        ]);
        *parent = Some(id);
    };
    for part in &plan.parts {
        explain_ops(
            ctx,
            &part.ops,
            &mut rows,
            &mut parent,
            &stored_snapshot,
            &push,
        )?;
    }
    // Subqueries in expressions, each a tree of its own.
    for (kind, sub) in ctx.vars.subqueries.values() {
        parent = None;
        let detail = format!("{kind:?}");
        explain_subquery(
            ctx,
            &detail,
            sub,
            &mut rows,
            &mut parent,
            &stored_snapshot,
            &push,
        )?;
    }
    Ok(QueryOutput {
        fields: [
            "id", "parent", "operator", "tier", "detail", "source", "snapshot", "sql",
        ]
        .map(String::from)
        .to_vec(),
        rows,
    })
}

type PushRow =
    dyn Fn(&mut Vec<Vec<Out>>, &mut Option<i64>, &str, &str, String, Value, Value, Value);

/// A `Subquery` row with the operators of each of its parts below it.
fn explain_subquery(
    ctx: &Context<'_, '_>,
    detail: &str,
    plan: &super::subquery::SubPlan,
    rows: &mut Vec<Vec<Out>>,
    parent: &mut Option<i64>,
    stored_snapshot: &Value,
    push: &PushRow,
) -> Result<(), ExecError> {
    push(
        rows,
        parent,
        "Subquery",
        "local",
        detail.into(),
        Value::Null,
        Value::Null,
        Value::Null,
    );
    let own = *parent;
    for sub in &plan.parts {
        *parent = own;
        explain_ops(ctx, &sub.part.ops, rows, parent, stored_snapshot, push)?;
    }
    *parent = own;
    Ok(())
}

/// The `EXPLAIN` rows of `ops`; an alternative's branches hang below it.
fn explain_ops(
    ctx: &Context<'_, '_>,
    ops: &[Op],
    rows: &mut Vec<Vec<Out>>,
    parent: &mut Option<i64>,
    stored_snapshot: &Value,
    push: &PushRow,
) -> Result<(), ExecError> {
    for (i, op) in ops.iter().enumerate() {
        match op {
            Op::Match(m) => {
                // What this shows a restricted reader must not depend on what it may not read.
                let open = matches!(ops.get(i + 1), Some(Op::Project(p)) if p.by_entity);
                for step in &m.steps {
                    let (name, detail) = match &step.kind {
                        StepKind::Anchor(n) => (
                            "Anchor",
                            format!(
                                "{}{} {}{}",
                                if n.bound { "bound " } else { "" },
                                n.labels.join(":"),
                                access_detail(&n.access),
                                if open {
                                    " or EntityRange, chosen at run time"
                                } else {
                                    ""
                                }
                            ),
                        ),
                        StepKind::Expand(_) => ("Expand", String::new()),
                        StepKind::Path { .. } => ("Path", String::new()),
                        StepKind::Shortest(_) => ("ShortestPath", String::new()),
                    };
                    let name = if m.optional {
                        format!("Optional{name}")
                    } else {
                        name.into()
                    };
                    push(
                        rows,
                        parent,
                        &name,
                        "stored",
                        detail,
                        Value::Null,
                        stored_snapshot.clone(),
                        Value::Null,
                    );
                }
            }
            Op::Remote(r) if r.semi.is_some() => {
                let run = run_of(ctx)?;
                let b = r.boundary.as_ref().expect("a semi join has a boundary");
                let plans: Vec<&RemotePlan> = std::iter::once(&**r)
                    .chain(r.semi.iter().flatten())
                    .collect();
                push(
                    rows,
                    parent,
                    "SemiJoin",
                    "local",
                    format!(
                        "{} sources, intersect keys, probe {} by key",
                        plans.len(),
                        b.label
                    ),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                );
                let own = *parent;
                for p in plans {
                    *parent = own;
                    let pb = p.boundary.as_ref().map(|b| b.var.as_str());
                    let f = run.attach.borrow_mut().explain(
                        p.graph,
                        &p.query,
                        ctx.params,
                        pb,
                        false,
                        &p.projection,
                    )?;
                    push(
                        rows,
                        parent,
                        "KeyRead",
                        "pushdown",
                        format!(
                            "{} by {}, {} pushed",
                            b.label,
                            p.boundary
                                .as_ref()
                                .and_then(|b| b.key.as_deref())
                                .unwrap_or("entity_id"),
                            p.pushed
                        ),
                        Value::Str(format!("{} ({})", run.graph_name(p.graph), f.source)),
                        f.snapshot.map_or(Value::Null, |s| Value::Int(s as i64)),
                        Value::Str(f.sql),
                    );
                }
                *parent = own;
            }
            Op::Remote(r) => {
                let run = run_of(ctx)?;
                let boundary = r.boundary.as_ref().map(|b| b.var.as_str());
                let f = run.attach.borrow_mut().explain(
                    r.graph,
                    &r.query,
                    ctx.params,
                    boundary,
                    r.bind,
                    &r.projection,
                )?;
                let (operator, detail) = if r.bind {
                    (
                        "BindJoin",
                        format!(
                            "keys {} then {BATCH}, {} pushed, {} local filters{}",
                            r.first_batch,
                            r.pushed,
                            r.filter.len(),
                            partial_note(r)
                        ),
                    )
                } else {
                    (
                        "VirtualAnchor",
                        format!(
                            "{}{} pushed, {} local filters{}",
                            match &r.boundary {
                                Some(b) => format!(
                                    "probe {} by {}, ",
                                    b.label,
                                    b.key.as_deref().unwrap_or("entity_id")
                                ),
                                None => String::new(),
                            },
                            r.pushed,
                            r.filter.len(),
                            partial_note(r)
                        ),
                    )
                };
                let operator = if r.optional {
                    format!("Optional{operator}")
                } else {
                    operator.into()
                };
                push(
                    rows,
                    parent,
                    &operator,
                    "pushdown",
                    detail,
                    Value::Str(format!("{} ({})", run.graph_name(r.graph), f.source)),
                    f.snapshot.map_or(Value::Null, |s| Value::Int(s as i64)),
                    Value::Str(f.sql),
                );
            }
            Op::Project(p) => {
                let what = if p.aggregate.is_some() {
                    "Aggregate"
                } else {
                    "Project"
                };
                let detail = [
                    (p.distinct, "distinct"),
                    (!p.order.is_empty(), "order"),
                    (p.skip.is_some(), "skip"),
                    (p.limit.is_some(), "limit"),
                    (p.where_.is_some(), "where"),
                ]
                .into_iter()
                .filter_map(|(on, name)| on.then_some(name))
                .collect::<Vec<_>>()
                .join(", ");
                push(
                    rows,
                    parent,
                    what,
                    "local",
                    detail,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                );
            }
            Op::Unwind { .. } => push(
                rows,
                parent,
                "Unwind",
                "local",
                String::new(),
                Value::Null,
                Value::Null,
                Value::Null,
            ),
            Op::Call { name, .. } => push(
                rows,
                parent,
                "Call",
                "local",
                name.clone(),
                Value::Null,
                Value::Null,
                Value::Null,
            ),
            Op::Subquery(sub) => {
                explain_subquery(ctx, "Call", sub, rows, parent, stored_snapshot, push)?
            }
            Op::Alternatives(a) => {
                let optional = if a.optional { "Optional" } else { "" };
                push(
                    rows,
                    parent,
                    &format!("{optional}Alternatives"),
                    "local",
                    format!("{} branches", a.branches.len()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                );
                let own = *parent;
                for branch in &a.branches {
                    *parent = own;
                    explain_ops(ctx, branch, rows, parent, stored_snapshot, push)?;
                }
                *parent = own;
            }
            _ => push(
                rows,
                parent,
                "Write",
                "stored",
                String::new(),
                Value::Null,
                Value::Null,
                Value::Null,
            ),
        }
    }
    Ok(())
}

fn partial_note(r: &RemotePlan) -> String {
    if r.partial.is_empty() {
        String::new()
    } else {
        format!(", {} partial aggregates", r.partial.len())
    }
}

/// How an anchor finds its nodes; an index use names the indexed property.
fn access_detail(a: &Access) -> String {
    match a {
        Access::Empty => "Empty".into(),
        Access::Bound => "Bound".into(),
        Access::Scan => "Scan".into(),
        Access::EntityEq(_) => "EntityEq".into(),
        Access::EntityIn(_) => "EntityIn".into(),
        Access::EntityRange { .. } => "EntityRange".into(),
        Access::IndexEq(field, _) => format!("IndexEq({field})"),
        Access::IndexIn(field, _) => format!("IndexIn({field})"),
        Access::IndexHas(field, _) => format!("IndexHas({field})"),
        Access::IndexRange { field, .. } => format!("IndexRange({field})"),
        Access::IndexPrefix(field, _) => format!("IndexPrefix({field})"),
        Access::NodeId(_) => "NodeId".into(),
        Access::IdRange(_) => "IdRange".into(),
    }
}

/// Rule 5: a query that reads only the attached graph runs whole on it, materialized.
pub(super) fn run_whole(
    run: &Run,
    query: &Query,
    params: &BTreeMap<String, Value>,
    limits: ExecutionLimits,
    reservation: Option<&budget::Reservation>,
    cancellation: Option<Arc<AtomicBool>>,
) -> Result<QueryOutput, ExecError> {
    let budget = Budget::new(limits, reservation);
    if let Some(flag) = cancellation {
        budget.set_cancellation(flag);
    }
    let charge = |bytes: usize| budget.retain(bytes);
    let lease = |bytes: usize| budget.lease(bytes);
    let control = FragmentControl {
        deadline: SharedDeadline::new(budget.deadline()),
        cancel: budget.cancellation(),
        charge: &charge,
        keep: &charge,
        lease: &lease,
    };
    let mut output = QueryOutput {
        fields: vec![],
        rows: vec![],
    };
    run.attach.borrow_mut().whole(
        query,
        params,
        &control,
        &mut |fields| {
            output.fields = fields.to_vec();
            true
        },
        &mut |row| {
            budget.output(&row)?;
            output.rows.push(row);
            Ok(true)
        },
    )?;
    Ok(output)
}

/// Rule 5 in a lazy RUN: the whole-query statement streams to `rows` as the client pulls, as
/// on a plain virtual graph. A row is charged while it is converted and leaves with its own
/// output lease; only the attachment's id table (`keep`) stays charged until the RUN ends.
/// Time inside `rows` (waiting for PULL) does not count against the deadline.
#[allow(clippy::too_many_arguments)]
pub(super) fn stream_whole(
    run: &Run,
    query: &Query,
    params: &BTreeMap<String, Value>,
    limits: ExecutionLimits,
    reservation: Option<&budget::Reservation>,
    cancellation: Arc<AtomicBool>,
    fields: &mut dyn FnMut(&[String]) -> bool,
    rows: &mut dyn FnMut(Vec<Out>, usize, super::QueryOutputLease) -> bool,
) -> Result<(), ExecError> {
    let budget = Budget::new(limits, reservation);
    budget.set_cancellation(cancellation);
    let charge = |bytes: usize| {
        let _scope = budget.scope();
        budget.charge(bytes)
    };
    let keep = |bytes: usize| budget.retain(bytes);
    let lease = |bytes: usize| budget.lease(bytes);
    let control = FragmentControl {
        deadline: SharedDeadline::new(budget.deadline()),
        cancel: budget.cancellation(),
        charge: &charge,
        keep: &keep,
        lease: &lease,
    };
    let mut sink = |row: Vec<Out>| -> Result<bool, ExecError> {
        let bytes = Budget::output_bytes(&row);
        let _scope = budget.scope();
        budget.charge(bytes)?;
        let lease = budget.output_lease(bytes)?;
        control.deadline.pause();
        let waited = std::time::Instant::now();
        let more = rows(row, bytes, lease);
        budget.extend_deadline(waited.elapsed());
        control.deadline.set(budget.deadline());
        Ok(more)
    };
    run.attach
        .borrow_mut()
        .whole(query, params, &control, fields, &mut sink)
}
