//! Atomic Cypher execution with bounded row-at-a-time read pipelines.
//!
//! A query transaction owns one snapshot and write overlay across its runs.
//! All output is evaluated before commit; any query error discards every staged
//! graph write. `execute` provides the same atomic behavior for one query.
//! Read-only MATCH/UNWIND pipelines stream into bounded output or simple counts.
//! Writes, grouped aggregates and CALL remain eager. A read returning graph entities
//! can keep them as handles and materialize them per page (`QueryTransaction::fetch`).
//! Conservative guards and an optional shared pool are not process RSS caps.
// A list keeps its size and its hash, which say nothing of what it equals.
#![allow(clippy::mutable_key_type)]

mod budget;
mod ends;
mod eval;
mod fair;
use budget::Budget;
pub use budget::{ExecutionLimits, ExternalQueryBudget, QueryMemoryPool, QueryMemoryUsage};
pub use eval::{float_text, round_number};
mod graph;
pub mod hybrid;
mod meet;
mod onward;
mod order;
mod parallel;
mod pattern;
mod plan;
mod procedures;
mod run;
mod shortest;
mod spill;
mod subquery;
mod temporal;
pub use spill::{configure_spill, spill_bytes, spill_files_created};
mod val;
mod write;

#[cfg(test)]
use crate::parse;
use crate::{
    ast::*,
    parser::{parse_within, weigh},
    ParseError,
};
use brainwire_core::{
    acl::ReadVisibility,
    ids::{NodeId, TypeId},
    schema::Catalog,
    value::Value,
};
use brainwire_store::{
    db::{Database, StoreError},
    graph::GraphError,
    txn::{Cf, Changes, Txn, TxnError},
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

const ASSERT_NODE_STATE: &str = "db.assertNodeState";

#[derive(Debug, Clone, PartialEq)]
pub struct QueryOutput {
    pub fields: Vec<String>,
    pub rows: Vec<Vec<Out>>,
}
#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    Value(Value),
    Node(NodeOut),
    Relationship(RelationshipOut),
    Path(PathOut),
    /// A list or map holding nodes, relationships or paths.
    List(Vec<Out>),
    Map(BTreeMap<String, Out>),
}
/// What a RUN answers on the streaming path.
#[derive(Debug)]
pub enum RunOutput {
    /// Fully materialized output (writes, scalar-only results, procedures).
    Ready(QueryOutput),
    /// Row handles still to materialize with [`QueryTransaction::fetch`].
    Stream(QueryStream),
}

/// What a lazy RUN did (`QueryTransaction::run_lazy_with_access`).
#[derive(Debug)]
pub enum LazyRun {
    /// Every row went to the sink as it was produced (or the sink stopped it).
    Streamed,
    /// The plan needs all rows first; this is its ordinary streaming-path output.
    Output(RunOutput),
}

/// The projected rows of a read, entities kept as handles (`NodeId`,
/// relationship identity). Only the transaction that ran it may fetch it.
#[derive(Debug)]
pub struct QueryStream {
    fields: Vec<String>,
    rows: std::collections::VecDeque<run::Row>,
    /// Retained bytes of the handles still held (`Budget::row_bytes`).
    bytes: usize,
}
impl QueryStream {
    pub fn fields(&self) -> &[String] {
        &self.fields
    }
    /// Rows not fetched yet.
    pub fn remaining(&self) -> usize {
        self.rows.len()
    }
    /// Drop up to *n* rows without materializing them (Bolt DISCARD).
    pub fn discard(&mut self, n: usize) {
        let take = n.min(self.rows.len());
        for row in self.rows.drain(..take) {
            self.bytes = self.bytes.saturating_sub(Budget::row_bytes(&row));
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipOut {
    /// Stable 63-bit id derived from the relationship's identity.
    pub id: i64,
    pub element_id: String,
    pub start: NodeId,
    pub end: NodeId,
    /// Explicit endpoint element ids for detached (non-stored) values.
    pub start_element_id: Option<String>,
    pub end_element_id: Option<String>,
    pub rel_type: String,
    pub props: BTreeMap<String, Value>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct PathOut {
    pub nodes: Vec<NodeOut>,
    /// `rels[i]` joins `nodes[i]` and `nodes[i + 1]`.
    pub rels: Vec<RelationshipOut>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct NodeOut {
    pub id: NodeId,
    pub label: String,
    pub props: BTreeMap<String, Value>,
    /// Explicit element id for detached (non-stored) values; `None` uses `NodeId::element_id()`.
    pub element_id: Option<String>,
}
#[derive(Debug, thiserror::Error)]
pub enum ExecError {
    #[error(transparent)]
    Syntax(#[from] ParseError),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("semantic error: {0}")]
    Semantic(String),
    /// A mistake in the query's text or values that has its own Bolt code, as in Neo4j. The
    /// message names types and variables, never a stored value.
    #[error("{message}")]
    Statement { code: &'static str, message: String },
    #[error("missing parameter: {0}")]
    ParameterMissing(String),
    #[error("constraint violation: {0}")]
    ConstraintViolation(String),
    #[error("node state precondition failed")]
    PreconditionFailed,
    #[error("forbidden: {0}")]
    Forbidden(&'static str),
    #[error("query allocation guard exceeded: attempted {attempted} bytes, limit {limit} bytes")]
    MemoryLimit { limit: usize, attempted: usize },
    #[error("query execution deadline exceeded")]
    TimedOut,
    #[error(
        "shared query memory pool exhausted: requested {requested} additional bytes, {reserved} reserved, limit {limit}"
    )]
    MemoryPoolExhausted {
        limit: usize,
        reserved: usize,
        requested: usize,
    },
    #[error(
        "process memory ceiling reached: requested {requested} additional bytes, {available} available"
    )]
    ProcessMemoryLimit { requested: usize, available: usize },
    #[error(
        "a collect() or percentile list does not fit in memory: {attempted} bytes needed, limit {limit} bytes (memory.query); \
         a list is one value and cannot be read from disk, so return its items as rows or aggregate them"
    )]
    ListTooLarge { limit: usize, attempted: usize },
    /// Spilling an aggregation to disk failed or reached the spill space cap.
    #[error("{0}")]
    Spill(String),
    #[error("transaction conflict")]
    Conflict,
    #[error(transparent)]
    Graph(GraphError),
    /// An error of an attached engine (a hybrid graph's virtual side), with its Bolt code.
    #[error("{message}")]
    External { code: &'static str, message: String },
}

impl From<brainwire_core::threads::Refused> for ExecError {
    fn from(refused: brainwire_core::threads::Refused) -> Self {
        Self::External {
            code: brainwire_core::threads::NO_THREADS,
            message: refused.to_string(),
        }
    }
}

/// The Bolt codes of [`ExecError::Statement`].
pub(crate) const SYNTAX: &str = "Neo.ClientError.Statement.SyntaxError";
pub(crate) const TYPE: &str = "Neo.ClientError.Statement.TypeError";
pub(crate) const SEMANTIC: &str = "Neo.ClientError.Statement.SemanticError";
pub(crate) const ARGUMENT: &str = "Neo.ClientError.Statement.ArgumentError";
pub(crate) const ARITHMETIC: &str = "Neo.ClientError.Statement.ArithmeticError";

impl ExecError {
    pub(crate) fn statement(code: &'static str, message: impl Into<String>) -> Self {
        let message = message.into();
        Self::Statement { code, message }
    }

    fn unknown_procedure(name: &str) -> Self {
        Self::statement(
            "Neo.ClientError.Procedure.ProcedureNotFound",
            format!("unknown procedure {name}: CALL dbms.procedures() lists them"),
        )
    }

    /// A refusal of a procedure, which reads the database before the first row: an index that
    /// does not exist or a checkpoint name that is taken is not a mistake in the text.
    fn at_procedure(self) -> Self {
        match self {
            Self::Semantic(message) => Self::statement(SEMANTIC, message),
            e => e,
        }
    }

    /// A mistake found while planning: the text of the query is wrong, whatever its rows.
    fn at_compile_time(self) -> Self {
        match self {
            Self::Semantic(message) => Self::statement(SYNTAX, message),
            e => e,
        }
    }
}
impl From<brainwire_store::replicated_apply::ApplyError> for ExecError {
    fn from(error: brainwire_store::replicated_apply::ApplyError) -> Self {
        match error {
            brainwire_store::replicated_apply::ApplyError::Transaction(error) => error.into(),
            error => StoreError::Corrupt(format!("replication preparation: {error}")).into(),
        }
    }
}

impl From<GraphError> for ExecError {
    fn from(e: GraphError) -> Self {
        match e {
            GraphError::Txn(TxnError::Conflict) => Self::Conflict,
            GraphError::Catalog(s) => Self::Semantic(s),
            e @ GraphError::PropertyType { .. } => Self::ConstraintViolation(e.to_string()),
            // Caller mistakes, not storage failures: surface as client errors.
            e @ (GraphError::UnknownLabel(_)
            | GraphError::UnknownEdgeType(_)
            | GraphError::BadSignature(_)
            | GraphError::ReservedProperty(_)
            | GraphError::UnstorableProperty(..)
            | GraphError::Acl(_)
            | GraphError::Id(brainwire_core::ids::IdError::BadElementId)) => {
                Self::Semantic(e.to_string())
            }
            // Read after the same query deleted it.
            e @ GraphError::NodeNotFound(_) => {
                Self::statement("Neo.ClientError.Statement.EntityNotFound", e.to_string())
            }
            e => Self::Graph(e),
        }
    }
}
impl From<TxnError> for ExecError {
    fn from(e: TxnError) -> Self {
        Self::from(GraphError::Txn(e))
    }
}
impl From<StoreError> for ExecError {
    fn from(e: StoreError) -> Self {
        Self::Graph(GraphError::Store(e))
    }
}
/// Procedure rows by YIELD alias.
type Binding = val::Val;
/// One result row of a procedure: a value for each `YIELD` item, in order.
type Bindings = Vec<Binding>;
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Relationship {
    source: NodeId,
    edge_type: brainwire_core::ids::EdgeTypeId,
    target: NodeId,
    id: brainwire_core::ids::EdgeId,
}
impl Relationship {
    fn element_id(&self) -> String {
        brainwire_core::ids::edge_element_id(self.source, self.edge_type, self.target, self.id)
    }
    /// A stable nonnegative integer id (FNV-1a over the identity).
    fn legacy_id(&self) -> i64 {
        let ty = self.edge_type.0.to_be_bytes();
        fnv(self.source.0, &ty, self.target.0, self.id.0)
    }
}
fn fnv(source: u64, ty: &[u8], target: u64, id: u64) -> i64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in source
        .to_be_bytes()
        .iter()
        .chain(ty)
        .chain(&target.to_be_bytes())
        .chain(&id.to_be_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash >> 1) as i64
}
struct Context<'a, 'db> {
    txn: &'a Txn<'db>,
    catalog: &'a Catalog,
    params: &'a BTreeMap<String, Value>,
    budget: &'a Budget<'a>,
    visibility: Option<&'a Arc<ReadVisibility>>,
    checkpoint_dir: Option<&'a std::path::Path>,
    vars: &'a plan::Vars,
    /// The node a scan is positioned on, with its stored bytes.
    cache: Option<&'a NodeCache>,
    /// Parameters converted once per query.
    param_vals: Option<&'a BTreeMap<String, val::Val>>,
    /// Hash sets of large `IN $param` lists, built on first use.
    in_sets: Option<&'a eval::InSets>,
    /// A parallel worker's share of one label scan: (anchor slot, lo, hi).
    partition: Option<(usize, NodeId, NodeId)>,
    /// The attached virtual graph's per-RUN state, when the plan reads it.
    hybrid: Option<&'a hybrid::Run>,
}

/// Lets property reads reuse the value a label scan already holds.
#[derive(Default)]
struct NodeCache(
    std::cell::RefCell<Option<(NodeId, Vec<u8>)>>,
    /// Entity-id lookups an `UNWIND` resolved in batches for the `MATCH`
    /// right after it, per label: `None` is a key known to be absent. Only
    /// valid while the transaction is unchanged, so it lives for one chunk of
    /// the unwound list and is also dropped at every segment boundary.
    std::cell::RefCell<HashMap<TypeId, HashMap<String, Option<NodeId>>>>,
    /// Stored rows of those nodes, read in batches too, up to a byte cap.
    std::cell::RefCell<HashMap<NodeId, std::rc::Rc<[u8]>>>,
    /// Budget bytes admitted for the two maps above, as an optional cache;
    /// given back when they are cleared.
    std::cell::Cell<usize>,
    /// What the reader may see, judged a page of nodes at a time; shared by the RUN's workers.
    std::sync::Arc<graph::Verdicts>,
    /// The last relationship row read, encoded and at most `graph::KEPT_ROW_BYTES`: the
    /// properties of one relationship decode it instead of reading it again each.
    std::cell::RefCell<graph::KeptEdge>,
    /// The owner an edge scan is positioned on, and whether a property of an owner was read
    /// by a point read: the scan then brings the owners' rows along (into the first field).
    std::cell::Cell<(Option<NodeId>, bool)>,
    /// The projection the last whole-graph `algo.*` call loaded.
    procedures::KeptNet,
    /// The relationships of the nodes that keep being asked for theirs with a known end.
    ends::Ends,
    /// What the walks of a `MATCH` with both ends known came to, for the rows that share one.
    meet::Meetings,
    /// What a `MATCH` goes on to from the nodes that many rows come to.
    onward::Onwards,
    /// The room taken for relationship rows read together.
    run::EdgeRows,
    /// The value to beat in the first ORDER BY column, while a page is full.
    std::cell::RefCell<Option<(std::sync::Arc<plan::Page>, val::Val)>>,
);

impl NodeCache {
    /// A parallel worker's own cache, sharing the verdicts of the query's.
    fn worker(verdicts: std::sync::Arc<graph::Verdicts>) -> NodeCache {
        NodeCache(
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            verdicts,
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
        )
    }
}

/// Trusted prepared bytes; the caller must obtain quorum and apply before acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedReplication {
    pub expected_revision: u64,
    pub batch: Vec<u8>,
}

/// Lifecycle of a shared query transaction. Terminal states cannot be reused.
/// Keeps materialized result accounting alive after the storage transaction expires.
/// The transport drops this lease only after discarding its buffered rows.
#[derive(Clone)]
pub struct QueryMemoryLease {
    _reservation: Option<budget::Reservation>,
    limit: usize,
}

/// Accounting for output bytes that outlive the producer's temporary row scope.
/// The transport owns this until its records have been sent or discarded.
pub struct QueryOutputLease {
    _reservation: Option<budget::OutputReservation>,
    page_bytes: usize,
}
impl QueryOutputLease {
    /// Transport buffers must fit the quota of this row's producer.
    pub fn output_page_bytes(&self) -> usize {
        self.page_bytes
    }
}
impl QueryMemoryLease {
    pub fn output_page_bytes(&self) -> usize {
        (self.limit / 32).clamp(1, 4 << 20)
    }
    pub fn reserve_output(&self, bytes: usize) -> Result<QueryOutputLease, ExecError> {
        if bytes > self.limit {
            return Err(ExecError::MemoryLimit {
                limit: self.limit,
                attempted: bytes,
            });
        }
        let reservation = self
            ._reservation
            .as_ref()
            .map(|reservation| reservation.reserve_output(bytes, self.limit))
            .transpose()?;
        Ok(QueryOutputLease {
            _reservation: reservation,
            page_bytes: self.output_page_bytes(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryTransactionState {
    Active,
    /// Overlay exported for quorum; this state is not a durable commit.
    Prepared,
    Failed,
    Committed,
    RolledBack,
}

/// Operation permissions applied to every clause before query execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryAccess {
    pub write: bool,
    pub instance_admin: bool,
}

impl QueryAccess {
    pub const UNRESTRICTED: Self = Self {
        write: true,
        instance_admin: true,
    };

    fn authorize(self, query: &Query) -> Result<(), ExecError> {
        for clause in query
            .clauses
            .iter()
            .chain(query.unions.iter().flat_map(|(_, part)| part))
        {
            match clause {
                Clause::Create(_)
                | Clause::Merge { .. }
                | Clause::Set(_)
                | Clause::Remove(_)
                | Clause::Delete { .. } => {
                    if !self.write {
                        return Err(ExecError::Forbidden("graph write access required"));
                    }
                }
                Clause::Call { name, .. } => match name.as_str() {
                    "db.schema" | "db.indexes" | "db.showIndexes" | "db.commitState"
                    | "db.counts" | "graph.project" | "graph.degree" | "graph.reachable"
                    | "graph.shortestPath" | "graph.distances" | "graph.pagerank" | "graph.wcc"
                    | "graph.scc" | "knowledge.rank" => {}
                    "db.index.fulltext.queryNodes" | "db.index.fulltext.listAvailableAnalyzers" => {
                    }
                    // Refused with a hint by `procedures::fields`.
                    "db.index.fulltext.createNodeIndex"
                    | "db.index.fulltext.createRelationshipIndex"
                    | "db.index.fulltext.queryRelationships"
                    | "db.index.vector.createNodeIndex"
                    | "db.index.vector.queryRelationships" => {}
                    "db.setNodeAcl" | "db.setNodeAcls" => {
                        if !self.write || !self.instance_admin {
                            return Err(ExecError::Forbidden(
                                "node ACL updates require graph write and instance administrator access",
                            ));
                        }
                    }
                    ASSERT_NODE_STATE => {
                        if !self.write {
                            return Err(ExecError::Forbidden("graph write access required"));
                        }
                    }
                    "db.createIndex"
                    | "db.createFulltextIndex"
                    | "db.createVectorIndex"
                    | "db.dropIndex"
                    | "db.createLabel"
                    | "db.createRelationshipType"
                    | "db.dropProperty" => {
                        if !self.write || !self.instance_admin {
                            return Err(ExecError::Forbidden(
                                "catalog changes require graph write and instance administrator access",
                            ));
                        }
                    }
                    "db.labels"
                    | "db.relationshipTypes"
                    | "db.propertyKeys"
                    | "dbms.components" => {}
                    // FalkorDB names, all read-only (see `procnames`).
                    name if crate::procnames::is_falkor(name) => {}
                    "db.memory" | "db.storage" | "db.checkpoint" | "db.nodeAcls" => {
                        if !self.instance_admin {
                            return Err(ExecError::Forbidden(
                                "instance administrator access required",
                            ));
                        }
                    }
                    _ => {
                        return Err(ExecError::unknown_procedure(name));
                    }
                },
                Clause::Match { .. }
                | Clause::Unwind { .. }
                | Clause::With(_)
                | Clause::Return(_) => {}
                Clause::Subquery { query, .. } => self.authorize(query)?,
            }
        }
        Ok(())
    }
}

/// A borrowed storage snapshot and write overlay shared by multiple queries.
///
/// Each `run` has fresh bindings and parameters, but sees earlier staged writes.
/// Any query or commit error transitions to `Failed` and drops the storage
/// transaction immediately. Successful commit transitions to `Committed`;
/// rollback of an active context transitions to `RolledBack`. Rollback is
/// idempotent and preserves terminal states. Dropping an active context discards
/// its writes. No savepoints are provided; `run_streaming_with_access` and `fetch`
/// materialize an entity result page by page against this snapshot.
/// Errors from the experimental storage-identified commit. Keep storage write
/// ambiguity separate from ordinary execution validation or rollback failures.
#[derive(Debug, thiserror::Error)]
pub enum IdentifiedCommitError {
    #[error(transparent)]
    Execution(#[from] ExecError),
    #[error(transparent)]
    Ledger(#[from] brainwire_store::db::request_ledger::LedgerError),
}

pub struct QueryTransaction<'db> {
    txn: Option<Txn<'db>>,
    catalog: Catalog,
    wrote: bool,
    has_guards: bool,
    state: QueryTransactionState,
    limits: ExecutionLimits,
    transaction_deadline: Option<std::time::Instant>,
    reservation: Option<budget::Reservation>,
    visibility: Option<Arc<ReadVisibility>>,
    ran: bool,
    outlasts: bool,
    replicated_mode: bool,
    identified_write: bool,
    checkpoint_dir: Option<std::path::PathBuf>,
    /// The attached virtual graph of a hybrid graph; `None` for every other graph.
    attachments: Option<Box<dyn hybrid::Attachments>>,
    /// The session's cancellation flag during a lazy RUN: it interrupts hybrid fragments.
    cancellation: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    /// Opened for reading only.
    read_only: bool,
    /// The transaction of one query sent without BEGIN: it may commit in batches.
    autocommit: bool,
    /// A first statement that writes waits for others that write the same nodes.
    takes_turns: bool,
    /// No RUN executed yet.
    fresh: bool,
    kind: &'static str,
}

impl<'db> QueryTransaction<'db> {
    /// Capture one storage snapshot and load its catalog.
    pub fn begin(db: &'db Database) -> Result<Self, ExecError> {
        Self::begin_with_limits(db, ExecutionLimits::default())
    }

    /// Embedded transactions retain conservative execution high-water and live
    /// output credits until their owners drop, across all RUNs in this transaction.
    /// Their private accounting is not exposed as server-wide `db.memory()` telemetry.
    pub fn begin_with_limits(
        db: &'db Database,
        limits: ExecutionLimits,
    ) -> Result<Self, ExecError> {
        if limits.memory_bytes == 0 {
            return Err(ExecError::Semantic(
                "query allocation limit must be positive".into(),
            ));
        }
        let txn = db.begin();
        // A plain read: read-only transactions must not join the committer's
        // writer set. Writers add the catalog dependency before commit.
        let catalog = load_catalog(&txn)?;
        Ok(Self {
            txn: Some(txn),
            catalog,
            wrote: false,
            has_guards: false,
            state: QueryTransactionState::Active,
            limits,
            transaction_deadline: None,
            // Embedded callers still share one transaction budget across output
            // leases; a server-provided pool replaces this private pool below.
            reservation: Some(budget::Reservation::new(std::sync::Arc::new(
                QueryMemoryPool::new_private(limits.memory_bytes),
            ))),
            visibility: None,
            ran: false,
            outlasts: false,
            replicated_mode: false,
            identified_write: false,
            checkpoint_dir: None,
            attachments: None,
            cancellation: None,
            read_only: false,
            autocommit: false,
            takes_turns: false,
            fresh: true,
            kind: "r",
        })
    }

    /// Experimental capability attached by a trusted server before any RUN.
    /// CALL procedures are refused to exclude effects outside the atomic batch.
    #[doc(hidden)]
    pub fn with_identified_write(mut self) -> Result<Self, ExecError> {
        self.require_active()?;
        if self.ran || self.replicated_mode || self.visibility.is_some() || self.identified_write {
            self.fail();
            return Err(ExecError::Forbidden(
                "identified writes require a fresh unrestricted standalone transaction",
            ));
        }
        self.identified_write = true;
        Ok(self)
    }

    /// Apply an absolute deadline shared by every RUN and transaction completion.
    /// Cooperative checks cannot interrupt a blocking storage or durable commit call.
    pub fn with_deadline(mut self, deadline: std::time::Instant) -> Self {
        self.transaction_deadline = Some(deadline);
        self
    }

    pub fn check_transaction_deadline(&mut self) -> Result<(), ExecError> {
        self.require_active()?;
        if self
            .transaction_deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            self.fail();
            return Err(ExecError::TimedOut);
        }
        Ok(())
    }

    /// A wait for memory that ended at the client's own deadline is a timeout: sending the
    /// query again would be for nobody.
    fn own_deadline(&self, error: ExecError) -> ExecError {
        let over = self
            .transaction_deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline);
        match error {
            ExecError::MemoryPoolExhausted { .. } | ExecError::ProcessMemoryLimit { .. }
                if over =>
            {
                ExecError::TimedOut
            }
            error => error,
        }
    }

    /// Share conservative transaction reservations across connections/databases.
    /// The reservation lasts through commit, rollback, failure or drop, including
    /// time waiting for a Bolt client to consume its materialized result.
    pub fn begin_with_pool(
        db: &'db Database,
        limits: ExecutionLimits,
        pool: std::sync::Arc<QueryMemoryPool>,
    ) -> Result<Self, ExecError> {
        let mut transaction = Self::begin_with_limits(db, limits)?;
        transaction.reservation = Some(budget::Reservation::new(pool));
        Ok(transaction)
    }

    /// Select transaction-local IDs before the first RUN. Direct commit is refused;
    /// the caller must prepare, obtain quorum and apply the materialized entry.
    pub fn with_replicated_ids(mut self) -> Self {
        if self.ran || self.identified_write || self.state != QueryTransactionState::Active {
            self.fail();
            return self;
        }
        self.txn = self.txn.take().map(Txn::with_replicated_ids);
        self.replicated_mode = true;
        self
    }

    /// Attach a trusted immutable read policy before the first RUN.
    /// User-supplied Cypher options cannot change this transaction policy.
    pub fn with_read_visibility(mut self, policy: ReadVisibility) -> Result<Self, ExecError> {
        self.require_active()?;
        if self.ran || self.identified_write || self.visibility.is_some() {
            return Err(ExecError::Semantic(
                "read visibility must be attached once before the first RUN".into(),
            ));
        }
        policy
            .validate()
            .map_err(|error| ExecError::Semantic(error.to_string()))?;
        self.visibility = Some(Arc::new(policy));
        Ok(self)
    }

    /// `gone` turns true when the client that would read the results has left or sent RESET: a
    /// RUN of this transaction then ends, waiting or working. A commit that began writing does not.
    pub fn watch_client(&self, gone: std::sync::Arc<std::sync::atomic::AtomicBool>) {
        if let Some(reservation) = &self.reservation {
            reservation.watch_client(gone);
        }
    }

    /// This is the implicit transaction of a single query, so `CALL { } IN TRANSACTIONS` may
    /// commit parts of it.
    pub fn autocommit(mut self) -> Self {
        self.autocommit = true;
        self
    }

    /// Writers of the same nodes take turns. If the first statement of this transaction meets
    /// one that did not finish, or that committed since this began, it waits (at most
    /// [`brainwire_store::txn::TURN`]) and runs again on a fresh snapshot before it is answered.
    /// Whoever begins this way reads the graph as of its first statement, not of its beginning,
    /// and should end soon after it: others wait.
    pub fn taking_turns(mut self) -> Self {
        self.takes_turns = true;
        self
    }

    /// This transaction only reads. Any RUN of it that must give its memory to others starts
    /// again by itself instead of failing; otherwise only the first RUN does, if it reads.
    pub fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// True if the last query may have left what no rollback undoes, however it ended: the
    /// batches `CALL { } IN TRANSACTIONS` committed, or a checkpoint.
    pub fn outlasts_rollback(&self) -> bool {
        self.outlasts
    }

    /// True if this transaction has nothing to commit or to undo, nor will be refused for what
    /// another one wrote.
    pub fn only_reads(&self) -> bool {
        !self.wrote && !self.has_guards && !self.outlasts
    }

    /// What kind of query the last RUN was, as Bolt names it (`r` reads, `w` writes, `rw` writes
    /// and returns rows, `s` changes the schema), and what it wrote.
    pub fn take_summary(&mut self) -> (&'static str, Changes) {
        let changes = self.txn.as_mut().map(Txn::take_changes);
        (self.kind, changes.unwrap_or_default())
    }

    /// Every result of earlier RUNs is gone (pulled or discarded, and dropped): if nothing was
    /// written, what this transaction kept for them goes back, so a later read can wait for a
    /// heavy slot holding nothing. A caller that still holds a [`QueryOutput`] or a
    /// [`QueryStream`] of it must not call this: those bytes would no longer be counted.
    pub fn results_released(&self) {
        if let (false, None, Some(reservation)) = (self.wrote, &self.attachments, &self.reservation)
        {
            reservation.release_kept();
        }
    }

    /// The memory gate of a later RUN of this open transaction: it holds what others may need,
    /// so it goes before every new query. `attempt` is `Ok` once the gate is open.
    pub fn wait_at_gate<E>(
        &self,
        deadline: Option<std::time::Instant>,
        gone: &dyn Fn() -> bool,
        mut attempt: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        match &self.reservation {
            Some(reservation) => reservation.wait_at_gate(deadline, gone, attempt),
            None => attempt(),
        }
    }

    /// Attach a hybrid graph's virtual side before the first RUN. Stored-only queries do not
    /// touch it; the attachment pins its source the first time a query reads it.
    pub fn with_attachments(mut self, attachments: Box<dyn hybrid::Attachments>) -> Self {
        self.attachments = Some(attachments);
        self
    }

    /// Enable `CALL db.checkpoint(name)` below this operator-owned directory.
    pub fn with_checkpoint_dir(mut self, root: std::path::PathBuf) -> Self {
        self.checkpoint_dir = Some(root);
        self
    }

    pub fn state(&self) -> QueryTransactionState {
        self.state
    }

    /// The commit this transaction reads up to; it says when others wrote, so it is not for a
    /// restricted reader.
    pub fn snapshot_sequence(&self) -> Option<u64> {
        self.txn.as_ref().and_then(Txn::snapshot_commit_sequence)
    }

    fn require_active(&self) -> Result<(), ExecError> {
        if self.state != QueryTransactionState::Active {
            return Err(ExecError::Semantic(format!(
                "query transaction is {:?}; begin a new transaction",
                self.state
            )));
        }
        Ok(())
    }

    fn fail(&mut self) {
        self.txn.take();
        self.reservation.take();
        self.state = QueryTransactionState::Failed;
    }

    /// Evaluate a query without committing. An error discards all prior runs.
    pub fn run(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput, ExecError> {
        self.run_with_access(query, params, QueryAccess::UNRESTRICTED)
    }

    /// Authorize the entire query before execution. A denial discards all prior runs.
    pub fn run_with_access(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
    ) -> Result<QueryOutput, ExecError> {
        self.run_authorized(query, params, access, None, run::execute)
    }

    /// `run_with_access`, but a read whose rows hold graph entities answers with a
    /// [`QueryStream`] of row handles; [`Self::fetch`] materializes it page by page
    /// against this transaction's snapshot and visibility. Any other query answers
    /// with its output, as `run_with_access` does.
    pub fn run_streaming_with_access(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
    ) -> Result<RunOutput, ExecError> {
        self.run_authorized(query, params, access, None, finish_streaming)
    }

    /// Up to *n* more rows of *stream*, materialized now (entity records and
    /// properties, under the read visibility and with the per-RUN memory guard and
    /// deadline). Handles still held stay charged; an error fails the transaction.
    pub fn fetch(
        &mut self,
        stream: &mut QueryStream,
        n: usize,
    ) -> Result<Vec<Vec<Out>>, ExecError> {
        self.check_transaction_deadline()?;
        let mut limits = self.limits;
        if let Some(deadline) = self.transaction_deadline {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            limits.timeout = Some(limits.timeout.map_or(remaining, |own| own.min(remaining)));
        }
        let take = n.min(stream.rows.len());
        let rows: Vec<run::Row> = stream.rows.drain(..take).collect();
        let page = rows.iter().fold(0usize, |sum, row| {
            sum.saturating_add(Budget::row_bytes(row))
        });
        stream.bytes = stream.bytes.saturating_sub(page);
        let result = {
            let budget = Budget::new(limits, self.reservation.as_ref());
            let empty_params = BTreeMap::new();
            let vars = plan::Vars::default();
            budget.retain(stream.bytes).and_then(|()| {
                let ctx = Context {
                    txn: self.txn.as_ref().expect("active transaction"),
                    catalog: &self.catalog,
                    params: &empty_params,
                    budget: &budget,
                    visibility: self
                        .visibility
                        .as_ref()
                        .filter(|policy| !policy.sees_everything()),
                    checkpoint_dir: None,
                    vars: &vars,
                    cache: None,
                    param_vals: None,
                    in_sets: None,
                    partition: None,
                    hybrid: None,
                };
                run::output_rows(&ctx, &budget, Vec::new(), rows).map(|output| output.rows)
            })
        };
        if result.is_err() {
            stream.rows.clear();
            stream.bytes = 0;
            self.fail();
        }
        result.map_err(|error| self.own_deadline(error))
    }

    /// A read whose plan streams (`run::lazy_part`) and whose rows hold plain values
    /// (not nodes, relationships or paths) calls *fields* with its columns,
    /// then *rows* with each row (and its estimated bytes) as it is produced, materialized under this
    /// transaction's visibility and never held: memory does not grow with the result.
    /// Either callback returns false to stop. Any other query behaves as
    /// [`Self::run_streaming_with_access`] and comes back as [`LazyRun::Output`].
    pub fn run_lazy_with_access(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
        fields: &mut dyn FnMut(&[String]) -> bool,
        rows: &mut dyn FnMut(Vec<Out>, usize) -> bool,
    ) -> Result<LazyRun, ExecError> {
        self.run_lazy_leased_with_access(
            query,
            params,
            access,
            fields,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            &mut |row, bytes, _lease| rows(row, bytes),
        )
    }

    /// Lazy transport integration: each returned row carries its owned credit.
    pub fn run_lazy_leased_with_access(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
        fields: &mut dyn FnMut(&[String]) -> bool,
        cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
        rows: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
    ) -> Result<LazyRun, ExecError> {
        self.cancellation = Some(std::sync::Arc::clone(&cancellation));
        let result = self.run_lazy_leased_inner(query, params, access, fields, cancellation, rows);
        self.cancellation = None;
        result
    }

    fn run_lazy_leased_inner(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
        fields: &mut dyn FnMut(&[String]) -> bool,
        cancellation: std::sync::Arc<std::sync::atomic::AtomicBool>,
        rows: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
    ) -> Result<LazyRun, ExecError> {
        // A RUN may start again until its first row goes out; its columns go out once.
        let reservation = self.reservation.clone();
        let mut told = None;
        let fields: &mut dyn FnMut(&[String]) -> bool =
            &mut |columns| *told.get_or_insert_with(|| fields(columns));
        let rows: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool =
            &mut |row, bytes, lease| {
                let whole = reservation.as_ref().is_none_or(|own| own.settle());
                whole && rows(row, bytes, lease)
            };
        // Either the whole-query statement or the stored executor streams; one borrows the sinks.
        let sinks = std::cell::RefCell::new((fields, rows));
        let mut whole = |run: &hybrid::Run,
                         query: &Query,
                         params: &BTreeMap<String, Value>,
                         limits: ExecutionLimits,
                         reservation: Option<&budget::Reservation>| {
            let mut sinks = sinks.borrow_mut();
            let (fields, rows) = &mut *sinks;
            let streamed = hybrid::stream_whole(
                run,
                query,
                params,
                limits,
                reservation,
                std::sync::Arc::clone(&cancellation),
                &mut **fields,
                &mut **rows,
            );
            if !cancellation.load(std::sync::atomic::Ordering::Acquire) {
                streamed?;
            }
            Ok(LazyRun::Streamed)
        };
        self.run_authorized(query, params, access, Some(&mut whole), |txn, env, plan| {
            let mut sinks = sinks.borrow_mut();
            let (fields, rows) = &mut *sinks;
            let Some(part) = run::lazy_part(plan) else {
                let [part] = plan.parts.as_slice() else {
                    return finish_streaming(txn, env, plan)
                        .map(|(output, wrote)| (LazyRun::Output(output), wrote));
                };
                env.budget
                    .set_cancellation(std::sync::Arc::clone(&cancellation));
                let mut wrote = false;
                let (start, input) = run::run_blocking(txn, env, part, &mut wrote)?;
                if input.on_disk() && !wrote && !part.columns.is_empty() {
                    // The result did not fit in memory: the client reads it from disk.
                    if fields(&part.columns) {
                        let ctx = env.ctx(txn);
                        // A slow client must not keep what the sort or grouping used.
                        env.budget.trim();
                        let streamed = run::stream_tail_leased(&ctx, env, part, start, input, rows);
                        if !cancellation.load(std::sync::atomic::Ordering::Acquire) {
                            streamed?;
                        }
                    }
                    return Ok((LazyRun::Streamed, false));
                }
                let mut rows = run::run_tail(&env.ctx(txn), env, part, start, input)?;
                if part.columns.is_empty() {
                    rows.clear();
                }
                return finish_rows(txn, env, part.columns.clone(), rows, wrote)
                    .map(|(output, wrote)| (LazyRun::Output(output), wrote));
            };
            env.budget
                .set_cancellation(std::sync::Arc::clone(&cancellation));
            if env.hybrid.is_some() {
                // Virtual values live in this RUN's arena: rows stream with their entities,
                // so RUN answers before the first fragment and the client paces it.
                if fields(&part.columns) {
                    let streamed = run::stream_part_leased(&env.ctx(txn), env, part, rows);
                    if !cancellation.load(std::sync::atomic::Ordering::Acquire) {
                        streamed?;
                    }
                }
                return Ok((LazyRun::Streamed, false));
            }
            if let Some(scan) =
                parallel::streaming_scan(&env.ctx(txn), &part.ops, parallel::MIN_NODES)?
            {
                if fields(&part.columns) {
                    parallel::stream_leased(&env.ctx(txn), part, scan, &cancellation, rows)?;
                }
                return Ok((LazyRun::Streamed, false));
            }
            // Rows holding graph entities keep the handle path: its parallel scan was
            // measured faster under concurrent readers, and handles are small. The first
            // row decides; only that row's work is repeated.
            let mut first = true;
            let mut entities = false;
            let mut open = true;
            let streamed =
                run::stream_part_leased(&env.ctx(txn), env, part, &mut |row, bytes, lease| {
                    if std::mem::take(&mut first) {
                        entities = row.iter().any(|out| !matches!(out, Out::Value(_)));
                        open = !entities && fields(&part.columns);
                    }
                    open && rows(row, bytes, lease)
                });
            if !cancellation.load(std::sync::atomic::Ordering::Acquire) {
                streamed?;
            }
            if entities {
                return finish_streaming(txn, env, plan)
                    .map(|(output, wrote)| (LazyRun::Output(output), wrote));
            }
            if first {
                fields(&part.columns);
            }
            Ok((LazyRun::Streamed, false))
        })
    }

    fn run_authorized<T: FromOutput>(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        access: QueryAccess,
        mut whole: Option<Whole<'_, T>>,
        mut finish: impl FnMut(&mut Txn<'_>, &run::Env<'_>, &plan::Plan) -> Result<(T, bool), ExecError>,
    ) -> Result<T, ExecError> {
        self.check_transaction_deadline()?;
        self.ran = true;
        self.outlasts = false;
        // `EXPLAIN` returns the plan instead of running it.
        let (explain, query) = match explain_prefix(query) {
            Some(rest) => (true, rest),
            None => (false, query),
        };
        let source_bytes = query.len();
        let reservation = self.reservation.clone().expect("active transaction");
        reservation.begin_run({
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            query.hash(&mut hasher);
            hasher.finish()
        });
        let until = std::time::Instant::now() + reservation.patience();
        loop {
            // Whoever waits holds nothing: a statement known to be heavy, or with a long text,
            // waits before its text is parsed. One that gave way comes back here, and the parsed
            // text is dropped with the rest.
            let turns = !explain && self.may_start_again();
            let parsed = match self.parse_until(query, until, turns) {
                Ok(parsed) => parsed,
                Err(error) => {
                    reservation.leave_slot();
                    self.fail();
                    return Err(self.own_deadline(error));
                }
            };
            if let Err(error) = access.authorize(&parsed.query) {
                reservation.leave_slot();
                self.fail();
                return Err(error);
            }
            let ran = self.run_parsed_with(
                &parsed.query,
                params,
                source_bytes,
                (explain, until),
                &mut whole,
                &mut finish,
            );
            match ran.map_err(|e| self.for_reader(e))? {
                Some(output) => return Ok(output),
                None => drop(parsed),
            }
        }
    }

    /// Whether nothing of this transaction would be lost if its next statement began anew.
    fn may_start_again(&self) -> bool {
        (self.fresh || self.read_only) && !self.wrote && self.attachments.is_none()
    }

    /// Parses `text`, its tokens and its tree charged to this transaction before they are built.
    /// Busy memory is waited for as in a RUN.
    pub fn parse(&self, text: &str) -> Result<Parsed, ExecError> {
        let patience = self.reservation.as_ref().map(|own| own.patience());
        let until = std::time::Instant::now() + patience.unwrap_or_default();
        self.parse_until(text, until, false)
    }

    /// `turns`: it takes its turn as a heavy statement if it is known as one.
    fn parse_until(
        &self,
        text: &str,
        until: std::time::Instant,
        turns: bool,
    ) -> Result<Parsed, ExecError> {
        let budget = Budget::new(self.limits, self.reservation.as_ref());
        budget.wait_until(until);
        if let Some(cancellation) = &self.cancellation {
            budget.set_cancellation(std::sync::Arc::clone(cancellation));
        }
        if let Some((own, end)) = self.reservation.as_ref().zip(self.transaction_deadline) {
            own.ends_at(end);
        }
        parse_admitted(text, &budget, turns)
    }

    /// Under row visibility, an attached source's error keeps its code, and its text (paths,
    /// hosts, values of rows the reader cannot see) goes to the server log under an id.
    fn for_reader(&self, e: ExecError) -> ExecError {
        const SOURCE_DETAIL: [&str; 5] = [
            "Neo.ClientError.Statement.TypeError",
            "Neo.ClientError.Statement.ArithmeticError",
            "Neo.ClientError.Statement.ArgumentError",
            "Neo.TransientError.General.DatabaseUnavailable",
            "Neo.DatabaseError.General.UnknownError",
        ];
        match e {
            ExecError::External { code, message }
                if self.visibility.is_some()
                    && SOURCE_DETAIL.contains(&code)
                    && !(code == "Neo.ClientError.Statement.ArgumentError"
                        && message.strip_prefix("warehouse: ") == Some(RESULT_TOO_LARGE)) =>
            {
                let id = uuid::Uuid::new_v4();
                eprintln!("hybrid graph error {id} (restricted reader): {code}: {message}");
                ExecError::External {
                    code,
                    message: format!(
                        "the attached virtual graph could not run this query (error id {id})"
                    ),
                }
            }
            e => e,
        }
    }

    /// A checkpoint is a non-transactional side effect: it captures committed
    /// data only, so refuse forms where it would run per row, beside staged
    /// writes, on one replica of a quorum group or under row-level visibility.
    fn checkpoint_preconditions(&self, query: &Query) -> Result<(), ExecError> {
        let position = query.clauses.iter().position(
            |clause| matches!(clause, Clause::Call { name, .. } if name == "db.checkpoint"),
        );
        let Some(position) = position else {
            return Ok(());
        };
        if position != 0 {
            return Err(ExecError::Semantic(
                "db.checkpoint must be the first clause".into(),
            ));
        }
        if self.wrote
            || query.deep_clauses().iter().any(|clause| {
                clause.writes()
                    || matches!(clause, Clause::Call { name, .. } if name != "db.checkpoint")
            })
        {
            return Err(ExecError::Semantic(
                "db.checkpoint cannot share a transaction with writes or other procedures".into(),
            ));
        }
        if self.replicated_mode || self.visibility.is_some() {
            return Err(ExecError::Forbidden(
                "db.checkpoint is unavailable for replicated or visibility-restricted transactions",
            ));
        }
        Ok(())
    }

    fn run_parsed(
        &mut self,
        query: &Query,
        params: &BTreeMap<String, Value>,
        source_bytes: usize,
    ) -> Result<QueryOutput, ExecError> {
        let run = (false, std::time::Instant::now());
        let output = self.run_parsed_with(
            query,
            params,
            source_bytes,
            run,
            &mut None,
            &mut run::execute,
        )?;
        Ok(output.expect("a private pool has nobody to give way to"))
    }

    /// `None`: it gave way to others, nothing of it was sent or written, and it begins anew once
    /// the caller has dropped `query`. It waits until `until` for others.
    fn run_parsed_with<T: FromOutput>(
        &mut self,
        query: &Query,
        params: &BTreeMap<String, Value>,
        source_bytes: usize,
        (explain, until): (bool, std::time::Instant),
        whole: &mut Option<Whole<'_, T>>,
        finish: &mut impl FnMut(
            &mut Txn<'_>,
            &run::Env<'_>,
            &plan::Plan,
        ) -> Result<(T, bool), ExecError>,
    ) -> Result<Option<T>, ExecError> {
        self.check_transaction_deadline()?;
        self.ran = true;
        if self.identified_write
            && query
                .deep_clauses()
                .iter()
                .any(|clause| matches!(clause, Clause::Call { .. }))
        {
            self.fail();
            return Err(ExecError::Forbidden(
                "procedures are unavailable in identified transactions; execute transactional Cypher only",
            ));
        }
        let batched = |clause: &&Clause| matches!(clause, Clause::Subquery { batches, .. } if batches.is_some());
        if !explain && query.deep_clauses().iter().any(batched) {
            let refusal = if !self.autocommit {
                Some("CALL { } IN TRANSACTIONS commits as it goes: send it alone, outside an explicit or managed transaction")
            } else if self.replicated_mode || self.identified_write || self.visibility.is_some() {
                Some("CALL { } IN TRANSACTIONS needs an unrestricted transaction of a standalone server")
            } else {
                None
            };
            if let Some(refusal) = refusal {
                self.fail();
                return Err(ExecError::Forbidden(refusal));
            }
        }
        self.kind = kind(query);
        if let Err(error) = self.checkpoint_preconditions(query) {
            self.fail();
            return Err(error);
        }
        self.outlasts = !explain
            && query.deep_clauses().iter().any(|clause| {
                batched(clause)
                    || matches!(clause, Clause::Call { name, .. } if name == "db.checkpoint")
            });
        let asserts_node_state = query
            .clauses
            .iter()
            .chain(query.unions.iter().flat_map(|(_, part)| part))
            .any(|clause| matches!(clause, Clause::Call { name, .. } if name == ASSERT_NODE_STATE));
        if asserts_node_state && (self.replicated_mode || self.visibility.is_some()) {
            self.fail();
            return Err(ExecError::Forbidden(
                "node state assertions require an unrestricted standalone write transaction",
            ));
        }
        if asserts_node_state && (query.clauses.len() != 1 || !query.unions.is_empty()) {
            self.fail();
            return Err(ExecError::Semantic(
                "db.assertNodeState must be the only clause of its query".into(),
            ));
        }
        let changes_catalog = query
            .clauses
            .iter()
            .any(|clause| matches!(clause, Clause::Call { name, .. } if plan::is_admin_call(name)));
        // A label or a relationship type is one catalog write, which a batch carries.
        let declares = |name: &str| matches!(name, "db.createLabel" | "db.createRelationshipType");
        let replicable = query.clauses.iter().all(|clause| {
            !matches!(clause, Clause::Call { name, .. } if plan::is_admin_call(name) && !declares(name))
        });
        if !replicable && self.replicated_mode {
            self.fail();
            let creates = |procedure: &str| {
                query
                    .clauses
                    .iter()
                    .any(|clause| matches!(clause, Clause::Call { name, .. } if name == procedure))
            };
            return Err(ExecError::Forbidden(if creates("db.createVectorIndex") {
                "vector indexes are not supported on cluster graphs yet; catalog changes are not replicated; apply them to a standalone server"
            } else if creates("db.createFulltextIndex") {
                "full-text indexes are not supported on cluster graphs yet; catalog changes are not replicated; apply them to a standalone server"
            } else {
                "a cluster graph changes its indexes only with its ontology: `brainwire cluster ontology`"
            }));
        }
        let mut limits = self.limits;
        if let Some(deadline) = self.transaction_deadline {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            limits.timeout = Some(
                limits
                    .timeout
                    .map_or(remaining, |server| server.min(remaining)),
            );
        }
        let run = self.attachments.take().map(hybrid::Run::new);
        let expanded = run.as_ref().and_then(|r| hybrid::expand_shared(r, query));
        let query = expanded.as_ref().unwrap_or(query);
        // Refusals first, then the attached graph's grant and availability: a reader without
        // the grant learns nothing about it, and a query naming it never matches nothing.
        let mut checked = run.as_ref().and_then(|r| {
            let check = || {
                hybrid::check_predicates(r, &self.catalog, query)?;
                hybrid::check_catalog_change(r, query, params)?;
                if hybrid::touches(r, &self.catalog, query) {
                    hybrid::check_touched(r, &self.catalog, query)?;
                }
                Ok(())
            };
            check().err()
        });
        let again = self.may_start_again() && run.is_none() && !explain;
        let first = std::mem::take(&mut self.fresh);
        // Nothing outside the transaction happens in it, so it may run more than once.
        let takes_turns = first
            && self.takes_turns
            && !self.replicated_mode
            && run.is_none()
            && !query.deep_clauses().iter().any(|clause| {
                matches!(clause, Clause::Call { name, .. }
                    if !plan::is_admin_call(name) && !sets_acl(name))
                    || batched(clause)
            });
        let writes = query.deep_clauses().iter().any(|clause| clause.writes());
        // A read that starts again keeps the snapshot, and nothing of this transaction is in it.
        // A write throws its changes away and begins on a fresh one.
        let again = again
            && (!writes || takes_turns)
            && !query
                .deep_clauses()
                .iter()
                .any(|clause| matches!(clause, Clause::Call { .. }));
        // Until when it may wait for its turn, and run.
        let mut ends = None;
        let reservation = self.reservation.clone().expect("active transaction");
        // What wrote holds its keys until COMMIT, so it never pauses for others.
        let reads = !self.wrote && !writes;
        reservation.parsed(again, reads);
        let cancelled = || {
            self.cancellation
                .as_ref()
                .is_some_and(|cancel| cancel.load(std::sync::atomic::Ordering::Acquire))
                || reservation.is_gone()
        };
        let result = loop {
            let result = match &run {
                _ if checked.is_some() => Err(checked.take().expect("checked above")),
                Some(r) if !explain && hybrid::whole_virtual(r, &self.catalog, query) => {
                    match whole.as_mut() {
                        // A lazy RUN streams the statement as a plain virtual graph does.
                        Some(stream) => stream(r, query, params, limits, self.reservation.as_ref()),
                        None => hybrid::run_whole(
                            r,
                            query,
                            params,
                            limits,
                            self.reservation.as_ref(),
                            self.cancellation.clone(),
                        )
                        .map(T::from_output),
                    }
                    .map(|output| (output, false))
                }
                _ => run
                    .as_ref()
                    .map_or(Ok(()), |r| hybrid::check_writes(r, &self.catalog, query))
                    .and_then(|()| {
                        execute_clauses_with(
                            self.txn.as_mut().expect("active transaction"),
                            &self.catalog,
                            query,
                            params,
                            limits,
                            source_bytes,
                            self.reservation.as_ref(),
                            self.visibility.as_ref(),
                            self.checkpoint_dir.as_deref(),
                            (run.as_ref(), explain, self.cancellation.clone()),
                            &mut *finish,
                        )
                    }),
            };
            if reservation.start_again(until) {
                self.fresh = first;
                if writes {
                    let txn = self.txn.take().expect("active transaction");
                    let txn = txn.restart(std::time::Instant::now(), &cancelled);
                    match load_catalog(self.txn.insert(txn)) {
                        Ok(catalog) => self.catalog = catalog,
                        Err(error) => break Err(error),
                    }
                }
                return Ok(None);
            }
            if !takes_turns || !matches!(result, Ok((_, true))) {
                break result;
            }
            let txn = self.txn.as_mut().expect("active transaction");
            txn.depend(Cf::Meta, b"catalog");
            if txn.claim() {
                break result;
            }
            let now = std::time::Instant::now();
            let (turn, end) = *ends.get_or_insert_with(|| {
                let end = limits.timeout.and_then(|timeout| now.checked_add(timeout));
                let turn = now + brainwire_store::txn::TURN;
                (end.map_or(turn, |end| turn.min(end)), end)
            });
            if now >= turn {
                // Answered all the same: COMMIT says whether it lost.
                break result;
            }
            // Nobody saw this result, and what it read is old or about to be.
            drop(result);
            reservation.release_kept();
            let txn = self.txn.take().expect("active transaction");
            let parked = reservation.park_tree();
            let txn = self.txn.insert(txn.restart(turn, &cancelled));
            drop(parked);
            if cancelled() || end.is_some_and(|end| std::time::Instant::now() >= end) {
                break Err(ExecError::TimedOut);
            }
            limits.timeout =
                end.map(|end| end.saturating_duration_since(std::time::Instant::now()));
            match load_catalog(txn) {
                Ok(catalog) => self.catalog = catalog,
                Err(error) => break Err(error),
            }
        };
        if let Some(txn) = &mut self.txn {
            txn.answered();
        }
        let whole = reservation.end_run(result.is_ok());
        let result = result.and_then(|output| whole.map(|()| output));
        drop(reservation);
        self.attachments = run.map(hybrid::Run::into_inner);
        match result {
            Ok((output, wrote)) => {
                self.wrote |= wrote;
                self.has_guards |= asserts_node_state;
                if changes_catalog {
                    // Later runs in this transaction see the staged catalog.
                    match load_catalog(self.txn.as_mut().expect("active transaction")) {
                        Ok(catalog) => self.catalog = catalog,
                        Err(error) => {
                            self.fail();
                            return Err(error);
                        }
                    }
                }
                self.check_transaction_deadline()?;
                Ok(Some(output))
            }
            Err(error) => {
                self.fail();
                Err(self.own_deadline(error))
            }
        }
    }

    /// Commit once, returning a store sequence for a write transaction, or
    /// `None` for read-only completion. Write sequences are durable per store;
    /// they are not global, fork-aware bookmarks or instance Raft indexes.
    /// Ordinary read-only completion drops the snapshot without checking conflicts.
    /// Explicit query guards are checked without allocating a commit sequence.
    pub fn commit(&mut self) -> Result<Option<u64>, ExecError> {
        self.check_transaction_deadline()?;
        self.reserve_write_materialization()?;
        let mut txn = self.txn.take().expect("active transaction");
        let result = if self.wrote || self.has_guards {
            // Rejects a catalog migration committed since this snapshot.
            txn.depend(Cf::Meta, b"catalog");
            txn.commit()
                .map(|sequence| self.wrote.then_some(sequence))
                .map_err(ExecError::from)
        } else {
            drop(txn);
            Ok(None)
        };
        self.reservation.take();
        self.state = if result.is_ok() {
            QueryTransactionState::Committed
        } else {
            QueryTransactionState::Failed
        };
        result
    }

    /// Trusted server integration only. The caller's immutable authenticated
    /// scope and seed must have been accepted before the first RUN.
    #[doc(hidden)]
    pub fn commit_identified(
        &mut self,
        scope: &str,
        seed: &str,
    ) -> Result<brainwire_store::db::request_ledger::CommitReceipt, IdentifiedCommitError> {
        self.check_transaction_deadline()?;
        if !self.identified_write {
            self.fail();
            return Err(ExecError::Forbidden("identified write capability required").into());
        }
        self.reserve_write_materialization()?;
        let mut txn = self.txn.take().expect("active transaction");
        if self.wrote {
            txn.depend(Cf::Meta, b"catalog");
        }
        let result = txn
            .commit_identified(scope, seed)
            .map_err(IdentifiedCommitError::Ledger);
        self.reservation.take();
        self.state = if result.is_ok() {
            QueryTransactionState::Committed
        } else {
            QueryTransactionState::Failed
        };
        result
    }

    /// Validate MVCC and export the overlay without committing locally.
    /// None completes a read-only request. Prepared writes remain nondurable
    /// until the caller's consensus/apply layer succeeds.
    pub fn prepare_replication(&mut self) -> Result<Option<PreparedReplication>, ExecError> {
        self.check_transaction_deadline()?;
        if !self.replicated_mode {
            self.fail();
            return Err(ExecError::Semantic(
                "replicated IDs must be enabled before RUN".into(),
            ));
        }
        self.reserve_write_materialization()?;
        let mut txn = self.txn.take().expect("active transaction");
        if self.wrote {
            txn.depend(Cf::Meta, b"catalog");
        }
        let result = txn
            .prepare_replication(brainwire_store::replicated_apply::ApplyLimits::default())
            .and_then(|batch| {
                batch
                    .map(|batch| {
                        let bytes = batch.canonical_bytes(
                            brainwire_store::replicated_apply::ApplyLimits::default(),
                        )?;
                        Ok(PreparedReplication {
                            expected_revision: batch.index - 1,
                            batch: bytes,
                        })
                    })
                    .transpose()
            })
            .map_err(ExecError::from);
        let result = if self
            .transaction_deadline
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            Err(ExecError::TimedOut)
        } else {
            result
        };
        self.reservation.take();
        self.state = match &result {
            Ok(Some(_)) => QueryTransactionState::Prepared,
            Ok(None) => QueryTransactionState::Committed,
            Err(_) => QueryTransactionState::Failed,
        };
        result
    }

    // Keep storage commit and replication export under the same conservative floor.
    fn reserve_write_materialization(&mut self) -> Result<(), ExecError> {
        if !self.wrote {
            return Ok(());
        }
        let estimate = self
            .txn
            .as_ref()
            .expect("active transaction")
            .estimated_memory_bytes()
            .checked_mul(3)
            .ok_or(ExecError::MemoryLimit {
                limit: self.limits.memory_bytes,
                attempted: usize::MAX,
            });
        let result = estimate.and_then(|estimate| {
            Budget::new(self.limits, self.reservation.as_ref()).charge(estimate)
        });
        if result.is_err() {
            self.fail();
        }
        result
    }

    /// Account for an engine-owned control procedure using the ordinary RUN budget.
    /// Parameters have already been decoded by the transport at this boundary.
    pub fn admit_control_request(
        &mut self,
        source_bytes: usize,
        params: &BTreeMap<String, Value>,
    ) -> Result<(), ExecError> {
        self.check_transaction_deadline()?;
        self.ran = true;
        let result = (|| {
            let budget = Budget::new(self.limits, self.reservation.as_ref());
            budget.charge(source_bytes)?;
            budget.charge(budget::map_bytes(params))?;
            budget.charge(
                self.txn
                    .as_ref()
                    .expect("active transaction")
                    .estimated_memory_bytes(),
            )
        })();
        if result.is_err() {
            self.fail();
        }
        result
    }

    /// Share the reservation with result owners without charging the bytes again.
    pub fn output_memory_lease(&self) -> QueryMemoryLease {
        QueryMemoryLease {
            _reservation: self.reservation.clone(),
            limit: self.limits.memory_bytes,
        }
    }

    /// Discard storage work while retaining conservative accounting for rows
    /// still owned by the transport. Dropping the lease releases those bytes.
    pub fn rollback_retaining_memory(&mut self) -> QueryMemoryLease {
        let lease = QueryMemoryLease {
            _reservation: self.reservation.take(),
            limit: self.limits.memory_bytes,
        };
        self.rollback();
        lease
    }

    /// Discard active writes and release the snapshot. Safe to call repeatedly.
    pub fn rollback(&mut self) {
        if self.state == QueryTransactionState::Active {
            self.txn.take();
            self.reservation.take();
            self.state = QueryTransactionState::RolledBack;
        }
    }
}

/// The transaction's catalog. Reading it for update makes a write transaction
/// conflict with any catalog change that commits first.
fn load_catalog(txn: &Txn<'_>) -> Result<Catalog, ExecError> {
    Ok(match txn.get(Cf::Meta, b"catalog")? {
        Some(bytes) => {
            serde_json::from_slice(&bytes).map_err(|e| StoreError::Catalog(e.to_string()))?
        }
        None => Catalog {
            version: 0,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        },
    })
}

/// Runs a read-only catalog inspection (`CALL db.schema()`, `db.labels()`, `SHOW INDEXES`, ...) against
/// `catalog` instead of the one stored in `db`, with exactly the YIELD/WHERE/RETURN forms, row
/// shapes and errors of a stored graph. A host that has a schema but no store of its own (a virtual
/// graph) passes an empty `db`; nothing is read from or written to it. The run gets `budget`'s
/// per-query limits, pool, deadline and cancellation, as a stored RUN does; `access` authorizes
/// each procedure as it would on a stored graph.
pub fn run_catalog_query(
    db: &Database,
    catalog: Catalog,
    query: &str,
    params: &BTreeMap<String, Value>,
    visibility: Option<ReadVisibility>,
    access: QueryAccess,
    budget: &ExternalQueryBudget,
) -> Result<QueryOutput, ExecError> {
    let mut transaction = QueryTransaction::begin_with_pool(db, budget.limits(), budget.pool())?;
    if let Some(deadline) = budget.deadline() {
        transaction = transaction.with_deadline(deadline);
    }
    transaction.catalog = catalog;
    if let Some(visibility) = visibility {
        transaction = transaction.with_read_visibility(visibility)?;
    }
    let cancellation = budget.cancellation();
    transaction.run_authorized(query, params, access, None, |txn, env, plan| {
        env.budget
            .set_cancellation(std::sync::Arc::clone(&cancellation));
        run::execute(txn, env, plan)
    })
}

/// Runs an already parsed `query` that reads no graph data (its rows come in `params`) on the empty
/// store `db`, under `budget`'s limits, pool, deadline and cancellation.
pub fn run_without_graph(
    db: &Database,
    query: &Query,
    params: &BTreeMap<String, Value>,
    budget: &ExternalQueryBudget,
) -> Result<QueryOutput, ExecError> {
    let mut transaction = QueryTransaction::begin_with_pool(db, budget.limits(), budget.pool())?;
    if let Some(deadline) = budget.deadline() {
        transaction = transaction.with_deadline(deadline);
    }
    let cancellation = budget.cancellation();
    let output = transaction.run_parsed_with(
        query,
        params,
        0,
        (false, std::time::Instant::now()),
        &mut None,
        &mut |txn, env, plan| {
            env.budget
                .set_cancellation(std::sync::Arc::clone(&cancellation));
            run::execute(txn, env, plan)
        },
    )?;
    output.ok_or(ExecError::TimedOut)
}

/// A parsed query, and its place in the memory of queries until it is dropped.
pub struct Parsed {
    pub query: Query,
    _held: Vec<(QueryOutputLease, Option<budget::TextHold>)>,
}

/// What a parse takes without asking: the texts people write are far below it.
const PARSE_FREE: usize = 64 << 10;
/// Shorter texts are not worth reading twice: their tokens alone never need more than that.
const WEIGHED: usize = 1 << 10;

/// Parses `text`, asking `budget` before the tokens and the tree take memory. Beside the caller's
/// own charges, not among them: the limit of one query is for what it does. `turns`: a statement
/// known to be heavy waits for its slot here.
fn parse_admitted(text: &str, budget: &Budget<'_>, turns: bool) -> Result<Parsed, ExecError> {
    if text.len() > budget.limit() {
        return Err(ExecError::MemoryLimit {
            limit: budget.limit(),
            attempted: text.len(),
        });
    }
    // A long text is weighed first: one that can never fit is refused at once, and another
    // waits for all it needs while it holds nothing. Two that each waited for the rest with half
    // of theirs in hand would wait for each other.
    let (mut kept, mut meanwhile) = (0, 0);
    if text.len() > WEIGHED {
        (kept, meanwhile) = weigh(text)?;
        if kept + meanwhile > budget.limit() {
            return Err(ExecError::MemoryLimit {
                limit: budget.limit(),
                attempted: kept + meanwhile,
            });
        }
        if kept + meanwhile <= PARSE_FREE {
            (kept, meanwhile) = (0, 0);
        }
    }
    loop {
        let (mut tokens, mut held) = (vec![], vec![]);
        let (mut free, mut asked, mut refused) = (PARSE_FREE, 0usize, None);
        let alone = budget.may_stand();
        if let Some((tree, list)) = budget.admit_text(kept, meanwhile, turns)? {
            (asked, free) = (kept + meanwhile, free + kept + meanwhile);
            held.push(tree);
            tokens.push(list);
        }
        let parsed = parse_within(text, &mut |wanted, keeps| {
            if wanted <= free {
                free -= wanted;
                return true;
            }
            let more = (wanted - free).max(PARSE_FREE);
            asked = asked.saturating_add(more);
            let lease = if asked > budget.limit() {
                Err(ExecError::MemoryLimit {
                    limit: budget.limit(),
                    attempted: asked,
                })
            } else if alone {
                budget.at_once(|| budget.lease_text(more))
            } else {
                budget.lease_text(more)
            };
            match lease {
                Ok(lease) if keeps => {
                    let hold = budget.hold_text(&lease);
                    held.push((lease, hold));
                }
                Ok(lease) => tokens.push(lease),
                Err(error) => {
                    refused = Some(error);
                    return false;
                }
            }
            free = free + more - wanted;
            true
        });
        match refused {
            None => {
                return Ok(Parsed {
                    query: parsed?,
                    _held: held,
                })
            }
            // It takes more than its tokens told and others have the rest: it gives back what it
            // has, waits for that much more than it asked for so far, and is parsed again.
            Some(ExecError::MemoryPoolExhausted { .. } | ExecError::ProcessMemoryLimit { .. })
                if alone && asked < budget.largest_text() =>
            {
                kept = (2 * asked).min(budget.largest_text()) - meanwhile;
            }
            Some(error) => return Err(error),
        }
    }
}

/// Execute and atomically commit a single query.
pub fn execute(
    db: &Database,
    query: &str,
    params: &BTreeMap<String, Value>,
) -> Result<QueryOutput, ExecError> {
    execute_with_limits(db, query, params, ExecutionLimits::default())
}

/// Conservative per-RUN allocation guard; limits are not a hard RSS ceiling.
pub fn execute_with_limits(
    db: &Database,
    query: &str,
    params: &BTreeMap<String, Value>,
    limits: ExecutionLimits,
) -> Result<QueryOutput, ExecError> {
    // Preserve syntax-error precedence over catalog loading for this API.
    let source_bytes = query.len();
    let parsed = parse_admitted(query, &Budget::new(limits, None), false)?;
    let mut transaction = QueryTransaction::begin_with_limits(db, limits)?.autocommit();
    let output = transaction.run_parsed(&parsed.query, params, source_bytes)?;
    transaction.commit()?;
    Ok(output)
}

/// The `RunOutput` of a query: rows that hold graph entities and wrote nothing stay
/// handles, materialized one PULL page at a time (`QueryTransaction::fetch`).
fn finish_streaming(
    txn: &mut Txn<'_>,
    env: &run::Env<'_>,
    plan: &plan::Plan,
) -> Result<(RunOutput, bool), ExecError> {
    let (fields, rows, wrote) = run::execute_rows(txn, env, plan)?;
    finish_rows(txn, env, fields, rows, wrote)
}

fn finish_rows(
    txn: &Txn<'_>,
    env: &run::Env<'_>,
    fields: Vec<String>,
    rows: Vec<run::Row>,
    wrote: bool,
) -> Result<(RunOutput, bool), ExecError> {
    // Virtual values live in this RUN's arena: materialize them now.
    if wrote || env.hybrid.is_some() || !rows.iter().any(|row| row.iter().any(val::Val::has_entity))
    {
        let output = run::output_rows(&env.ctx(txn), env.budget, fields, rows)?;
        return Ok((RunOutput::Ready(output), wrote));
    }
    let bytes = rows.iter().fold(0usize, |sum, row| {
        sum.saturating_add(Budget::row_bytes(row))
    });
    Ok((
        RunOutput::Stream(QueryStream {
            fields,
            rows: rows.into(),
            bytes,
        }),
        wrote,
    ))
}

fn sets_acl(procedure: &str) -> bool {
    matches!(procedure, "db.setNodeAcl" | "db.setNodeAcls")
}

fn mutates(clause: &Clause) -> bool {
    clause.writes()
        || matches!(clause, Clause::Call { name, .. } if sets_acl(name) || name == "db.checkpoint" || name == ASSERT_NODE_STATE || plan::is_admin_call(name))
}

/// Whether the query changes neither the graph, nor its schema, nor anything else.
pub fn only_reads(query: &Query) -> bool {
    kind(query) == "r"
}

/// The Bolt query type.
fn kind(query: &Query) -> &'static str {
    let clauses = query.deep_clauses();
    if clauses.iter().any(
        |clause| matches!(clause, Clause::Call { name, .. } if plan::is_admin_call(name) || name == "db.checkpoint"),
    ) {
        "s"
    } else if !clauses.into_iter().any(mutates) {
        "r"
    } else if matches!(query.clauses.last(), Some(Clause::Return(_))) {
        "rw"
    } else {
        "w"
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_clauses_with<T: FromOutput>(
    txn: &mut Txn<'_>,
    catalog: &Catalog,
    query: &Query,
    params: &BTreeMap<String, Value>,
    limits: ExecutionLimits,
    source_bytes: usize,
    reservation: Option<&budget::Reservation>,
    visibility: Option<&Arc<ReadVisibility>>,
    checkpoint_dir: Option<&std::path::Path>,
    (hybrid, explain, cancellation): (
        Option<&hybrid::Run>,
        bool,
        Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    ),
    finish: impl FnOnce(&mut Txn<'_>, &run::Env<'_>, &plan::Plan) -> Result<(T, bool), ExecError>,
) -> Result<(T, bool), ExecError> {
    let clauses = query.deep_clauses();
    if visibility.is_some() && clauses.iter().copied().any(mutates) {
        return Err(ExecError::Forbidden(
            "read visibility transactions cannot mutate the graph or ACL metadata",
        ));
    }
    // Keep procedure-level metadata restrictions even when row visibility is open.
    let calls_procedure = clauses
        .iter()
        .any(|clause| matches!(clause, Clause::Call { .. }));
    // `db.labels()` / `db.relationshipTypes()` / `db.schema()` also list the readable attached
    // graphs' names.
    let lists_names = clauses.iter().any(|clause| {
        matches!(clause, Clause::Call { name, .. }
            if name == "db.labels" || name == "db.relationshipTypes" || name == "db.schema")
    });
    // Ordinary allow-all reads skip ACL decoding while retaining the write guard above.
    let visibility = visibility.filter(|policy| !policy.sees_everything() || calls_procedure);
    let counted;
    let query = match (
        explain,
        counted_query(txn, catalog, query, visibility, hybrid)?,
    ) {
        (false, Some(answer)) => {
            counted = answer;
            &counted
        }
        _ => query,
    };
    let budget = Budget::new(limits, reservation);
    budget.charge(source_bytes)?;
    budget.charge(budget::map_bytes(params))?;
    budget.charge(txn.estimated_memory_bytes())?;
    let empty = plan::Vars::default();
    let plan = plan::plan(
        query,
        &Context {
            txn,
            catalog,
            params,
            budget: &budget,
            visibility,
            checkpoint_dir,
            vars: &empty,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid,
        },
    )
    .map_err(ExecError::at_compile_time)?;
    let remotes = plan
        .parts
        .iter()
        .any(|p| !hybrid::remotes(&p.ops).is_empty());
    if explain {
        let ctx = Context {
            txn,
            catalog,
            params,
            budget: &budget,
            visibility,
            checkpoint_dir,
            vars: &plan.vars,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid,
        };
        return Ok((
            // The snapshot sequence shows write activity: not for a restricted reader (L2).
            T::from_output(hybrid::explain(
                &ctx,
                &plan,
                txn.snapshot_commit_sequence()
                    .filter(|_| visibility.is_none()),
            )?),
            false,
        ));
    }
    // A plan without remote operators runs exactly as on a graph without attachments.
    let hybrid = hybrid.filter(|_| remotes || lists_names);
    if let Some(run) = hybrid {
        hybrid::check_plan(run, &plan)?;
        // Fragments watch the session's flag; a stored-only plan keeps today's path.
        if let Some(flag) = cancellation {
            budget.set_cancellation(flag);
        }
    }
    let param_vals: BTreeMap<String, val::Val> = params
        .iter()
        .map(|(k, v)| (k.clone(), val::Val::from(v)))
        .collect();
    let env = run::Env {
        planned: catalog,
        newer: Default::default(),
        params,
        budget: &budget,
        visibility,
        checkpoint_dir,
        vars: &plan.vars,
        cache: NodeCache::default(),
        param_vals: &param_vals,
        in_sets: eval::InSets::new(&param_vals),
        hybrid,
    };
    finish(txn, &env, &plan)
}

/// `MATCH (n[:Label]) RETURN count(n)` and `MATCH ()-[r[:TYPE]]->() RETURN count(r)` (or
/// `count(*)`) answered from the counts the store keeps on commit, as `RETURN <n>`: no scan.
/// Only for a reader that sees every node, stored names, and a snapshot whose counts are exact
/// (see `brainwire_store::counts`); anything else runs as written.
fn counted_query(
    txn: &Txn<'_>,
    catalog: &Catalog,
    query: &Query,
    visibility: Option<&Arc<ReadVisibility>>,
    hybrid: Option<&hybrid::Run>,
) -> Result<Option<Query>, ExecError> {
    use crate::ast::{Direction, Expr};
    let (
        [Clause::Match {
            optional: false,
            patterns,
            where_: None,
        }, Clause::Return(projection)],
        true,
    ) = (query.clauses.as_slice(), query.unions.is_empty())
    else {
        return Ok(None);
    };
    let ([pattern], [item]) = (patterns.as_slice(), projection.items.as_slice()) else {
        return Ok(None);
    };
    if visibility.is_some_and(|v| !v.sees_everything())
        || projection.distinct
        || projection.star
        || !projection.order.is_empty()
        || projection.skip.is_some()
        || projection.limit.is_some()
        || pattern.path.is_some()
        || !pattern.start.props.is_empty()
    {
        return Ok(None);
    }
    let counted_var = match &item.expr {
        Expr::CountStar => None,
        Expr::Call {
            name,
            distinct: false,
            args,
        } if name == "count" => match args.as_slice() {
            [Expr::Var(var)] => Some(var.as_str()),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    enum Target<'q> {
        Nodes(Option<&'q str>),
        Edges(Option<&'q str>),
    }
    let target = match pattern.hops.as_slice() {
        [] => {
            if counted_var.is_some_and(|v| pattern.start.var.as_deref() != Some(v)) {
                return Ok(None);
            }
            match pattern.start.labels.as_slice() {
                [] => Target::Nodes(None),
                [label] => Target::Nodes(Some(label.as_str())),
                _ => return Ok(None),
            }
        }
        [(rel, end)] => {
            if counted_var.is_some_and(|v| rel.var.as_deref() != Some(v))
                || !pattern.start.labels.is_empty()
                || !end.labels.is_empty()
                || !end.props.is_empty()
                || !rel.props.is_empty()
                || rel.length.is_some()
                || rel.direction == Direction::Both
                || pattern.start.var.is_some() && pattern.start.var == end.var
            {
                return Ok(None);
            }
            match rel.types.as_slice() {
                [] => Target::Edges(None),
                [ty] => Target::Edges(Some(ty.as_str())),
                _ => return Ok(None),
            }
        }
        _ => return Ok(None),
    };
    // An attached graph may hold nodes and relationships of its own.
    let stored = match target {
        Target::Nodes(Some(label)) => catalog.node_type(label).is_some(),
        Target::Edges(Some(ty)) => catalog.edge_type(ty).is_some(),
        Target::Nodes(None) | Target::Edges(None) => hybrid.is_none(),
    };
    if !stored {
        return Ok(None);
    }
    let Some(counts) = txn.counts()? else {
        return Ok(None);
    };
    let n = match target {
        Target::Nodes(Some(label)) => counts
            .nodes
            .get(&catalog.node_type(label).expect("stored label").id)
            .copied()
            .unwrap_or(0),
        Target::Edges(Some(ty)) => counts
            .edges
            .get(&catalog.edge_type(ty).expect("stored type").id)
            .copied()
            .unwrap_or(0),
        Target::Nodes(None) => counts.total_nodes(),
        Target::Edges(None) => counts.total_edges(),
    };
    Ok(Some(Query {
        clauses: vec![Clause::Return(crate::ast::Projection {
            distinct: false,
            star: false,
            items: vec![crate::ast::ReturnItem {
                expr: Expr::Literal(Value::Int(i64::try_from(n).unwrap_or(i64::MAX))),
                alias: Some(item.name().to_owned()),
                text: item.text.clone(),
            }],
            order: Vec::new(),
            skip: None,
            limit: None,
            where_: None,
        })],
        unions: Vec::new(),
    }))
}

/// How a lazy RUN streams a query that runs whole on the attached graph (rule 5).
type Whole<'w, T> = &'w mut dyn FnMut(
    &hybrid::Run,
    &Query,
    &BTreeMap<String, Value>,
    ExecutionLimits,
    Option<&budget::Reservation>,
) -> Result<T, ExecError>;

/// What a RUN answers when it is complete before the stored executor runs (EXPLAIN, a query
/// run whole on the attached graph).
pub(crate) trait FromOutput {
    fn from_output(output: QueryOutput) -> Self;
}
impl FromOutput for QueryOutput {
    fn from_output(output: QueryOutput) -> Self {
        output
    }
}
impl FromOutput for RunOutput {
    fn from_output(output: QueryOutput) -> Self {
        RunOutput::Ready(output)
    }
}
impl FromOutput for LazyRun {
    fn from_output(output: QueryOutput) -> Self {
        LazyRun::Output(RunOutput::Ready(output))
    }
}

/// What a restricted reader learns of an attached scan over the row cap or the byte limit:
/// already free of detail, so it passes the restricted-reader error filter unchanged.
pub const RESULT_TOO_LARGE: &str =
    "result too large; add a selective filter, or aggregate with SQL on the source";

/// `EXPLAIN` (any case) and the rest of the statement.
pub fn explain_prefix(q: &str) -> Option<&str> {
    let q = q.trim_start();
    let head = q.get(..7)?;
    let rest = &q[7..];
    (head.eq_ignore_ascii_case("explain") && rest.starts_with(char::is_whitespace)).then_some(rest)
}

#[cfg(test)]
mod embedded_output_tests {
    use super::*;
    use brainwire_store::db::{Database, Resources, StoreConfig};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier,
    };

    #[test]
    fn restricted_source_errors_only_keep_the_generic_row_limit_message() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let transaction =
            QueryTransaction::begin_with_limits(&database, ExecutionLimits::default())
                .unwrap()
                .with_read_visibility(ReadVisibility::default())
                .unwrap();
        let code = "Neo.ClientError.Statement.ArgumentError";
        let generic = format!("warehouse: {RESULT_TOO_LARGE}");
        let detail = format!("{generic} with source-specific diagnostics");
        for (original, masked) in [(generic, false), (detail, true)] {
            let ExecError::External {
                code: actual,
                message,
            } = transaction.for_reader(ExecError::External {
                code,
                message: original.clone(),
            })
            else {
                panic!("expected a source error");
            };
            assert_eq!(actual, code);
            if masked {
                assert!(message.contains("error id"));
                assert!(!message.contains("source-specific diagnostics"));
            } else {
                assert_eq!(message, original);
            }
        }
    }

    #[test]
    fn embedded_output_leases_share_capacity_and_release_credit() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let transaction = QueryTransaction::begin_with_limits(
            &database,
            ExecutionLimits {
                memory_bytes: 100,
                timeout: None,
            },
        )
        .unwrap();
        let lease = transaction.output_memory_lease();
        let other = transaction.output_memory_lease();
        let first = lease.reserve_output(60).unwrap();
        assert!(matches!(
            other.reserve_output(60),
            Err(ExecError::MemoryLimit {
                limit: 100,
                attempted: 120
            })
        ));
        drop(first);
        let second = other.reserve_output(60).unwrap();
        drop(second);
        lease.reserve_output(100).unwrap();
    }

    #[test]
    fn embedded_output_reservations_are_bounded_under_concurrency() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let transaction = QueryTransaction::begin_with_limits(
            &database,
            ExecutionLimits {
                memory_bytes: 100,
                timeout: None,
            },
        )
        .unwrap();
        let lease = transaction.output_memory_lease();
        let barrier = Arc::new(Barrier::new(9));
        let accepted = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let lease = lease.clone();
                let barrier = Arc::clone(&barrier);
                let accepted = &accepted;
                scope.spawn(move || {
                    barrier.wait();
                    let output = lease.reserve_output(60);
                    if output.is_ok() {
                        accepted.fetch_add(1, Ordering::Relaxed);
                    }
                    barrier.wait();
                    barrier.wait();
                    drop(output);
                });
            }
            barrier.wait();
            barrier.wait();
            let count = accepted.load(Ordering::Relaxed);
            barrier.wait();
            assert_eq!(count, 1);
        });
        lease.reserve_output(100).unwrap();
    }

    #[test]
    fn private_output_budget_spans_runs_and_survives_rollback() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mut transaction = QueryTransaction::begin_with_limits(
            &database,
            ExecutionLimits {
                memory_bytes: 32_768,
                timeout: None,
            },
        )
        .unwrap();
        let params = BTreeMap::from([("text".into(), Value::Str("x".repeat(1500)))]);
        let first = transaction.run("RETURN $text", &params).unwrap();
        let lease = transaction.output_memory_lease();
        let first_credit = lease.reserve_output(20_000).unwrap();
        let second = transaction.run("RETURN $text", &params).unwrap();
        assert_eq!(first.rows, second.rows);
        transaction.rollback();
        assert_eq!(transaction.state(), QueryTransactionState::RolledBack);
        drop(transaction);
        assert!(lease.reserve_output(20_000).is_err());
        drop(first_credit);
        lease.reserve_output(20_000).unwrap();
        // The result owner keeps the execution high-water until its lease drops.
        assert!(lease.reserve_output(32_768).is_err());
    }

    #[test]
    fn private_pool_does_not_change_shared_pool_observability() {
        let directory = tempfile::tempdir().unwrap();
        let database =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let query = "CALL db.memory() YIELD poolLimitBytes,poolReservedBytes,poolPeakBytes,poolRejections,processHeadroomBytes,processLimitBytes,processRssBytes RETURN poolLimitBytes,poolReservedBytes,poolPeakBytes,poolRejections,processHeadroomBytes,processLimitBytes,processRssBytes";
        for limits in [
            ExecutionLimits::default(),
            ExecutionLimits {
                memory_bytes: 32_768,
                timeout: None,
            },
        ] {
            let mut transaction = QueryTransaction::begin_with_limits(&database, limits).unwrap();
            let output = transaction.run(query, &BTreeMap::new()).unwrap();
            assert_eq!(output.rows, vec![vec![Out::Value(Value::Null); 7]]);
        }
        let pool = Arc::new(QueryMemoryPool::new(1 << 20));
        let mut transaction =
            QueryTransaction::begin_with_pool(&database, ExecutionLimits::default(), pool).unwrap();
        let output = transaction.run(query, &BTreeMap::new()).unwrap();
        assert_eq!(output.rows[0][0], Out::Value(Value::Int(1 << 20)));
        assert_eq!(output.rows[0][5], Out::Value(Value::Null));
        assert_eq!(output.rows[0][6], Out::Value(Value::Null));
    }

    #[test]
    fn db_storage_reports_disk_and_rocksdb_state_to_administrators_only() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("g");
        let database = Database::open(&path, &Resources::new(StoreConfig::for_tests())).unwrap();
        std::fs::create_dir_all(directory.path().join(".vgraphs/cache")).unwrap();
        std::fs::write(directory.path().join(".vgraphs/cache/x"), [0u8; 100]).unwrap();
        let query = "CALL db.storage() YIELD directoryBytes, walBytes, virtualGraphBytes, volumeFreeBytes, families RETURN directoryBytes, walBytes, virtualGraphBytes, volumeFreeBytes, [f IN families WHERE f.name = 'node' | size(f.levels)] AS levels";
        let mut transaction = QueryTransaction::begin(&database).unwrap();
        let output = transaction.run(query, &BTreeMap::new()).unwrap();
        let row = &output.rows[0];
        let Out::Value(Value::Int(dir)) = row[0] else {
            panic!("{row:?}")
        };
        assert!(dir > 0);
        assert!(matches!(row[1], Out::Value(Value::Int(n)) if n >= 0));
        assert_eq!(row[2], Out::Value(Value::Int(100)));
        assert!(matches!(row[3], Out::Value(Value::Int(n)) if n > 0));
        assert_eq!(row[4], Out::Value(Value::List(vec![Value::Int(7)])));
        transaction.rollback();
        // The YIELD columns are a contract with clients: append only.
        let mut transaction = QueryTransaction::begin(&database).unwrap();
        let output = transaction
            .run("CALL db.storage()", &BTreeMap::new())
            .unwrap();
        assert_eq!(
            output.fields,
            [
                "directoryBytes",
                "sstFiles",
                "sstBytes",
                "walBytes",
                "newestSstAt",
                "virtualGraphBytes",
                "volumeFreeBytes",
                "volumeTotalBytes",
                "families",
                "processRssBytes",
                "processLimitBytes",
                "estimatedNodeKeys",
                "estimatedEdgeKeys",
            ]
        );
        assert!(matches!(
            output.rows[0][11],
            Out::Value(Value::Int(n)) if n >= 0
        ));
        transaction.rollback();
        let mut transaction = QueryTransaction::begin(&database).unwrap();
        let denied = transaction.run_with_access(
            "CALL db.storage()",
            &BTreeMap::new(),
            QueryAccess {
                write: false,
                instance_admin: false,
            },
        );
        assert!(matches!(denied, Err(ExecError::Forbidden(_))), "{denied:?}");
    }
}
