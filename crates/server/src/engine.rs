//! Cypher/Bolt value conversion and the durable per-connection engine.

use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc,
};
use std::thread;
use std::time::{Duration, Instant};

use brainwire_bolt::auth::{AccessContext, GraphAccess};
use brainwire_bolt::packstream::{PackValue, MAX_DEPTH};
use brainwire_bolt::session::{
    EngineError, Lasting, OutputMemory, QueryEngine, QueryResult, Route,
};
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{
    explain_prefix, ExecError, LazyRun, Out, QueryAccess, QueryOutput, QueryStream,
    QueryTransaction, RunOutput,
};
use brainwire_store::txn::Changes;

use crate::cluster::{Replica, NOT_APPLIED};
use crate::databases::Databases;
use crate::memory_pressure::PressureGuard;
#[path = "graph_ddl.rs"]
mod graph_ddl;
#[cfg(all(test, feature = "virtual-duckdb-engine"))]
#[path = "hybrid_tests.rs"]
mod hybrid_tests;
#[path = "online_admin.rs"]
mod online_admin;
#[path = "standalone_requests.rs"]
mod standalone_requests;
#[cfg(feature = "virtual-duckdb-engine")]
#[path = "virtual_engine.rs"]
mod virtual_engine;

enum Command {
    SetAccess(AccessContext, mpsc::Sender<Result<(), EngineError>>),
    Begin(
        Option<String>,
        bool,
        Option<String>,
        Option<ReadVisibility>,
        Option<(Instant, Duration)>,
        bool, // implicit autocommit RUN, distinct from an explicit BEGIN
        mpsc::Sender<Result<(), EngineError>>,
    ),
    /// The snapshot the next BEGIN reads (`tx_metadata.brainwire_snapshot`).
    At(PackValue, mpsc::Sender<Result<(), EngineError>>),
    /// The result and how many of its rows the worker still holds (deferred).
    Run(
        Option<String>,
        String,
        PackValue,
        mpsc::Sender<Result<(QueryResult, usize), EngineError>>,
    ),
    /// Up to n deferred rows of the current result, or drop them unread, and how many
    /// rows are left (`LAZY_OPEN` while a lazy result is still being produced).
    Pull(usize, bool, mpsc::Sender<Result<PulledRows, EngineError>>),
    Check(mpsc::Sender<Result<(), EngineError>>),
    /// Account for this many bytes of rows the session keeps while the next RUN goes on.
    Hold(
        usize,
        mpsc::Sender<Result<Option<OutputMemory>, EngineError>>,
    ),
    /// The database a ROUTE means; outside a transaction only.
    Route(Option<String>, mpsc::Sender<Result<Route, EngineError>>),
    Commit(mpsc::Sender<Result<Option<String>, EngineError>>),
    Abort(mpsc::Sender<Result<(), EngineError>>),
}

/// Rows of one PULL and how many are left (`LAZY_OPEN` while a lazy result runs).
type PulledRows = (Vec<Vec<PackValue>>, usize, Option<OutputMemory>, usize);

/// What lets a RUN of one connection start.
#[derive(Clone)]
pub(crate) struct RunAdmission {
    pressure: Arc<PressureGuard>,
    pool: Arc<brainwire_cypher::QueryMemoryPool>,
    /// The client left or sent RESET: ends waits and running work, never a commit that began.
    gone: Arc<AtomicBool>,
    /// What the last RUN did that a rollback does not undo.
    lasting: Arc<std::sync::Mutex<Lasting>>,
    /// The last RUN was a read of its own that is over, and this its bookmark if it has one.
    ended: Arc<std::sync::Mutex<Option<Option<String>>>>,
}

impl RunAdmission {
    fn lasts(&self, lasting: Lasting) {
        *self.lasting.lock().unwrap_or_else(|e| e.into_inner()) = lasting;
    }

    fn ended(&self) -> std::sync::MutexGuard<'_, Option<Option<String>>> {
        self.ended.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Ok when process and container memory let a new RUN start, after waiting in the query
    /// pool's line if they do not and `server.admission_wait_ms` is set.
    /// An `open` transaction that ran before goes ahead of new queries: they may need what it holds.
    pub(crate) fn admit(
        &self,
        deadline: Option<Instant>,
        open: Option<&QueryTransaction<'_>>,
    ) -> Result<(), EngineError> {
        let gone = || self.gone.load(Ordering::Acquire);
        let attempt = || self.pressure.check().map_or(Ok(()), Err);
        match open {
            Some(transaction) => transaction.wait_at_gate(deadline, &gone, attempt),
            None => self.pool.wait_to_start(deadline, &gone, attempt),
        }
        .map_err(|shut| {
            let denied = self.pressure.deny(shut);
            // The client's own time ended: another try would be for nobody.
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return execution_error(brainwire_cypher::ExecError::TimedOut);
            }
            denied
        })
    }
}

/// One worker owns each connection's scoped storage transaction. The worker's
/// local database handle outlives its transaction, without unsafe lifetimes.
///
/// The worker starts with the first command that needs it: a connection that never runs a query
/// has none, and a thread that the system refuses is the answer to that command.
pub struct DbEngine {
    databases: Arc<Databases>,
    default_database: String,
    access: AccessContext,
    replica: Option<Arc<Replica>>,
    sender: Option<mpsc::SyncSender<Command>>,
    /// Joined on drop: the worker holds the databases and has run RocksDB on its thread, so it
    /// must be gone (its storage handles closed, its thread-local state destroyed) before the
    /// engine's owner goes on. A detached worker that outlives `main` runs RocksDB's thread-exit
    /// cleanup against statics the process is already destroying (`pthread lock: Invalid
    /// argument`, SIGABRT), and may be the last owner that closes the stores.
    worker: Option<thread::JoinHandle<()>>,
    admission: RunAdmission,
    /// The open transaction's client deadline.
    deadline: Option<Instant>,
    deferred: usize,
    pull_memory: Option<OutputMemory>,
    last_pull_consumed: Option<usize>,
    /// The open transaction had a successful RUN.
    ran: bool,
    /// What an autocommit BEGIN answers, read with the answer of its RUN: one wait, not two.
    begun: Option<mpsc::Receiver<Result<(), EngineError>>>,
    /// Nothing the worker answered since the last transaction ended was an error.
    sound: bool,
}

impl DbEngine {
    pub fn new(databases: Arc<Databases>, default_database: String) -> Self {
        Self::with_access(
            databases,
            default_database,
            AccessContext::Unrestricted,
            None,
        )
    }

    pub fn new_protected(databases: Arc<Databases>, default_database: String) -> Self {
        Self::with_access(
            databases,
            default_database,
            AccessContext::Unauthenticated,
            None,
        )
    }

    pub(crate) fn new_replicated(
        databases: Arc<Databases>,
        default_database: String,
        replica: Arc<Replica>,
    ) -> Self {
        Self::with_access(
            databases,
            default_database,
            AccessContext::Unauthenticated,
            Some(replica),
        )
    }

    fn with_access(
        databases: Arc<Databases>,
        default_database: String,
        access: AccessContext,
        replica: Option<Arc<Replica>>,
    ) -> Self {
        Self::with_pressure(
            databases,
            default_database,
            access,
            replica,
            PressureGuard::shared(),
        )
    }

    fn with_pressure(
        databases: Arc<Databases>,
        default_database: String,
        access: AccessContext,
        replica: Option<Arc<Replica>>,
        pressure: Arc<PressureGuard>,
    ) -> Self {
        let admission = RunAdmission {
            pressure,
            pool: databases.query_pool(),
            gone: Arc::default(),
            lasting: Arc::default(),
            ended: Arc::default(),
        };
        Self {
            databases,
            default_database,
            access,
            replica,
            sender: None,
            worker: None,
            admission,
            deadline: None,
            deferred: 0,
            pull_memory: None,
            last_pull_consumed: None,
            ran: false,
            begun: None,
            sound: true,
        }
    }

    fn started(&mut self) -> Result<&mpsc::SyncSender<Command>, EngineError> {
        if self.sender.is_none() {
            let (sender, receiver) = mpsc::sync_channel(2);
            let (databases, name) = (Arc::clone(&self.databases), self.default_database.clone());
            let (access, replica) = (self.access.clone(), self.replica.clone());
            let admission = self.admission.clone();
            let worker = brainwire_core::threads::spawn("brainwire-query", move || {
                worker(receiver, databases, name, access, replica, admission)
            })
            .map_err(|refused| execution_error(refused.into()))?;
            self.worker = Some(worker);
            self.sender = Some(sender);
        }
        self.sender.as_ref().ok_or_else(worker_error)
    }

    fn ask<T>(
        &mut self,
        command: impl FnOnce(mpsc::Sender<Result<T, EngineError>>) -> Command,
    ) -> Result<T, EngineError> {
        let (reply, receiver) = mpsc::channel();
        self.started()?
            .send(command(reply))
            .map_err(|_| worker_error())?;
        let answer = receiver.recv().unwrap_or_else(|_| Err(worker_error()));
        // Without a BEGIN what came after it means nothing.
        let answer = match self.begun.take().map(|begun| begun.recv()) {
            Some(Ok(Err(refused))) => Err(refused),
            _ => answer,
        };
        self.sound &= answer.is_ok();
        answer
    }
}

impl Drop for DbEngine {
    fn drop(&mut self) {
        // Closing the channel ends the worker's loop once its current command is done.
        self.sender = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl QueryEngine for DbEngine {
    fn set_access(&mut self, access: AccessContext) -> Result<(), EngineError> {
        if self.sender.is_none() {
            self.access = access;
            return Ok(());
        }
        self.ask(|reply| Command::SetAccess(access, reply))
    }

    fn begin(&mut self, db: Option<&str>) -> Result<(), EngineError> {
        self.deadline = None;
        self.ask(|reply| {
            Command::Begin(db.map(str::to_owned), false, None, None, None, false, reply)
        })
    }

    fn begin_read_only(&mut self, db: Option<&str>) -> Result<(), EngineError> {
        self.deadline = None;
        self.ask(|reply| {
            Command::Begin(db.map(str::to_owned), true, None, None, None, false, reply)
        })
    }

    fn begin_delegated(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
        visibility: ReadVisibility,
    ) -> Result<(), EngineError> {
        self.deadline = None;
        self.ask(|reply| {
            Command::Begin(
                db.map(str::to_owned),
                read_only,
                request_id.map(str::to_owned),
                Some(visibility),
                None,
                false,
                reply,
            )
        })
    }

    fn begin_with_request_id(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
    ) -> Result<(), EngineError> {
        self.deadline = None;
        self.ask(|reply| {
            Command::Begin(
                db.map(str::to_owned),
                read_only,
                request_id.map(str::to_owned),
                None,
                None,
                false,
                reply,
            )
        })
    }

    fn set_snapshot(&mut self, snapshot: &PackValue) -> Result<(), EngineError> {
        self.ask(|reply| Command::At(snapshot.clone(), reply))
    }

    fn begin_with_timeout(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
        visibility: Option<ReadVisibility>,
        timeout: Option<Duration>,
    ) -> Result<(), EngineError> {
        let timeout = timeout
            .filter(|timeout| !timeout.is_zero())
            .map(|timeout| (Instant::now(), timeout));
        self.deadline = timeout.and_then(|(started, timeout)| started.checked_add(timeout));
        *self.admission.ended() = None;
        self.ask(|reply| {
            Command::Begin(
                db.map(str::to_owned),
                read_only,
                request_id.map(str::to_owned),
                visibility,
                timeout,
                false,
                reply,
            )
        })
    }

    fn begin_autocommit_with_timeout(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
        visibility: Option<ReadVisibility>,
        timeout: Option<Duration>,
    ) -> Result<(), EngineError> {
        let timeout = timeout
            .filter(|timeout| !timeout.is_zero())
            .map(|timeout| (Instant::now(), timeout));
        self.deadline = timeout.and_then(|(started, timeout)| started.checked_add(timeout));
        let (reply, begun) = mpsc::channel();
        self.started()?
            .send(Command::Begin(
                db.map(str::to_owned),
                read_only,
                request_id.map(str::to_owned),
                visibility,
                timeout,
                true,
                reply,
            ))
            .map_err(|_| worker_error())?;
        self.begun = Some(begun);
        Ok(())
    }

    fn check_transaction(&mut self) -> Result<(), EngineError> {
        // Only a deadline ends a transaction whose last RUN went well.
        if self.ran && self.sound && self.deadline.is_none() {
            return Ok(());
        }
        self.ask(Command::Check)
    }

    fn route(&mut self, db: Option<&str>) -> Result<Route, EngineError> {
        self.ask(|reply| Command::Route(db.map(str::to_owned), reply))
    }

    fn run(
        &mut self,
        db: Option<&str>,
        query: &str,
        params: &PackValue,
    ) -> Result<QueryResult, EngineError> {
        self.deferred = 0;
        self.last_pull_consumed = None;
        self.admission.lasts(Lasting::No);
        *self.admission.ended() = None;
        // The worker admits every RUN before it converts its parameters. One with much to copy
        // is asked here too, before it is copied; a later RUN of an open transaction is not,
        // for only the worker knows its place.
        if !self.ran && query.len() + pack_bytes(params) > COPIED_FREELY {
            if let Err(refusal) = self.admission.admit(self.deadline, None) {
                // Direct engine callers also must not commit writes from a failed RUN.
                self.begun = None;
                self.ask(Command::Abort)?;
                return Err(refusal);
            }
        }
        let (result, deferred) = self.ask(|reply| {
            Command::Run(
                db.map(str::to_owned),
                query.to_owned(),
                params.clone(),
                reply,
            )
        })?;
        self.ran = true;
        self.deferred = deferred;
        Ok(result)
    }

    fn all_told(&self) -> bool {
        self.deferred == 0 && self.sound && self.admission.ended().is_some()
    }

    fn describe(&self, query: &str) -> Option<(&'static str, String)> {
        brainwire_cypher::shape::shape(query)
    }

    fn client_gone(&self) -> Option<Arc<AtomicBool>> {
        Some(Arc::clone(&self.admission.gone))
    }

    fn lasting(&self) -> Lasting {
        *self
            .admission
            .lasting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn deferred_rows(&self) -> usize {
        self.deferred
    }

    // Not gated by memory pressure: PULL finishes work already admitted, one page.
    fn pull(&mut self, n: usize, discard: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
        self.last_pull_consumed = None;
        match self.ask(|reply| Command::Pull(n, discard, reply)) {
            Ok((rows, remaining, memory, consumed)) => {
                self.last_pull_consumed = Some(consumed);
                self.deferred = remaining;
                self.pull_memory = memory;
                Ok(rows)
            }
            Err(error) => {
                self.deferred = 0;
                Err(error)
            }
        }
    }

    fn hold(&mut self, rows: &[Vec<PackValue>]) -> Result<Option<OutputMemory>, EngineError> {
        let bytes = rows.iter().flatten().map(pack_bytes).sum();
        self.ask(|reply| Command::Hold(bytes, reply))
    }

    fn take_pull_memory(&mut self) -> Option<OutputMemory> {
        self.pull_memory.take()
    }

    fn last_pull_consumed(&self) -> Option<usize> {
        self.last_pull_consumed
    }

    fn commit(&mut self) -> Result<Option<String>, EngineError> {
        self.deferred = 0;
        self.ran = false;
        self.last_pull_consumed = None;
        self.sound = true;
        if let Some(bookmark) = self.admission.ended().take() {
            return Ok(bookmark);
        }
        self.ask(Command::Commit)
    }

    fn abort(&mut self) -> Result<(), EngineError> {
        self.deferred = 0;
        self.ran = false;
        self.last_pull_consumed = None;
        self.begun = None;
        self.sound = true;
        *self.admission.ended() = None;
        if self.sender.is_none() {
            return Ok(());
        }
        self.ask(Command::Abort)
    }
}

fn forbidden() -> EngineError {
    error("Neo.ClientError.Security.Forbidden", "access denied")
}

fn graph_access(access: &AccessContext, graph: &str) -> Result<QueryAccess, EngineError> {
    match access {
        AccessContext::Unrestricted => Ok(QueryAccess::UNRESTRICTED),
        AccessContext::Unauthenticated => Err(forbidden()),
        AccessContext::Authenticated(principal) => {
            let grant = principal.access(graph).ok_or_else(forbidden)?;
            Ok(QueryAccess {
                write: grant == GraphAccess::Write,
                instance_admin: principal.instance_admin,
            })
        }
    }
}

/// The visibility a transaction reads under: the principal's static policy, or,
/// for a visibility delegate that sends one, its caller's (the transaction is
/// then read-only). A delegate has no static policy, so every transaction must
/// carry caller visibility; omitting it is denied. Only a delegate (or an
/// unprotected development server) may send one.
fn transaction_visibility(
    access: &AccessContext,
    delegated: Option<ReadVisibility>,
) -> Result<Option<ReadVisibility>, EngineError> {
    match access {
        AccessContext::Authenticated(principal) if principal.visibility_delegate => {
            delegated.map(Some).ok_or_else(forbidden)
        }
        AccessContext::Authenticated(principal) => match delegated {
            Some(_) => Err(error(
                "Neo.ClientError.Security.Forbidden",
                "this principal may not delegate visibility",
            )),
            None => Ok(principal.node_visibility.clone()),
        },
        AccessContext::Unrestricted => Ok(delegated),
        AccessContext::Unauthenticated => Err(forbidden()),
    }
}

/// What a value takes in memory.
fn pack_bytes(value: &PackValue) -> usize {
    std::mem::size_of::<PackValue>()
        + match value {
            PackValue::String(text) => text.len(),
            PackValue::Bytes(bytes) => bytes.len(),
            PackValue::List(items) | PackValue::Struct { fields: items, .. } => {
                items.iter().map(pack_bytes).sum()
            }
            PackValue::Map(entries) => entries
                .iter()
                .map(|(key, value)| std::mem::size_of::<String>() + key.len() + pack_bytes(value))
                .sum(),
            _ => 0,
        }
}

/// Whether a transaction on `name` could begin here, as BEGIN itself decides it: the grant
/// first, so a name the caller may not use looks the same whether it exists or not.
fn route(
    databases: &Databases,
    access: &AccessContext,
    replica: Option<&Replica>,
    name: &str,
) -> Result<Route, EngineError> {
    graph_access(access, name)?;
    let mut route = Route::here(name);
    if let Some(replica) = replica {
        // The driver asks the next address it was given.
        route.group = replica
            .route()
            .map_err(|message| error("Neo.TransientError.General.DatabaseUnavailable", message))?;
    }
    #[cfg(feature = "virtual-duckdb-engine")]
    if databases.virtual_graph(name).is_some() || databases.credentials_required(name).is_some() {
        return Ok(route);
    }
    let found = open_database(databases, name);
    if found.is_err() && replica.is_some_and(|replica| !replica.leads()) {
        // This voter may not have the graph yet; the leader's answer is the one that counts.
        return Err(error(
            "Neo.TransientError.Database.DatabaseUnavailable",
            format!("database {name:?} is not open on this voter; ask the leader"),
        ));
    }
    found?;
    Ok(route)
}

fn open_database(
    databases: &Databases,
    name: &str,
) -> Result<Arc<brainwire_store::db::Database>, EngineError> {
    databases.lookup(name).map_err(|publishing| {
        if publishing {
            error(
                "Neo.TransientError.Database.DatabaseUnavailable",
                format!("bulk publish in progress on database {name:?}; retry"),
            )
        } else if databases.is_damaged(name) {
            // Never "not found": a client could answer that by creating and loading it again.
            error(
                "Neo.DatabaseError.Database.UnableToStartDatabase",
                format!("database {name:?} is damaged and is not served; see the server log"),
            )
        } else {
            error(
                "Neo.ClientError.Database.DatabaseNotFound",
                format!("database {name:?} not found"),
            )
        }
    })
}

fn already_active() -> EngineError {
    error(
        "Neo.ClientError.Transaction.TransactionStartFailed",
        "transaction already active",
    )
}

fn worker_error() -> EngineError {
    error(
        "Neo.DatabaseError.General.UnknownError",
        "query worker stopped",
    )
}

fn worker(
    mut receiver: mpsc::Receiver<Command>,
    databases: Arc<Databases>,
    default_database: String,
    mut access: AccessContext,
    replica: Option<Arc<Replica>>,
    admission: RunAdmission,
) {
    // A `db.bulk.publish` ended the transaction; the client's PULL (which checks it first) and its
    // COMMIT or ABORT still succeed. Only the next BEGIN or the COMMIT / ABORT closes it.
    let mut bulk_ended = false;
    let mut at = None;
    while let Ok(command) = receiver.recv() {
        match command {
            Command::SetAccess(next, reply) => {
                access = next;
                let _ = reply.send(Ok(()));
            }
            Command::At(snapshot, reply) => {
                at = Some(snapshot);
                let _ = reply.send(Ok(()));
            }
            Command::Begin(name, read_only, request_id, delegated, timeout, autocommit, reply) => {
                bulk_ended = false;
                let at = at.take();
                let name = name.as_deref().unwrap_or(&default_database);
                let visibility = match transaction_visibility(&access, delegated) {
                    Ok(visibility) => visibility,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                        continue;
                    }
                };
                let mut query_access = match graph_access(&access, name) {
                    Ok(access) => access,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                        continue;
                    }
                };
                if read_only {
                    query_access.write = false;
                }
                // Visibility implies a read-only, non-administrative transaction: no dispatcher
                // (executor, online admin, housekeeping) may act for the caller as an admin.
                if visibility.is_some() {
                    query_access.write = false;
                    query_access.instance_admin = false;
                }
                #[cfg(feature = "virtual-duckdb-engine")]
                if let Some(graph) = databases.virtual_graph(name) {
                    let deadline = match transaction_deadline(&databases, timeout) {
                        Ok(deadline) => deadline,
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            continue;
                        }
                    };
                    // A visibility that sees everything needs no row filter.
                    let visibility = visibility.filter(|visibility| !visibility.sees_everything());
                    let at = match at.map(virtual_engine::snapshot).transpose() {
                        Ok(at) => at.unwrap_or(brainwire_virtual::mapping::SnapshotSpec::Latest),
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            continue;
                        }
                    };
                    virtual_engine::serve(
                        &receiver,
                        &databases,
                        &graph,
                        query_access,
                        (visibility, at),
                        deadline,
                        name,
                        &mut access,
                        &admission,
                        reply,
                    );
                    continue;
                }
                // A virtual graph waiting for its credentials (they are never stored).
                #[cfg(feature = "virtual-duckdb-engine")]
                if let Some(why) = databases.credentials_required(name) {
                    let _ =
                        reply.send(Err(error(brainwire_virtual::credentials::UNAVAILABLE, why)));
                    continue;
                }
                if at.is_some() {
                    let _ = reply.send(Err(error(
                        "Neo.ClientError.Statement.NotSupported",
                        "brainwire_snapshot reads a virtual graph over a ducklake source; a \
                         stored graph keeps no snapshots",
                    )));
                    continue;
                }
                let standalone_request = if let (Some(seed), None) = (&request_id, &replica) {
                    match standalone_requests::identified_scope(
                        &access,
                        databases.request_ledger_enabled(),
                        query_access.write,
                        read_only,
                        visibility.is_some(),
                        autocommit,
                    ) {
                        Ok(scope) => Some((scope.to_owned(), seed.clone())),
                        Err(error) => {
                            let _ = reply.send(Err(error));
                            continue;
                        }
                    }
                } else {
                    None
                };
                let seed = request_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                let caller = match &access {
                    AccessContext::Authenticated(principal) => principal.id.as_str(),
                    _ => "standalone",
                };
                let request_id = replica
                    .as_ref()
                    .map(|replica| replica.request_key(name, caller, &seed));
                let restricted = visibility.is_some();
                let _writer_permit = if let Some(replica) = &replica {
                    match replica.begin(
                        query_access.write && !restricted,
                        request_id.as_deref().expect("replicated request"),
                    ) {
                        Ok(permit) => permit,
                        Err(message) => {
                            let code = if message.contains("already committed") {
                                "Neo.ClientError.Transaction.RequestAlreadyCommitted"
                            } else if message.contains("previously rejected") {
                                "Neo.ClientError.Transaction.RequestPreviouslyRejected"
                            } else {
                                "Neo.TransientError.General.DatabaseUnavailable"
                            };
                            let _ = reply.send(Err(error(code, message)));
                            continue;
                        }
                    }
                } else {
                    None
                };
                let database = match open_database(&databases, name) {
                    Ok(database) => database,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                        continue;
                    }
                };
                if let Some((scope, seed)) = &standalone_request {
                    match database.request_receipt(scope, seed) {
                        Ok(None) => {}
                        Ok(Some(_)) => {
                            let _ = reply.send(Err(standalone_requests::already_committed()));
                            continue;
                        }
                        Err(error) => {
                            let _ = reply.send(Err(standalone_requests::ledger_error(error)));
                            continue;
                        }
                    }
                }
                let deadline = match transaction_deadline(&databases, timeout) {
                    Ok(deadline) => deadline,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                        continue;
                    }
                };
                let mut transaction = match QueryTransaction::begin_with_pool(
                    &database,
                    databases.query_limits(),
                    databases.query_pool(),
                ) {
                    Ok(transaction) => transaction,
                    Err(err) => {
                        let _ = reply.send(Err(execution_error(err)));
                        continue;
                    }
                };
                transaction.watch_client(Arc::clone(&admission.gone));
                if read_only {
                    transaction = transaction.read_only();
                }
                if autocommit {
                    transaction = transaction.autocommit();
                }
                if let Some(deadline) = deadline {
                    transaction = transaction.with_deadline(deadline);
                    if let Err(err) = transaction.check_transaction_deadline() {
                        let _ = reply.send(Err(execution_error(err)));
                        continue;
                    }
                }
                if let Some(root) = databases.checkpoint_dir() {
                    transaction = transaction.with_checkpoint_dir(root.to_path_buf());
                }
                transaction = if replica.is_some() {
                    transaction.with_replicated_ids()
                } else {
                    transaction.taking_turns()
                };
                #[cfg(feature = "virtual-duckdb-engine")]
                if let Some(attached) = databases.hybrid(name) {
                    // Each attached graph needs its own read grant; without it, queries reading
                    // it are refused and stored-only queries run.
                    let allowed = |graph: &str| graph_access(&access, graph).is_ok();
                    let filtered = visibility
                        .clone()
                        .filter(|visibility| !visibility.sees_everything());
                    transaction = transaction
                        .with_attachments(Box::new(attached.begin_with(filtered, &allowed)));
                }
                if let Some(visibility) = visibility {
                    transaction = match transaction.with_read_visibility(visibility) {
                        Ok(transaction) => transaction,
                        Err(err) => {
                            let _ = reply.send(Err(execution_error(err)));
                            continue;
                        }
                    };
                }
                if standalone_request.is_some() {
                    transaction = match transaction.with_identified_write() {
                        Ok(transaction) => transaction,
                        Err(error) => {
                            let _ = reply.send(Err(execution_error(error)));
                            continue;
                        }
                    };
                }
                let mut ran_query = false;
                let _ = reply.send(Ok(()));
                // The current result's row handles, materialized by PULL pages.
                let mut stream: Option<QueryStream> = None;
                // A command that arrived while a lazy result was streaming and ended it.
                let mut pending: Option<Command> = None;
                loop {
                    let command = if let Some(command) = pending.take() {
                        Some(command)
                    } else {
                        match deadline {
                            Some(deadline) => match receiver
                                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                            {
                                Ok(command) => Some(command),
                                Err(mpsc::RecvTimeoutError::Timeout) => {
                                    let retained_memory = transaction.rollback_retaining_memory();
                                    drop(transaction);
                                    drop(_writer_permit);
                                    expired_transaction(
                                        &receiver,
                                        &mut access,
                                        None,
                                        retained_memory,
                                    );
                                    break;
                                }
                                Err(mpsc::RecvTimeoutError::Disconnected) => None,
                            },
                            None => receiver.recv().ok(),
                        }
                    };
                    let Some(command) = command else { break };
                    // A command queued before recv_timeout returned may already be late.
                    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                        let retained_memory = transaction.rollback_retaining_memory();
                        drop(transaction);
                        drop(_writer_permit);
                        expired_transaction(&receiver, &mut access, Some(command), retained_memory);
                        break;
                    }
                    match command {
                        Command::SetAccess(next, reply) => {
                            transaction.rollback();
                            access = next;
                            let _ = reply.send(Ok(()));
                            break;
                        }
                        Command::Run(requested, query, params, reply) => {
                            if requested
                                .as_deref()
                                .is_some_and(|requested| requested != name)
                            {
                                transaction.rollback();
                                let _ = reply.send(Err(forbidden()));
                                continue;
                            }
                            stream = None;
                            // What earlier results still hold was accounted for on its own
                            // (`Command::Hold`), or their rows came with leases.
                            if ran_query {
                                transaction.results_released();
                            }
                            let params = admission
                                .admit(deadline, ran_query.then_some(&transaction))
                                .and_then(|()| params_from_pack(params));
                            let mut alone = false;
                            let output = match params {
                                Err(error) => Err(error),
                                Ok(params) => {
                                    // What the server runs itself. A syntax error is reported by
                                    // the RUN below.
                                    let own = if databases.request_ledger_enabled()
                                        || online_admin::may_call(&query)
                                    {
                                        match transaction.parse(&query) {
                                            Ok(parsed) => Some(parsed),
                                            Err(brainwire_cypher::ExecError::Syntax(_)) => None,
                                            Err(error) => {
                                                transaction.rollback();
                                                let _ = reply.send(Err(execution_error(error)));
                                                continue;
                                            }
                                        }
                                    } else {
                                        None
                                    };
                                    if let Some(own) =
                                        own.as_ref().filter(|_| databases.request_ledger_enabled())
                                    {
                                        match standalone_requests::status_query(&own.query, &params)
                                        {
                                            Ok(Some(seed)) => {
                                                let result = transaction
                                                    .admit_control_request(query.len(), &params)
                                                    .map_err(execution_error)
                                                    .and_then(|()| {
                                                        let lease =
                                                            transaction.output_memory_lease();
                                                        // One fixed four-column row: seed <=128 bytes,
                                                        // UUID, sequence and status, plus transport copies.
                                                        let output = lease
                                                            .reserve_output(4096)
                                                            .map_err(execution_error)?;
                                                        standalone_requests::status(
                                                            &access,
                                                            &database,
                                                            &seed,
                                                            autocommit
                                                                && !ran_query
                                                                && standalone_request.is_none(),
                                                        )
                                                        .map(|mut result| {
                                                            result.memory = Some(
                                                                OutputMemory::new((lease, output)),
                                                            );
                                                            result
                                                        })
                                                    });
                                                ran_query = true;
                                                if result.is_err() {
                                                    transaction.rollback();
                                                }
                                                let _ = reply.send(result.map(|result| {
                                                    (described(result, name, "r", NONE), 0)
                                                }));
                                                continue;
                                            }
                                            Err(error) => {
                                                transaction.rollback();
                                                let _ = reply.send(Err(error));
                                                continue;
                                            }
                                            Ok(None) => {}
                                        }
                                    }
                                    let publishes = own
                                        .as_ref()
                                        .filter(|own| online_admin::ends_transaction(&own.query));
                                    if publishes.is_some()
                                        && online_admin::is_admin(&access)
                                        && !restricted
                                        && query_access.write
                                        && ran_query
                                    {
                                        // Ending a transaction that already ran statements would
                                        // discard them while the client's COMMIT succeeds.
                                        let _ = reply.send(Err(error(
                                            "Neo.ClientError.Statement.NotSupported",
                                            "db.bulk.publish must be the first statement of its \
                                             transaction (or run on its own)",
                                        )));
                                        continue;
                                    }
                                    if let Some(own) = publishes.filter(|_| {
                                        online_admin::is_admin(&access)
                                            && !restricted
                                            && query_access.write
                                    }) {
                                        // The publish needs this database to have one owner: end
                                        // this transaction and let go of the handle first. The
                                        // statement is the transaction's last; a COMMIT after it
                                        // is accepted (`bulk_ended`).
                                        transaction.rollback();
                                        drop(stream);
                                        drop(transaction);
                                        drop(_writer_permit);
                                        drop(database);
                                        let result = online_admin::call(
                                            &own.query,
                                            &params,
                                            &access,
                                            restricted,
                                            query_access.write,
                                            &databases,
                                            name,
                                        )
                                        .expect("a bulk publish call");
                                        admission.lasts(Lasting::Answered);
                                        let _ =
                                            reply.send(result.map(|result| {
                                                (described(result, name, "s", NONE), 0)
                                            }));
                                        bulk_ended = true;
                                        break;
                                    }
                                    if let Some(result) = graph_ddl::call(
                                        &query, &access, restricted, !read_only, &databases, name,
                                    )
                                    .or_else(|| {
                                        online_admin::call(
                                            &own.as_ref()?.query,
                                            &params,
                                            &access,
                                            restricted,
                                            query_access.write,
                                            &databases,
                                            name,
                                        )
                                    }) {
                                        ran_query = true;
                                        if graph_ddl::changes(&query)
                                            || own.as_ref().is_some_and(|own| {
                                                online_admin::changes(&own.query)
                                            })
                                        {
                                            admission.lasts(Lasting::Answered);
                                        }
                                        if result.is_err() {
                                            transaction.rollback();
                                        }
                                        let _ =
                                            reply.send(result.map(|result| {
                                                (described(result, name, "s", NONE), 0)
                                            }));
                                        continue;
                                    }
                                    drop(own);
                                    ran_query = true;
                                    let lazy = lazy_run(
                                        &mut transaction,
                                        &mut receiver,
                                        deadline,
                                        &admission.gone,
                                        (&query, &params, query_access),
                                        name,
                                        &reply,
                                    );
                                    if transaction.outlasts_rollback() {
                                        admission.lasts(Lasting::Partly);
                                    }
                                    // A read on its own is over once its rows are found: nobody
                                    // has to ask for its COMMIT.
                                    alone = autocommit
                                        && deadline.is_none()
                                        && replica.is_none()
                                        && standalone_request.is_none();
                                    match lazy {
                                        Lazy::Finished(next) => {
                                            pending = next;
                                            continue;
                                        }
                                        Lazy::Answered(output) => {
                                            let answer = (described(output, name, "r", NONE), 0);
                                            if alone && transaction.only_reads() {
                                                let read = end_read(transaction, name, restricted);
                                                let _ = reply.send(read.map(|bookmark| {
                                                    *admission.ended() = Some(bookmark);
                                                    answer
                                                }));
                                                break;
                                            }
                                            let result = transaction.check_transaction_deadline();
                                            if result.is_err() {
                                                transaction.rollback();
                                            }
                                            let _ = reply.send(
                                                result.map(|()| answer).map_err(execution_error),
                                            );
                                            continue;
                                        }
                                        Lazy::Output(output) => output.map_err(execution_error),
                                    }
                                }
                            };
                            let result = output
                                .and_then(|output| match output {
                                    RunOutput::Ready(output) => {
                                        output_to_bolt(output).map(|output| (output, None))
                                    }
                                    RunOutput::Stream(rows) => Ok((
                                        QueryResult {
                                            memory: None,
                                            fields: rows.fields().to_vec(),
                                            rows: vec![],
                                            summary: vec![],
                                        },
                                        Some(rows),
                                    )),
                                })
                                .and_then(|(output, rows)| {
                                    transaction
                                        .check_transaction_deadline()
                                        .map(|()| {
                                            let (kind, changes) = transaction.take_summary();
                                            let mut output = described(output, name, kind, changes);
                                            if explain_prefix(&query).is_some() {
                                                let plan = plan(&output.fields, &output.rows);
                                                output.summary.extend(plan);
                                            }
                                            output.memory = Some(OutputMemory::new(
                                                transaction.output_memory_lease(),
                                            ));
                                            let deferred =
                                                rows.as_ref().map_or(0, |r| r.remaining());
                                            stream = rows;
                                            (output, deferred)
                                        })
                                        .map_err(execution_error)
                                });
                            // Conversion errors happen outside QueryTransaction::run;
                            // they must also discard earlier writes and pool reservations.
                            if result.is_err() {
                                stream = None;
                                transaction.rollback();
                            }
                            if alone
                                && result.is_ok()
                                && stream.is_none()
                                && transaction.only_reads()
                            {
                                let read = end_read(transaction, name, restricted);
                                let _ = reply.send(read.and_then(|bookmark| {
                                    *admission.ended() = Some(bookmark);
                                    result
                                }));
                                break;
                            }
                            let _ = reply.send(result);
                        }
                        Command::Pull(n, discard, reply) => {
                            let result = match stream.as_mut() {
                                None => Err(error(
                                    "Neo.ClientError.Request.Invalid",
                                    "no deferred rows to pull",
                                )),
                                Some(rows) if discard => {
                                    let before = rows.remaining();
                                    rows.discard(n);
                                    Ok((vec![], rows.remaining(), None, before - rows.remaining()))
                                }
                                Some(rows) => transaction
                                    .fetch(rows, n)
                                    .map_err(execution_error)
                                    .and_then(|rows| {
                                        output_to_bolt(QueryOutput {
                                            fields: vec![],
                                            rows,
                                        })
                                    })
                                    .map(|output| {
                                        let consumed = output.rows.len();
                                        (output.rows, rows.remaining(), None, consumed)
                                    }),
                            };
                            if result.is_err() {
                                stream = None;
                                transaction.rollback();
                            } else if stream.as_ref().is_some_and(|rows| rows.remaining() == 0) {
                                stream = None;
                            }
                            let _ = reply.send(result);
                        }
                        Command::Hold(bytes, reply) => {
                            // The RUN's own account is given back first, so its rows do not
                            // count twice. Rows still in `stream` count again when fetched.
                            transaction.results_released();
                            let held = transaction.output_memory_lease().reserve_output(bytes);
                            if held.is_err() {
                                stream = None;
                                transaction.rollback();
                            }
                            let _ = reply.send(
                                held.map(|lease| Some(OutputMemory::new(lease)))
                                    .map_err(execution_error),
                            );
                        }
                        Command::Check(reply) => {
                            // The pre-dispatch check is this operation's deadline
                            // linearization point. A second mutating check here
                            // could release accounting while Session owns rows.
                            let result = if transaction.state()
                                == brainwire_cypher::QueryTransactionState::Active
                            {
                                Ok(())
                            } else {
                                Err(error(
                                    "Neo.ClientError.Transaction.TransactionNotFound",
                                    "no active transaction",
                                ))
                            };
                            let _ = reply.send(result);
                        }
                        Command::Commit(reply) => {
                            let result = if let Some(replica) = &replica {
                                match transaction.prepare_replication() {
                                    Ok(Some(_))
                                        if deadline
                                            .is_some_and(|deadline| Instant::now() >= deadline) =>
                                    {
                                        Err(timeout_error())
                                    }
                                    Ok(Some(prepared)) => replica
                                        .commit(
                                            request_id.clone().expect("replicated request"),
                                            name.to_owned(),
                                            prepared.expected_revision,
                                            prepared.batch,
                                        )
                                        .map(Some)
                                        .map_err(|message| {
                                            let code = if message
                                                == "replicated transaction revision conflict"
                                            {
                                                "Neo.TransientError.Transaction.Conflict"
                                            } else if message.starts_with(NOT_APPLIED) {
                                                "Neo.TransientError.General.DatabaseUnavailable"
                                            } else if message.contains("exceeds")
                                                || message.contains("validation limits")
                                            {
                                                "Neo.ClientError.Statement.ArgumentError"
                                            } else {
                                                "Neo.ClientError.Transaction.CommitOutcomeUnknown"
                                            };
                                            error(code, message)
                                        }),
                                    Ok(None) => Ok(None),
                                    Err(err) => Err(execution_error(err)),
                                }
                            } else if let Some((scope, seed)) = &standalone_request {
                                transaction.commit_identified(scope, seed).map(|receipt| Some(bookmark(name, receipt.sequence))).map_err(|error| match error {
                                    brainwire_cypher::exec::IdentifiedCommitError::Execution(error) => commit_error(error),
                                    brainwire_cypher::exec::IdentifiedCommitError::Ledger(error) => standalone_requests::ledger_error(error),
                                })
                            } else {
                                // A write names its commit, a read the last commit it saw.
                                let read = transaction.snapshot_sequence().filter(|_| !restricted);
                                transaction
                                    .commit()
                                    .map(|wrote| wrote.or(read))
                                    .map(|sequence| sequence.map(|n| bookmark(name, n)))
                                    .map_err(commit_error)
                            };
                            let _ = reply.send(result);
                            break;
                        }
                        Command::Abort(reply) => {
                            transaction.rollback();
                            let _ = reply.send(Ok(()));
                            break;
                        }
                        Command::Begin(_, _, _, _, _, _, reply) | Command::At(_, reply) => {
                            let _ = reply.send(Err(already_active()));
                        }
                        Command::Route(_, reply) => {
                            let _ = reply.send(Err(already_active()));
                        }
                    }
                }
            }
            Command::Abort(reply) => {
                bulk_ended = false;
                let _ = reply.send(Ok(()));
            }
            Command::Route(name, reply) => {
                let name = name.as_deref().unwrap_or(&default_database);
                let _ = reply.send(route(&databases, &access, replica.as_deref(), name));
            }
            Command::Check(reply) => {
                let _ = reply.send(if bulk_ended {
                    Ok(())
                } else {
                    Err(error(
                        "Neo.ClientError.Transaction.TransactionNotFound",
                        "no active transaction",
                    ))
                });
            }
            Command::Run(_, _, _, reply) => {
                let _ = reply.send(Err(error(
                    "Neo.ClientError.Transaction.TransactionNotFound",
                    "no active transaction",
                )));
            }
            Command::Pull(_, _, reply) => {
                let _ = reply.send(Err(error(
                    "Neo.ClientError.Transaction.TransactionNotFound",
                    "no active transaction",
                )));
            }
            Command::Hold(_, reply) => {
                let _ = reply.send(Err(error(
                    "Neo.ClientError.Transaction.TransactionNotFound",
                    "no active transaction",
                )));
            }
            Command::Commit(reply) => {
                let ended = std::mem::take(&mut bulk_ended);
                let _ = reply.send(if ended {
                    Ok(None)
                } else {
                    Err(error(
                        "Neo.ClientError.Transaction.TransactionNotFound",
                        "no active transaction",
                    ))
                });
            }
        }
    }
}

/// Ends a transaction that only read. Returns its bookmark: the last commit it saw.
fn end_read(
    mut transaction: QueryTransaction<'_>,
    name: &str,
    restricted: bool,
) -> Result<Option<String>, EngineError> {
    let read = transaction.snapshot_sequence().filter(|_| !restricted);
    transaction.commit().map_err(commit_error)?;
    Ok(read.map(|n| bookmark(name, n)))
}

/// A RUN whose text and parameters are no longer than this is copied for the worker unasked.
const COPIED_FREELY: usize = 64 << 10;

/// Output pages are bounded and own their accounting until transport delivery.
const LAZY_PAGE: usize = 1000;
const LAZY_OPEN: usize = usize::MAX;
type LeasedRow = (
    Vec<PackValue>,
    brainwire_cypher::exec::QueryOutputLease,
    usize,
);

enum Produced {
    Fields(Vec<String>),
    Page(Vec<LeasedRow>),
    Failed(EngineError),
    Done,
}

enum Lazy {
    /// The RUN was answered lazily and its result has ended (consumed, discarded or
    /// interrupted). Carries the command that interrupted it, if any.
    Finished(Option<Command>),
    /// It was over before a helper took it: all its rows, for the RUN to answer with.
    Answered(QueryResult),
    /// Not a lazy plan (or refused before its fields): the ordinary path's output.
    Output(Result<RunOutput, ExecError>),
}

/// What the worker holds of a lazy result between PULLs.
struct LazyRows {
    produced: mpsc::Receiver<Produced>,
    stop: StopRun,
    buffer: std::collections::VecDeque<LeasedRow>,
    bytes: usize,
    page_limit: usize,
    open: bool,
    failure: Option<EngineError>,
}

/// Stops a RUN whose client left or sent RESET.
#[derive(Default)]
struct StopRun {
    gone: Arc<AtomicBool>,
    cancellation: Arc<AtomicBool>,
}

impl StopRun {
    /// The producer's next message, or `None` once it ended or was told to stop.
    fn next(&self, produced: &mpsc::Receiver<Produced>) -> Option<Produced> {
        loop {
            if self.gone.load(Ordering::Acquire) {
                self.cancellation.store(true, Ordering::Release);
                return None;
            }
            // ponytail: polls; the flag has no waker, and only an open RUN looks at it.
            match produced.recv_timeout(Duration::from_millis(10)) {
                Ok(message) => return Some(message),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => return None,
            }
        }
    }
    fn stopped(&self) -> bool {
        self.cancellation.load(Ordering::Acquire)
    }
}

impl LazyRows {
    fn absorb(&mut self, message: Produced) {
        match message {
            Produced::Page(rows) => {
                if let Some((_, lease, _)) = rows.first() {
                    self.page_limit = self.page_limit.min(lease.output_page_bytes());
                }
                self.bytes += rows.iter().map(|(_, _, bytes)| bytes).sum::<usize>();
                self.buffer.extend(rows);
            }
            Produced::Failed(error) => self.failure = Some(error),
            Produced::Done => self.open = false,
            Produced::Fields(_) => {}
        }
    }

    /// Receives until *n* rows (or a page of bytes) are buffered, the producer ended or
    /// failed; then looks one message ahead so the last page can say there is no more.
    fn fill(&mut self, n: usize) {
        while self.buffer.len() < n
            && self.bytes < self.page_limit
            && self.open
            && self.failure.is_none()
        {
            match self.stop.next(&self.produced) {
                Some(message) => self.absorb(message),
                None if self.stop.stopped() => {
                    self.failure = Some(execution_error(ExecError::TimedOut));
                }
                // It says `Done` or why not: without either it died, and the rows are not all.
                None => self.failure = Some(worker_error()),
            }
        }
        // Lookahead may add a page, so do not repeat it while an earlier page
        // is still full. Tiny PULLs must not grow this queue on every request.
        if self.open
            && self.failure.is_none()
            && self.bytes < self.page_limit
            && self.buffer.len() < LAZY_PAGE
        {
            if let Ok(message) = self.produced.try_recv() {
                self.absorb(message);
            }
        }
    }

    /// Up to *n* buffered rows and the remaining count to report.
    fn take(&mut self, n: usize) -> PulledRows {
        let mut rows = Vec::new();
        let mut leases = Vec::new();
        for (row, lease, bytes) in self.buffer.drain(..n.min(self.buffer.len())) {
            self.bytes = self.bytes.saturating_sub(bytes);
            rows.push(row);
            leases.push(lease);
        }
        let finished = self.buffer.is_empty() && !self.open;
        let memory = (!leases.is_empty()).then(|| OutputMemory::new(leases));
        let consumed = rows.len();
        (rows, if finished { 0 } else { LAZY_OPEN }, memory, consumed)
    }
}

/// What a helper hands back once a lazy result ended.
struct Served {
    receiver: mpsc::Receiver<Command>,
    /// The fields were sent: RUN is answered.
    started: bool,
    interrupted: Option<Command>,
}

/// How long a RUN may work before a helper answers for it. Most reads by key are over by then,
/// and each time a thread waits for another costs them more than their own work.
const HEAD_START: Duration = Duration::from_millis(1);

/// What a helper needs to answer the client while the RUN goes on.
struct Serving {
    lazy: LazyRows,
    commands: mpsc::Receiver<Command>,
    lease: brainwire_cypher::exec::QueryMemoryLease,
    hand_back: mpsc::Sender<Served>,
}

/// Runs a RUN here while a helper thread answers the client (docs/design/lazy-executor.md). A
/// plan that streams answers RUN with its fields and no records; PULL drains the bounded queue
/// of the rows found (at most two pages). Any other command stops the RUN and is handed back.
/// A RUN that ends within [`HEAD_START`] and one page has no use for the helper.
fn lazy_run(
    transaction: &mut QueryTransaction<'_>,
    receiver: &mut mpsc::Receiver<Command>,
    deadline: Option<Instant>,
    gone: &Arc<AtomicBool>,
    (query, params, access): (&str, &BTreeMap<String, Value>, QueryAccess),
    name: &str,
    reply: &mpsc::Sender<Result<(QueryResult, usize), EngineError>>,
) -> Lazy {
    let helper = match brainwire_core::threads::helper() {
        Ok(helper) => helper,
        Err(refused) => return Lazy::Output(Err(refused.into())),
    };
    let lease = transaction.output_memory_lease();
    let page_limit = lease.output_page_bytes();
    let cancellation = Arc::new(AtomicBool::new(false));
    let stop = StopRun {
        gone: Arc::clone(gone),
        cancellation: Arc::clone(&cancellation),
    };
    let (pages, produced) = mpsc::sync_channel::<Produced>(2);
    let (hand_back, served) = mpsc::channel();
    let lazy = LazyRows {
        produced,
        stop,
        buffer: Default::default(),
        bytes: 0,
        page_limit,
        open: true,
        failure: None,
    };
    // Until it is handed back: if the helper dies the commands are gone, which ends the worker.
    let serving = Arc::new(std::sync::Mutex::new(Some(Serving {
        lazy,
        commands: std::mem::replace(receiver, mpsc::channel().1),
        lease,
        hand_back,
    })));
    // Whoever takes it answers the client.
    let take = |serving: &std::sync::Mutex<Option<Serving>>| {
        serving.lock().unwrap_or_else(|e| e.into_inner()).take()
    };
    let (go, told) = mpsc::channel::<()>();
    let (name, answer, theirs) = (name.to_string(), reply.clone(), Arc::clone(&serving));
    helper.run(move || {
        let _ = told.recv_timeout(HEAD_START);
        let Some(Serving {
            lazy,
            commands,
            lease,
            hand_back,
        }) = take(&theirs)
        else {
            return;
        };
        let (started, interrupted) = serve_lazy(lazy, &commands, deadline, lease, &name, &answer);
        let _ = hand_back.send(Served {
            receiver: commands,
            started,
            interrupted,
        });
    });
    let mut page = Vec::new();
    let mut page_bytes = 0;
    let mut producer_page_limit = page_limit;
    let mut failed = None;
    let mut started = None;
    let mut paged = false;
    let result = transaction.run_lazy_leased_with_access(
        query,
        params,
        access,
        &mut |fields| {
            started = Some(fields.to_vec());
            pages.send(Produced::Fields(fields.to_vec())).is_ok()
        },
        Arc::clone(&cancellation),
        &mut |row, bytes, reservation| {
            producer_page_limit = producer_page_limit.min(reservation.output_page_bytes());
            match row.into_iter().map(out_to_pack).collect::<Result<_, _>>() {
                Ok(row) => page.push((row, reservation, bytes)),
                Err(error) => {
                    failed = Some(error);
                    return false;
                }
            }
            page_bytes += bytes;
            if page.len() < LAZY_PAGE && page_bytes < producer_page_limit {
                return true;
            }
            let full = Produced::Page(std::mem::take(&mut page));
            page_bytes = 0;
            if !std::mem::replace(&mut paged, true) {
                let _ = go.send(());
            }
            pages.send(full).is_ok()
        },
    );
    // An error behind the columns belongs to the PULL, as it does when it comes later.
    let whole = !paged && failed.is_none() && (started.is_none() || result.is_ok());
    if let Some(serving) = whole.then(|| take(&serving)).flatten() {
        *receiver = serving.commands;
        return match result {
            Ok(LazyRun::Streamed) => {
                let mut leases = Vec::with_capacity(page.len());
                let rows = (page.into_iter())
                    .map(|(row, lease, _)| {
                        leases.push(lease);
                        row
                    })
                    .collect();
                Lazy::Answered(QueryResult {
                    memory: Some(OutputMemory::new((serving.lease, leases))),
                    fields: started.unwrap_or_default(),
                    rows,
                    summary: vec![],
                })
            }
            Ok(LazyRun::Output(output)) => Lazy::Output(Ok(output)),
            Err(error) => Lazy::Output(Err(error)),
        };
    }
    drop(go);
    let outcome = match result {
        Ok(LazyRun::Streamed) => {
            if let Some(error) = failed {
                transaction.rollback();
                let _ = pages.send(Produced::Failed(error));
            } else {
                if !page.is_empty() {
                    let _ = pages.send(Produced::Page(page));
                }
                let _ = pages.send(Produced::Done);
            }
            None
        }
        Ok(LazyRun::Output(output)) => Some(Ok(output)),
        Err(error) if started.is_some() => {
            let _ = pages.send(Produced::Failed(execution_error(error)));
            None
        }
        Err(error) => Some(Err(error)),
    };
    drop(pages);
    let Ok(served) = served.recv() else {
        return Lazy::Output(Err(ExecError::TimedOut));
    };
    *receiver = served.receiver;
    if served.started {
        return Lazy::Finished(served.interrupted);
    }
    if cancellation.load(Ordering::Acquire) {
        return Lazy::Output(Err(ExecError::TimedOut));
    }
    Lazy::Output(outcome.unwrap_or_else(|| {
        Ok(RunOutput::Ready(QueryOutput {
            fields: vec![],
            rows: vec![],
        }))
    }))
}

/// Answers the client from what a lazy RUN finds, until the result ends or a command interrupts
/// it. Whether the RUN was answered, and that command.
fn serve_lazy(
    mut lazy: LazyRows,
    receiver: &mpsc::Receiver<Command>,
    deadline: Option<Instant>,
    lease: impl Send + Sync + 'static,
    name: &str,
    reply: &mpsc::Sender<Result<(QueryResult, usize), EngineError>>,
) -> (bool, Option<Command>) {
    let Some(Produced::Fields(fields)) = lazy.stop.next(&lazy.produced) else {
        return (false, None);
    };
    // Fields are enough to answer RUN; scanning belongs to PULL. In particular,
    // a parallel scan with no matches must remain cancellable before its first page.
    let _ = reply.send(Ok((
        // Only a read answers before it is done.
        described(
            QueryResult {
                memory: Some(OutputMemory::new(lease)),
                fields,
                rows: vec![],
                summary: vec![],
            },
            name,
            "r",
            NONE,
        ),
        LAZY_OPEN,
    )));
    let interrupted = loop {
        let command = match deadline {
            Some(deadline) => receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .ok(),
            None => receiver.recv().ok(),
        };
        let late = deadline.is_some_and(|deadline| Instant::now() >= deadline);
        match command {
            Some(Command::Check(check)) if !late => {
                let _ = check.send(Ok(()));
            }
            Some(Command::Pull(n, discard, pull)) if !late => {
                if discard && n == LAZY_OPEN {
                    let _ = pull.send(Ok((vec![], 0, None, 0)));
                    break None;
                }
                lazy.fill(n);
                if let Some(error) = lazy.failure.take() {
                    let _ = pull.send(Err(error));
                    break None;
                }
                let (rows, remaining, memory, consumed) = lazy.take(n);
                let (rows, memory) = if discard {
                    (vec![], None)
                } else {
                    (rows, memory)
                };
                let _ = pull.send(Ok((rows, remaining, memory, consumed)));
                if remaining == 0 {
                    break None;
                }
            }
            // Cancellation is observed inside scans, even without output.
            other => break other,
        }
    };
    // The RUN sees it inside scans, even without output.
    lazy.stop.cancellation.store(true, Ordering::Release);
    (true, interrupted)
}

/// The instant a transaction must end by: the earlier of the client's and the server's timeout.
fn transaction_deadline(
    databases: &Databases,
    timeout: Option<(Instant, Duration)>,
) -> Result<Option<Instant>, EngineError> {
    let Some((started, client_timeout)) = timeout else {
        return Ok(None);
    };
    let timeout = databases
        .query_limits()
        .timeout
        .map_or(client_timeout, |server| server.min(client_timeout));
    started.checked_add(timeout).map(Some).ok_or_else(|| {
        error(
            "Neo.ClientError.Request.Invalid",
            "transaction timeout exceeds supported duration",
        )
    })
}

fn timeout_error() -> EngineError {
    error(
        "Neo.ClientError.Statement.ExecutionTimedOut",
        "transaction deadline exceeded",
    )
}

/// Wait for session cleanup after storage resources and the replicated writer
/// permit have been dropped. Retain result accounting until buffered rows clear.
fn expired_transaction<T>(
    receiver: &mpsc::Receiver<Command>,
    access: &mut AccessContext,
    mut first: Option<Command>,
    retained_memory: T,
) {
    loop {
        let command = match first.take().or_else(|| receiver.recv().ok()) {
            Some(command) => command,
            None => return,
        };
        match command {
            Command::Abort(reply) => {
                drop(retained_memory);
                let _ = reply.send(Ok(()));
                return;
            }
            Command::SetAccess(next, reply) => {
                drop(retained_memory);
                *access = next;
                let _ = reply.send(Ok(()));
                return;
            }
            Command::Begin(_, _, _, _, _, _, reply)
            | Command::At(_, reply)
            | Command::Check(reply) => {
                let _ = reply.send(Err(timeout_error()));
            }
            Command::Run(_, _, _, reply) => {
                let _ = reply.send(Err(timeout_error()));
            }
            Command::Hold(_, reply) => {
                let _ = reply.send(Err(timeout_error()));
            }
            Command::Route(_, reply) => {
                let _ = reply.send(Err(timeout_error()));
            }
            Command::Pull(_, _, reply) => {
                let _ = reply.send(Err(timeout_error()));
            }
            Command::Commit(reply) => {
                drop(retained_memory);
                let _ = reply.send(Err(timeout_error()));
                return;
            }
        }
    }
}

fn error(code: &str, message: impl Into<String>) -> EngineError {
    EngineError {
        code: code.into(),
        message: message.into(),
    }
}

fn type_error(message: impl Into<String>) -> EngineError {
    error("Neo.ClientError.Statement.TypeError", message)
}

/// Takes the message instead of copying it: a parameter can be a batch of thousands of rows.
fn params_from_pack(value: PackValue) -> Result<BTreeMap<String, Value>, EngineError> {
    let PackValue::Map(entries) = value else {
        return Err(type_error("parameters must be a map"));
    };
    entries
        .into_iter()
        .map(|(key, value)| value_from_pack(value, 0).map(|value| (key, value)))
        .collect()
}

fn value_from_pack(value: PackValue, depth: usize) -> Result<Value, EngineError> {
    if depth > MAX_DEPTH {
        return Err(type_error("a parameter is nested too deep"));
    }
    Ok(match value {
        PackValue::Null => Value::Null,
        PackValue::Bool(v) => Value::Bool(v),
        PackValue::Int(v) => Value::Int(v),
        PackValue::Float(v) => Value::Float(v),
        PackValue::String(v) => Value::Str(v),
        PackValue::List(items) => Value::List(
            items
                .into_iter()
                .map(|item| value_from_pack(item, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        PackValue::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, item)| value_from_pack(item, depth + 1).map(|value| (key, value)))
                .collect::<Result<_, _>>()?,
        ),
        PackValue::Struct { tag, fields } => match crate::temporal_pack::from_pack(tag, &fields) {
            Some(value) => Value::Temporal(value.map_err(type_error)?),
            None if matches!(tag, 0x58 | 0x59) => {
                return Err(type_error(
                    "points are not supported: pass the coordinates as numbers",
                ))
            }
            None => return Err(type_error("unsupported parameter value type")),
        },
        PackValue::Bytes(v) => Value::Bytes(v),
    })
}

fn value_to_pack(value: Value, depth: usize) -> Result<PackValue, EngineError> {
    if depth > MAX_DEPTH {
        return Err(type_error("a result value is nested too deep"));
    }
    Ok(match value {
        Value::Null => PackValue::Null,
        Value::Bool(v) => PackValue::Bool(v),
        Value::Int(v) => PackValue::Int(v),
        Value::Float(v) => PackValue::Float(v),
        Value::Str(v) => PackValue::String(v),
        Value::Bytes(v) => PackValue::Bytes(v),
        Value::List(items) => PackValue::List(
            items
                .into_iter()
                .map(|item| value_to_pack(item, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Value::Map(entries) => PackValue::Map(
            entries
                .into_iter()
                .map(|(key, item)| value_to_pack(item, depth + 1).map(|item| (key, item)))
                .collect::<Result<_, _>>()?,
        ),
        Value::Temporal(t) => crate::temporal_pack::to_pack(&t),
    })
}

fn props_to_pack(
    props: std::collections::BTreeMap<String, Value>,
) -> Result<PackValue, EngineError> {
    Ok(PackValue::Map(
        props
            .into_iter()
            .map(|(key, value)| value_to_pack(value, 0).map(|value| (key, value)))
            .collect::<Result<Vec<_>, _>>()?,
    ))
}

fn bolt_id(raw: u64) -> Result<i64, EngineError> {
    i64::try_from(raw).map_err(|_| type_error("node id exceeds Bolt integer range"))
}

fn node_to_pack(node: brainwire_cypher::NodeOut) -> Result<PackValue, EngineError> {
    Ok(PackValue::Struct {
        tag: 0x4e,
        fields: vec![
            PackValue::Int(bolt_id(node.id.0)?),
            PackValue::List(vec![PackValue::String(node.label)]),
            props_to_pack(node.props)?,
            PackValue::String(node.element_id.unwrap_or_else(|| node.id.element_id())),
        ],
    })
}

fn out_to_pack(output: Out) -> Result<PackValue, EngineError> {
    match output {
        Out::Value(value) => value_to_pack(value, 0),
        Out::Node(node) => node_to_pack(node),
        Out::Relationship(rel) => Ok(PackValue::Struct {
            tag: 0x52,
            fields: vec![
                PackValue::Int(rel.id),
                PackValue::Int(bolt_id(rel.start.0)?),
                PackValue::Int(bolt_id(rel.end.0)?),
                PackValue::String(rel.rel_type),
                props_to_pack(rel.props)?,
                PackValue::String(rel.element_id),
                PackValue::String(
                    rel.start_element_id
                        .unwrap_or_else(|| rel.start.element_id()),
                ),
                PackValue::String(rel.end_element_id.unwrap_or_else(|| rel.end.element_id())),
            ],
        }),
        Out::Path(path) => {
            // Bolt paths list nodes, unbound relationships, then alternating
            // (signed 1-based relationship index, node index) per step.
            let mut indices = vec![];
            for (step, rel) in path.rels.iter().enumerate() {
                let forward = rel.start == path.nodes[step].id;
                let index = step as i64 + 1;
                indices.push(PackValue::Int(if forward { index } else { -index }));
                indices.push(PackValue::Int(index));
            }
            let nodes = path
                .nodes
                .into_iter()
                .map(node_to_pack)
                .collect::<Result<Vec<_>, _>>()?;
            let rels = path
                .rels
                .into_iter()
                .map(|rel| {
                    Ok(PackValue::Struct {
                        tag: 0x72,
                        fields: vec![
                            PackValue::Int(rel.id),
                            PackValue::String(rel.rel_type),
                            props_to_pack(rel.props)?,
                            PackValue::String(rel.element_id),
                        ],
                    })
                })
                .collect::<Result<Vec<_>, EngineError>>()?;
            Ok(PackValue::Struct {
                tag: 0x50,
                fields: vec![
                    PackValue::List(nodes),
                    PackValue::List(rels),
                    PackValue::List(indices),
                ],
            })
        }
        Out::List(items) => Ok(PackValue::List(
            items
                .into_iter()
                .map(out_to_pack)
                .collect::<Result<_, _>>()?,
        )),
        Out::Map(map) => Ok(PackValue::Map(
            map.into_iter()
                .map(|(key, item)| out_to_pack(item).map(|item| (key, item)))
                .collect::<Result<_, _>>()?,
        )),
    }
}

fn output_to_bolt(output: QueryOutput) -> Result<QueryResult, EngineError> {
    let rows = output
        .rows
        .into_iter()
        .map(|row| row.into_iter().map(out_to_pack).collect::<Result<_, _>>())
        .collect::<Result<_, _>>()?;
    Ok(QueryResult {
        memory: None,
        fields: output.fields,
        rows,
        summary: vec![],
    })
}

const NONE: Changes = Changes {
    nodes_created: 0,
    nodes_deleted: 0,
    relationships_created: 0,
    relationships_deleted: 0,
    properties_set: 0,
    labels_added: 0,
};

/// `result` with what the summary tells of its RUN: the query type, the database and, for a
/// write, what it changed under the names Neo4j uses.
fn described(mut result: QueryResult, db: &str, kind: &str, changes: Changes) -> QueryResult {
    let text = |text: &str| PackValue::String(text.into());
    result.summary.push(("type".into(), text(kind)));
    result.summary.push(("db".into(), text(db)));
    let mut stats: Vec<_> = [
        ("nodes-created", changes.nodes_created),
        ("nodes-deleted", changes.nodes_deleted),
        ("relationships-created", changes.relationships_created),
        ("relationships-deleted", changes.relationships_deleted),
        ("properties-set", changes.properties_set),
        ("labels-added", changes.labels_added),
    ]
    .into_iter()
    .filter(|(_, count)| *count > 0)
    .map(|(name, count)| (name.to_owned(), PackValue::Int(count as i64)))
    .collect();
    if !stats.is_empty() {
        stats.push(("contains-updates".into(), PackValue::Bool(true)));
        result.summary.push(("stats".into(), PackValue::Map(stats)));
    }
    result
}

fn bookmark(db: &str, sequence: u64) -> String {
    format!("brainwire:{db}:{sequence}")
}

/// Drivers read a plan recursively (Python stops near 1000 calls); a longer chain of operators
/// is only in the rows.
const MAX_PLAN_DEPTH: usize = 100;

/// The rows of EXPLAIN as the operator tree drivers expect. Each row is an operator; `id` and
/// `parent`, when the rows have them, are its place, and a parent comes before its children.
fn plan(fields: &[String], rows: &[Vec<PackValue>]) -> Option<(String, PackValue)> {
    let text = |text: &str| PackValue::String(text.into());
    let operator = |name: PackValue, args, children| {
        PackValue::Map(vec![
            ("operatorType".into(), name),
            ("args".into(), PackValue::Map(args)),
            ("identifiers".into(), PackValue::List(vec![])),
            ("children".into(), PackValue::List(children)),
        ])
    };
    let mut children: BTreeMap<i64, (usize, Vec<PackValue>)> = BTreeMap::new();
    for (at, row) in rows.iter().enumerate().rev() {
        let (mut id, mut parent) = (at as i64 + 1, 0);
        let (mut name, mut args) = (text("SQL"), vec![]);
        for (field, value) in fields.iter().zip(row) {
            match (field.as_str(), value) {
                (_, PackValue::Null) => {}
                ("id", PackValue::Int(n)) => id = *n,
                ("parent", PackValue::Int(n)) => parent = *n,
                ("operator", value) => name = value.clone(),
                (_, value) => args.push((field.clone(), value.clone())),
            }
        }
        let (depth, mut below) = children.remove(&id).unwrap_or_default();
        below.reverse();
        if depth >= MAX_PLAN_DEPTH {
            return None;
        }
        let siblings = children.entry(parent).or_default();
        siblings.0 = siblings.0.max(depth + 1);
        siblings.1.push(operator(name, args, below));
    }
    let (_, mut roots) = children.remove(&0)?;
    roots.reverse();
    let root = match roots.len() {
        1 => roots.remove(0),
        // A subquery is a tree of its own.
        _ => operator(text("Query"), vec![], roots),
    };
    Some(("plan".into(), root))
}

fn error_code(error: &ExecError) -> &'static str {
    use brainwire_store::{db::StoreError, graph::GraphError, txn::TxnError};
    match error {
        ExecError::Syntax(_) | ExecError::Unsupported(_) => "Neo.ClientError.Statement.SyntaxError",
        ExecError::Forbidden(_) => "Neo.ClientError.Security.Forbidden",
        ExecError::Semantic(_) => "Neo.ClientError.Statement.SemanticError",
        ExecError::Statement { code, .. } => code,
        ExecError::ParameterMissing(_) => "Neo.ClientError.Statement.ParameterMissing",
        ExecError::ConstraintViolation(_) => "Neo.ClientError.Schema.ConstraintValidationFailed",
        ExecError::MemoryLimit { .. } | ExecError::ListTooLarge { .. } => {
            brainwire_bolt::session::MEMORY_LIMIT
        }
        ExecError::MemoryPoolExhausted { .. }
        | ExecError::ProcessMemoryLimit { .. }
        | ExecError::Spill(_) => brainwire_bolt::session::MEMORY_REFUSED,
        ExecError::TimedOut => "Neo.ClientError.Statement.ExecutionTimedOut",
        ExecError::Conflict => "Neo.TransientError.Transaction.Outdated",
        ExecError::PreconditionFailed => "Neo.ClientError.Transaction.PreconditionFailed",
        // Refused before the write, so a driver may retry; it passes once space is back.
        ExecError::Graph(
            GraphError::Store(StoreError::DiskFull { .. })
            | GraphError::Txn(TxnError::Store(StoreError::DiskFull { .. })),
        ) => "Neo.TransientError.General.DiskSpaceExhausted",
        // Refused before the write: a driver may try another server, the promoted one.
        ExecError::Graph(
            GraphError::Store(StoreError::Fenced)
            | GraphError::Txn(TxnError::Store(StoreError::Fenced)),
        ) => "Neo.TransientError.General.DatabaseUnavailable",
        ExecError::Graph(_) => "Neo.DatabaseError.General.UnknownError",
        ExecError::External { code, .. } => code,
    }
}

/// Only the RocksDB write of the commit batch itself is ambiguous; other
/// failures do not publish staged graph changes. RUN may have reserved IDs.
fn commit_error(error: ExecError) -> EngineError {
    use brainwire_store::{db::StoreError, graph::GraphError, txn::TxnError};
    let unknown = matches!(
        &error,
        ExecError::Graph(
            GraphError::Store(StoreError::Rocks(_) | StoreError::UncertainWrite(_))
                | GraphError::Txn(TxnError::Store(
                    StoreError::Rocks(_) | StoreError::UncertainWrite(_)
                ))
        )
    );
    let mut failure = execution_error(error);
    if unknown {
        failure.code = "Neo.ClientError.Transaction.CommitOutcomeUnknown".into();
        failure.message.push_str(
            " [brainwire.commit outcome=unknown] the storage write failed; reconcile by key before retrying",
        );
    } else {
        failure
            .message
            .push_str(" [brainwire.commit outcome=rolled_back]");
    }
    failure
}

/// Storage and spill-file errors quote file paths, catalog names and engine internals. A client
/// gets a fixed message and an id; the detail goes to the server log under that id (H1).
fn internal_detail(error: &ExecError) -> bool {
    use brainwire_store::{db::StoreError, graph::GraphError, txn::TxnError};
    match error {
        ExecError::Graph(GraphError::Store(e) | GraphError::Txn(TxnError::Store(e))) => {
            !matches!(e, StoreError::DiskFull { .. } | StoreError::Fenced)
        }
        ExecError::Spill(text) => text.starts_with("spill file:"),
        _ => false,
    }
}

fn execution_error(error: ExecError) -> EngineError {
    if internal_detail(&error) {
        let id = uuid::Uuid::new_v4();
        eprintln!("brainwire internal error {id}: {error}");
        return EngineError {
            code: error_code(&error).into(),
            message: format!("the server could not complete this query (error id {id})"),
        };
    }
    let detail = error.to_string();
    let hint = |reason, requested: usize, available: usize| {
        EngineError::memory_refused(reason, requested as u64, available as u64, &detail)
    };
    match error {
        ExecError::MemoryLimit { limit, attempted } => {
            return hint("statement_limit", attempted, limit);
        }
        ExecError::ListTooLarge { limit, attempted } => {
            return hint("statement_limit", attempted, limit);
        }
        ExecError::MemoryPoolExhausted {
            limit,
            reserved,
            requested,
        } => return hint("query_pool", requested, limit.saturating_sub(reserved)),
        ExecError::ProcessMemoryLimit {
            requested,
            available,
        } => return hint("process_limit", requested, available),
        ExecError::Spill(_) => return hint("spill", 0, 0),
        _ => {}
    }
    EngineError {
        code: error_code(&error).into(),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_bolt::message::{Request, Response};
    use brainwire_bolt::session::{AuthMode, Session};
    use brainwire_core::ids::{NodeId, TypeId};
    use brainwire_core::schema::GraphMapping;
    use brainwire_cypher::NodeOut;

    fn pressure_fixture() -> (
        tempfile::TempDir,
        Arc<Databases>,
        DbEngine,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        use crate::memory_pressure::PressureStatus;
        let (dir, databases, old_engine) = scoped_engine_fixture();
        drop(old_engine);
        let pressured = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let state = Arc::clone(&pressured);
        let guard = PressureGuard::fixture(move || {
            if state.load(std::sync::atomic::Ordering::SeqCst) {
                PressureStatus::Pressured {
                    current: 95,
                    limit: 100,
                }
            } else {
                PressureStatus::Available {
                    current: 0,
                    limit: 100,
                }
            }
        });
        let engine = DbEngine::with_pressure(
            Arc::clone(&databases),
            "default".into(),
            AccessContext::Unrestricted,
            None,
            guard,
        );
        (dir, databases, engine, pressured)
    }

    fn read_rows(engine: &mut DbEngine, query: &str, params: &PackValue) -> Vec<Vec<PackValue>> {
        let mut result = engine.run(None, query, params).unwrap();
        let mut rows = std::mem::take(&mut result.rows);
        while engine.deferred_rows() != 0 {
            rows.extend(engine.pull(1000, false).unwrap());
            engine.take_pull_memory();
        }
        rows
    }

    #[test]
    fn memory_pressure_rejects_run_before_conversion_and_aborts_direct_engine_writes() {
        let (_dir, databases, mut engine, pressured) = pressure_fixture();
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "CREATE (:Customer {entity_id:'before-pressure'})",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        pressured.store(true, std::sync::atomic::Ordering::SeqCst);
        let error = engine
            .run(
                None,
                "CREATE (:Customer {entity_id:'rejected'})",
                &PackValue::Bytes(vec![1; 4096]),
            )
            .err()
            .unwrap();
        assert_eq!(error.code, "Neo.TransientError.General.MemoryPressure");
        assert!(!error.message.contains("/cg"));
        assert!(engine.commit().is_err());
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
        pressured.store(false, std::sync::atomic::Ordering::SeqCst);
        engine.begin(None).unwrap();
        assert_eq!(
            read_rows(&mut engine, "RETURN 1", &PackValue::Map(vec![])),
            vec![vec![PackValue::Int(1)]]
        );
        engine.commit().unwrap();
    }

    #[test]
    fn a_later_run_of_a_read_transaction_starts_without_the_memory_of_the_earlier_one() {
        let (_dir, databases, mut engine, _pressured) = pressure_fixture();
        let pool = databases.query_pool();
        let none = PackValue::Map(vec![]);
        engine.begin_read_only(None).unwrap();
        let list = "UNWIND range(1, 20000) AS i WITH collect(i) AS ids RETURN size(ids)";
        assert_eq!(
            read_rows(&mut engine, list, &none),
            vec![vec![PackValue::Int(20_000)]]
        );
        let kept = pool.usage().reserved_bytes;
        assert!(kept > 100_000, "{kept}");
        assert_eq!(
            read_rows(&mut engine, "RETURN 1", &none),
            vec![vec![PackValue::Int(1)]]
        );
        assert!(pool.usage().reserved_bytes < kept / 10);
        engine.commit().unwrap();
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn a_run_waits_until_the_memory_gate_opens() {
        let (_dir, databases, mut engine, pressured) = pressure_fixture();
        let pool = databases.query_pool();
        pool.set_admission_wait(Duration::from_secs(30));
        pressured.store(true, Ordering::SeqCst);
        engine.begin(None).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while pool.usage().waits == 0 {
                    std::thread::sleep(Duration::from_millis(1));
                }
                pressured.store(false, Ordering::SeqCst);
            });
            assert_eq!(
                read_rows(&mut engine, "RETURN 1", &PackValue::Map(vec![])),
                vec![vec![PackValue::Int(1)]]
            );
        });
        engine.commit().unwrap();
        // The caller's own timeout ends the wait.
        pressured.store(true, Ordering::SeqCst);
        let started = Instant::now();
        engine
            .begin_autocommit_with_timeout(None, true, None, None, Some(Duration::from_millis(50)))
            .unwrap();
        let refused = engine
            .run(None, "RETURN 1", &PackValue::Map(vec![]))
            .err()
            .unwrap();
        assert_eq!(refused.code, "Neo.ClientError.Statement.ExecutionTimedOut");
        assert!(started.elapsed() < Duration::from_secs(10));
        engine.abort().unwrap();
    }

    #[test]
    fn a_later_run_of_an_open_transaction_goes_before_new_queries() {
        let (_dir, databases, mut open, pressured) = pressure_fixture();
        let pool = databases.query_pool();
        pool.set_admission_wait(Duration::from_secs(30));
        let none = PackValue::Map(vec![]);
        open.begin(None).unwrap();
        open.run(None, "CREATE (:Customer {entity_id:'one'})", &none)
            .unwrap();
        let leave = AtomicBool::new(false);
        std::thread::scope(|scope| {
            // A new query waits behind a gate that never opens for it.
            let (pool, leave) = (&pool, &leave);
            scope.spawn(move || {
                let gone = || leave.load(Ordering::SeqCst);
                pool.wait_to_start(None, &gone, || Err::<(), _>(()))
            });
            while pool.usage().waiting == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            let started = Instant::now();
            open.run(None, "CREATE (:Customer {entity_id:'two'})", &none)
                .unwrap();
            // And it waits for the gate itself, still in front.
            pressured.store(true, Ordering::SeqCst);
            let waits = pool.usage().waits;
            let state = &pressured;
            scope.spawn(move || {
                while pool.usage().waits == waits {
                    std::thread::sleep(Duration::from_millis(1));
                }
                state.store(false, Ordering::SeqCst);
            });
            open.run(None, "CREATE (:Customer {entity_id:'three'})", &none)
                .unwrap();
            open.commit().unwrap();
            assert!(started.elapsed() < Duration::from_secs(10));
            leave.store(true, Ordering::SeqCst);
        });
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 3);
    }

    #[test]
    fn memory_pressure_rechecks_in_worker_before_parameter_conversion() {
        use crate::memory_pressure::PressureStatus;
        let (_dir, databases, old_engine) = scoped_engine_fixture();
        drop(old_engine);
        let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&probes);
        let guard = PressureGuard::fixture(move || {
            if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                PressureStatus::Available {
                    current: 0,
                    limit: 100,
                }
            } else {
                PressureStatus::Pressured {
                    current: 95,
                    limit: 100,
                }
            }
        });
        let mut engine = DbEngine::with_pressure(
            Arc::clone(&databases),
            "default".into(),
            AccessContext::Unrestricted,
            None,
            guard,
        );
        engine.begin(None).unwrap();
        let error = engine
            .run(
                None,
                "CREATE (:Customer {entity_id:'never'})",
                // Long enough to be asked about before it is copied for the worker too.
                &PackValue::Bytes(vec![1; COPIED_FREELY + 1]),
            )
            .err()
            .unwrap();
        assert_eq!(error.code, "Neo.TransientError.General.MemoryPressure");
        assert_eq!(probes.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
        engine.abort().unwrap();
    }

    #[test]
    fn a_small_run_is_refused_under_memory_pressure_before_parameter_conversion() {
        let (_dir, databases, mut engine, pressured) = pressure_fixture();
        pressured.store(true, std::sync::atomic::Ordering::SeqCst);
        for autocommit in [true, false] {
            if autocommit {
                engine
                    .begin_autocommit_with_timeout(None, false, None, None, None)
                    .unwrap();
            } else {
                engine.begin(None).unwrap();
            }
            let error = engine
                .run(
                    None,
                    "CREATE (:Customer {entity_id:'never'})",
                    &PackValue::Bytes(vec![1]),
                )
                .err()
                .unwrap();
            assert_eq!(error.code, "Neo.TransientError.General.MemoryPressure");
            assert!(!engine.all_told());
            engine.abort().unwrap();
        }
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
    }

    /// Begins an autocommit transaction, runs `query` in it and says whether nothing was left
    /// to wait for.
    fn run_alone(engine: &mut DbEngine, query: &str) -> (Result<QueryResult, EngineError>, bool) {
        engine
            .begin_autocommit_with_timeout(None, false, None, None, None)
            .unwrap();
        let result = engine.run(None, query, &PackValue::Map(vec![]));
        (result, engine.all_told())
    }

    #[test]
    fn a_short_read_is_over_when_its_run_answers() {
        let (_dir, databases, session) = streaming_session(64 << 20);
        drop(session);
        seed_customers(&databases, 3, 8);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        // How fast the machine is decides who answers; what is answered may not depend on it.
        let mut whole = 0;
        for _ in 0..200 {
            let (result, told) =
                run_alone(&mut engine, "MATCH (c:Customer) RETURN c.entity_id AS id");
            let mut result = result.unwrap();
            assert_eq!(result.fields, ["id"]);
            engine.check_transaction().unwrap();
            if told {
                whole += 1;
                assert_eq!(engine.deferred_rows(), 0);
            } else {
                result.rows.extend(engine.pull(usize::MAX, false).unwrap());
                engine.take_pull_memory();
            }
            assert_eq!(result.rows.len(), 3);
            assert!(engine.commit().unwrap().is_some(), "a read has a bookmark");
        }
        assert!(whole > 0, "a helper answered every one");
        // So is one that has to find every row first, and it can be read again and again.
        for _ in 0..3 {
            let (result, told) = run_alone(&mut engine, "MATCH (c:Customer) RETURN count(c)");
            let result = result.unwrap();
            assert!(told);
            assert_eq!(result.rows, [[PackValue::Int(3)]]);
            assert!(engine.commit().unwrap().is_some());
        }
        // A write is over at its COMMIT, and a transaction asked for goes on.
        let (result, told) = run_alone(&mut engine, "CREATE (:Customer {entity_id: 'new'})");
        result.unwrap();
        assert!(!told);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 3);
        assert!(engine.commit().unwrap().is_some());
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 4);
        engine.begin(None).unwrap();
        for _ in 0..2 {
            engine
                .run(None, "RETURN 1 AS one", &PackValue::Map(vec![]))
                .unwrap();
            assert!(!engine.all_told());
        }
        engine.abort().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn a_begin_that_fails_is_told_by_its_run() {
        let (_dir, databases, session) = streaming_session(64 << 20);
        drop(session);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        let explicit = engine.begin(Some("nowhere")).unwrap_err();
        engine.abort().unwrap();
        engine
            .begin_autocommit_with_timeout(Some("nowhere"), false, None, None, None)
            .unwrap();
        let refused = engine.run(None, "RETURN 1", &PackValue::Map(vec![]));
        let refused = refused.err().expect("there is no such database");
        assert_eq!(
            (refused.code, refused.message),
            (explicit.code, explicit.message)
        );
        assert!(!engine.all_told());
        engine.abort().unwrap();
        let (result, _) = run_alone(&mut engine, "RETURN 1");
        result.unwrap();
        engine.commit().unwrap();
    }

    #[test]
    fn memory_pressure_session_can_pull_commit_and_discard_existing_results() {
        for explicit in [true, false] {
            let (_dir, databases, engine, pressured) = pressure_fixture();
            let mut session = protected_session(engine);
            stage_session_write(&mut session, &databases, explicit);
            pressured.store(true, std::sync::atomic::Ordering::SeqCst);
            let extra = PackValue::Map(vec![("n".into(), PackValue::Int(-1))]);
            let responses = session.handle(if explicit {
                Request::Pull { extra }
            } else {
                Request::Discard { extra }
            });
            assert!(matches!(responses.last(), Some(Response::Success(_))));
            if explicit {
                assert!(matches!(
                    session.handle(Request::Commit)[0],
                    Response::Success(_)
                ));
            }
            assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 1);
        }
    }

    #[test]
    fn memory_pressure_session_rollback_reset_and_recovery_preserve_state() {
        let (_dir, databases, engine, pressured) = pressure_fixture();
        let mut session = protected_session(engine);
        stage_session_write(&mut session, &databases, true);
        session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        pressured.store(true, std::sync::atomic::Ordering::SeqCst);
        let failure = session.handle(Request::Run {
            query: "RETURN 1".into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        });
        assert!(
            matches!(&failure[0],Response::Failure {code,..} if code=="Neo.TransientError.General.MemoryPressure")
        );
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
        assert!(matches!(
            session.handle(Request::Reset)[0],
            Response::Success(_)
        ));
        pressured.store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(
            session.handle(Request::Begin {
                extra: PackValue::Map(vec![])
            })[0],
            Response::Success(_)
        ));
        pressured.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(
            session.handle(Request::Rollback)[0],
            Response::Success(_)
        ));
        assert!(session.handle(Request::Goodbye).is_empty());
    }

    #[test]
    fn parameters_keep_nested_types_and_last_duplicate_key() {
        let input = PackValue::Map(vec![
            ("x".into(), PackValue::Int(1)),
            ("x".into(), PackValue::Int(2)),
            (
                "doc".into(),
                PackValue::List(vec![
                    PackValue::Null,
                    PackValue::Bool(true),
                    PackValue::Float(1.25),
                    PackValue::String("text".into()),
                    PackValue::Map(vec![("k".into(), PackValue::Int(-3))]),
                ]),
            ),
        ]);
        let values = params_from_pack(input).unwrap();
        assert_eq!(values["x"], Value::Int(2));
        assert_eq!(
            values["doc"],
            Value::List(vec![
                Value::Null,
                Value::Bool(true),
                Value::Float(1.25),
                Value::Str("text".into()),
                Value::Map(BTreeMap::from([("k".into(), Value::Int(-3))])),
            ])
        );
        assert!(params_from_pack(PackValue::List(vec![])).is_err());
    }

    #[test]
    fn every_value_a_driver_sends_comes_back_or_is_refused_for_good() {
        use PackValue::{Bytes, Float, Int, List};
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        let param = |v: &PackValue| PackValue::Map(vec![("v".into(), v.clone())]);
        let mut run = |query: &str, v: &PackValue| {
            session.handle(Request::Reset);
            let run = session.handle(Request::Run {
                query: query.into(),
                params: param(v),
                extra: PackValue::Map(vec![]),
            });
            if let Response::Failure { code, message } = &run[0] {
                return Err((code.clone(), message.clone()));
            }
            let rows = pull_n(&mut session, -1).2;
            Ok(rows
                .into_iter()
                .filter_map(|response| match response {
                    Response::Record(mut row) => Some(row.remove(0)),
                    Response::Failure { code, message } => panic!("{code}: {message}"),
                    _ => None,
                })
                .collect::<Vec<_>>())
        };
        // As deep as a message carries: its fields and parameters take two levels.
        let deep = (0..MAX_DEPTH - 2).fold(Int(1), |v, _| List(vec![v]));
        for value in [
            Bytes(vec![]),
            Bytes(vec![0, 255, 7]),
            List(vec![Bytes(vec![1]), Int(1)]),
            Float(f64::INFINITY),
            Float(f64::NEG_INFINITY),
            deep.clone(),
        ] {
            assert_eq!(
                run("RETURN $v", &value).unwrap(),
                std::slice::from_ref(&value)
            );
            let grouped = "UNWIND [$v, $v] AS v WITH DISTINCT v WHERE v = $v RETURN v ORDER BY v";
            assert_eq!(run(grouped, &value).unwrap(), [value]);
        }
        let nan = run("RETURN $v", &Float(f64::NAN)).unwrap();
        assert!(matches!(nan[..], [Float(v)] if v.is_nan()));

        run("CALL db.createIndex('Customer', 'score')", &Int(0)).unwrap();
        let nan = Float(f64::NAN);
        run("CREATE (:Customer {entity_id: 'nan', score: $v})", &nan).unwrap();
        for test in [
            "c.score = $v",
            "c.score > $v",
            "c.score <= $v",
            "c.score IN [$v]",
        ] {
            let query = format!("MATCH (c:Customer) WHERE {test} RETURN c.entity_id");
            assert_eq!(run(&query, &nan).unwrap(), [], "{test}");
        }

        let point = PackValue::Struct {
            tag: 0x58,
            fields: vec![Int(7203), Float(1.0), Float(2.0)],
        };
        let write = "CREATE (:Customer {entity_id: 'x', name: $v})";
        for (query, value, reason) in [
            ("RETURN $v", point, "points are not supported"),
            (write, Bytes(vec![1]), "property name holds bytes"),
            (
                write,
                List(vec![Bytes(vec![1])]),
                "property name holds bytes",
            ),
            (write, deep, "property name is nested too deep"),
        ] {
            let (code, message) = run(query, &value).unwrap_err();
            assert!(code.starts_with("Neo.ClientError.Statement."), "{code}");
            assert!(message.contains(reason), "{message}");
        }
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 1);
    }

    #[test]
    fn zoned_values_come_back_the_way_a_driver_sent_them() {
        use PackValue::{Int, String as Text};
        let (_dir, _databases, mut engine, _) = pressure_fixture();
        engine.begin(None).unwrap();
        let strukt = |tag, fields| PackValue::Struct { tag, fields };
        // 2026-01-09T23:06:40Z, which is 20:06:40 in Sao Paulo; and 10:00 at -03:00.
        let zoned = strukt(
            0x69,
            vec![
                Int(1_768_000_000),
                Int(250),
                Text("America/Sao_Paulo".into()),
            ],
        );
        let time = strukt(0x54, vec![Int(36_000_000_000_000), Int(-10_800)]);
        let params = PackValue::Map(vec![
            ("z".into(), zoned.clone()),
            ("t".into(), time.clone()),
        ]);
        let rows = read_rows(
            &mut engine,
            "RETURN $z, $t, $z.hour, $z.timezone, $t.offset, $z + duration('PT1H'), time($z), datetime({datetime: $z, timezone: 'Europe/Paris'})",
            &params,
        );
        assert_eq!(rows[0][..2], [zoned.clone(), time]);
        assert_eq!(rows[0][2], Int(20));
        assert_eq!(rows[0][3], Text("America/Sao_Paulo".into()));
        assert_eq!(rows[0][4], Text("-03:00".into()));
        assert_eq!(
            rows[0][5],
            strukt(
                0x69,
                vec![
                    Int(1_768_003_600),
                    Int(250),
                    Text("America/Sao_Paulo".into())
                ]
            )
        );
        assert_eq!(
            rows[0][6],
            strukt(0x54, vec![Int(72_400_000_000_250), Int(-10_800)])
        );
        // The same instant, on the clock of Paris: 00:06:40 on the 10th.
        assert_eq!(
            rows[0][7],
            strukt(
                0x69,
                vec![Int(1_768_000_000), Int(250), Text("Europe/Paris".into())]
            )
        );
        let unknown = PackValue::Map(vec![(
            "z".into(),
            strukt(0x69, vec![Int(0), Int(0), Text("Mars/Olympus".into())]),
        )]);
        let error = engine.run(None, "RETURN $z", &unknown).err().unwrap();
        assert!(
            error.message.contains("unknown time zone"),
            "{}",
            error.message
        );
    }

    #[test]
    fn node_output_uses_bolt_node_tag_and_element_id() {
        let id = NodeId::new(0, TypeId(1), 42).unwrap();
        let out = Out::Node(NodeOut {
            id,
            label: "Page".into(),
            props: BTreeMap::from([
                ("entity_id".into(), Value::Str("synthetic-42".into())),
                ("score".into(), Value::Float(0.5)),
            ]),
            element_id: None,
        });
        assert_eq!(
            out_to_pack(out).unwrap(),
            PackValue::Struct {
                tag: 0x4e,
                fields: vec![
                    PackValue::Int(id.0 as i64),
                    PackValue::List(vec![PackValue::String("Page".into())]),
                    PackValue::Map(vec![
                        ("entity_id".into(), PackValue::String("synthetic-42".into())),
                        ("score".into(), PackValue::Float(0.5)),
                    ]),
                    PackValue::String(id.element_id()),
                ],
            }
        );
    }

    #[test]
    fn detached_node_uses_given_element_id() {
        let out = Out::Node(NodeOut {
            id: NodeId(0),
            label: "Customer".into(),
            props: BTreeMap::new(),
            element_id: Some("v:Customer:7".into()),
        });
        let PackValue::Struct { fields, .. } = out_to_pack(out).unwrap() else {
            panic!("node struct")
        };
        assert_eq!(fields[3], PackValue::String("v:Customer:7".into()));
    }

    #[test]
    fn detached_relationship_uses_given_endpoint_ids() {
        let out = Out::Relationship(brainwire_cypher::RelationshipOut {
            id: 1,
            element_id: "v:PLACED:1".into(),
            start: NodeId(0),
            end: NodeId(0),
            start_element_id: Some("v:Customer:7".into()),
            end_element_id: Some("v:Order:9".into()),
            rel_type: "PLACED".into(),
            props: BTreeMap::new(),
        });
        let PackValue::Struct { fields, .. } = out_to_pack(out).unwrap() else {
            panic!("relationship struct")
        };
        assert_eq!(fields[5], PackValue::String("v:PLACED:1".into()));
        assert_eq!(fields[6], PackValue::String("v:Customer:7".into()));
        assert_eq!(fields[7], PackValue::String("v:Order:9".into()));
    }

    #[test]
    fn stored_values_keep_numeric_element_ids() {
        let a = NodeId::new(0, TypeId(1), 1).unwrap();
        let b = NodeId::new(0, TypeId(1), 2).unwrap();
        let out = Out::Relationship(brainwire_cypher::RelationshipOut {
            id: 1,
            element_id: "r".into(),
            start: a,
            end: b,
            start_element_id: None,
            end_element_id: None,
            rel_type: "T".into(),
            props: BTreeMap::new(),
        });
        let PackValue::Struct { fields, .. } = out_to_pack(out).unwrap() else {
            panic!("relationship struct")
        };
        assert_eq!(fields[6], PackValue::String(a.element_id()));
        assert_eq!(fields[7], PackValue::String(b.element_id()));
    }

    #[test]
    fn protocol_error_codes_preserve_retry_and_user_error_categories() {
        assert_eq!(
            error_code(&ExecError::Conflict),
            "Neo.TransientError.Transaction.Outdated"
        );
        assert_eq!(
            error_code(&ExecError::PreconditionFailed),
            "Neo.ClientError.Transaction.PreconditionFailed"
        );
        assert_eq!(
            error_code(&ExecError::ConstraintViolation("duplicate".into())),
            "Neo.ClientError.Schema.ConstraintValidationFailed"
        );
        assert_eq!(
            error_code(&ExecError::ParameterMissing("id".into())),
            "Neo.ClientError.Statement.ParameterMissing"
        );
        assert_eq!(
            error_code(&ExecError::Semantic("missing".into())),
            "Neo.ClientError.Statement.SemanticError"
        );
        assert_eq!(
            error_code(&ExecError::Unsupported("x".into())),
            "Neo.ClientError.Statement.SyntaxError"
        );
    }

    #[test]
    fn reserved_property_write_is_a_client_error_and_storage_errors_stay_database_errors() {
        let (_directory, _databases, mut engine) = scoped_engine_fixture();
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        let failure = engine
            .run(
                None,
                "CREATE (n:Customer {entity_id:'x', acl_allow:['a']})",
                &PackValue::Map(vec![]),
            )
            .err()
            .expect("reserved property must fail");
        assert_eq!(failure.code, "Neo.ClientError.Statement.SemanticError");
        let corrupt = ExecError::from(brainwire_store::db::StoreError::Corrupt("x".into()));
        assert_eq!(
            error_code(&corrupt),
            "Neo.DatabaseError.General.UnknownError"
        );
    }

    #[test]
    fn internal_storage_and_spill_errors_reach_a_client_without_paths_or_detail() {
        use brainwire_store::db::StoreError;
        let leaky = [
            ExecError::from(StoreError::Corrupt(
                "/var/lib/bw/data/000123.sst bad block".into(),
            )),
            ExecError::from(StoreError::Catalog(
                "table fabric.s.secret at /srv/bw".into(),
            )),
            ExecError::from(StoreError::Checkpoint("/srv/bw/ckpt/9 missing".into())),
            ExecError::Spill("spill file: No such file or directory /tmp/bw-spill/7".into()),
        ];
        for error in leaky {
            let failure = execution_error(error);
            let m = &failure.message;
            assert!(m.contains("error id"), "{m}");
            for secret in ["/var", "/srv", "/tmp", "fabric", ".sst", "spill file"] {
                assert!(!m.contains(secret), "{secret} leaked: {m}");
            }
        }
        // A refusal the client can act on keeps its text.
        let full = execution_error(ExecError::from(StoreError::DiskFull { free: 1, needed: 2 }));
        assert!(
            full.message.contains("not enough free disk"),
            "{}",
            full.message
        );
    }

    #[test]
    fn commit_failures_say_whether_the_transaction_was_rolled_back_or_is_unknown() {
        let conflict = commit_error(ExecError::Conflict);
        assert_eq!(conflict.code, "Neo.TransientError.Transaction.Outdated");
        assert!(conflict
            .message
            .ends_with("[brainwire.commit outcome=rolled_back]"));
        let before_write = commit_error(ExecError::from(brainwire_store::db::StoreError::Corrupt(
            "commit sequence exhausted".into(),
        )));
        assert!(before_write.message.contains("outcome=rolled_back"));
        let disk_full = commit_error(ExecError::from(brainwire_store::txn::TxnError::Store(
            brainwire_store::db::StoreError::DiskFull { free: 1, needed: 2 },
        )));
        assert_eq!(
            disk_full.code,
            "Neo.TransientError.General.DiskSpaceExhausted"
        );
        assert!(disk_full.message.contains("outcome=rolled_back"));
        let dir = tempfile::tempdir().unwrap();
        let Err(rocks) = rocksdb::DB::open(&rocksdb::Options::default(), dir.path().join("absent"))
        else {
            panic!("opening an absent database without create_if_missing fails");
        };
        let write = commit_error(ExecError::from(brainwire_store::txn::TxnError::Store(
            brainwire_store::db::StoreError::Rocks(rocks),
        )));
        assert_eq!(
            write.code,
            "Neo.ClientError.Transaction.CommitOutcomeUnknown"
        );
        assert!(write.message.contains("outcome=unknown"));
    }

    #[test]
    fn a_commit_refused_by_the_fence_is_a_retryable_rolled_back_failure() {
        let directory = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = directory.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let databases = Arc::new(Databases::open_for_standby(&config, Some((60, 1))).unwrap());
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        databases
            .get("default")
            .unwrap()
            .apply_ontology(&mapping)
            .unwrap();
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.set_access(AccessContext::Unrestricted).unwrap();
        databases.resources().refuse_commits();
        let none = PackValue::Map(vec![]);
        engine.begin(None).unwrap();
        let run = engine.run(
            None,
            "MERGE (n:Customer {entity_id:'c'}) SET n.v = 1",
            &none,
        );
        let failure = match run {
            Err(failure) => failure,
            Ok(_) => engine.commit().expect_err("the fence refuses the commit"),
        };
        assert_eq!(
            failure.code,
            "Neo.TransientError.General.DatabaseUnavailable"
        );
        assert!(failure.message.contains("promoted"), "{}", failure.message);
        assert!(
            !failure.message.contains("outcome=unknown"),
            "{}",
            failure.message
        );
    }

    #[test]
    fn a_real_conflicting_commit_reports_rolled_back() {
        let (_directory, databases, mut first) = scoped_engine_fixture();
        let mut second = DbEngine::new(Arc::clone(&databases), "default".into());
        first.set_access(AccessContext::Unrestricted).unwrap();
        second.set_access(AccessContext::Unrestricted).unwrap();
        let none = PackValue::Map(vec![]);
        first.begin(None).unwrap();
        first
            .run(
                None,
                "MERGE (n:Customer {entity_id:'c'}) SET n.v = 1",
                &none,
            )
            .unwrap();
        second.begin(None).unwrap();
        second
            .run(
                None,
                "MERGE (n:Customer {entity_id:'c'}) SET n.v = 2",
                &none,
            )
            .unwrap();
        first.commit().unwrap();
        let failure = second.commit().expect_err("second writer conflicts");
        assert!(
            failure.message.contains("outcome=rolled_back"),
            "{}: {}",
            failure.code,
            failure.message
        );
    }

    #[test]
    fn node_state_guard_reports_takeover_at_commit_without_disclosing_values() {
        let (_directory, databases, mut old_writer) = scoped_engine_fixture();
        let mut new_writer = DbEngine::new(Arc::clone(&databases), "default".into());
        old_writer.set_access(AccessContext::Unrestricted).unwrap();
        new_writer.set_access(AccessContext::Unrestricted).unwrap();
        let none = PackValue::Map(vec![]);
        new_writer.begin(None).unwrap();
        new_writer
            .run(
                None,
                "CREATE (:Customer {entity_id:'checkpoint', lease:'old-token'})",
                &none,
            )
            .unwrap();
        new_writer.commit().unwrap();

        let assertion = "CALL db.assertNodeState('Customer', 'checkpoint', {lease:'old-token'})";
        old_writer.begin(None).unwrap();
        old_writer.run(None, assertion, &none).unwrap();
        old_writer
            .run(
                None,
                "CREATE (:Customer {entity_id:'abandoned-batch'})",
                &none,
            )
            .unwrap();

        new_writer.begin(None).unwrap();
        new_writer
            .run(
                None,
                "MATCH (n:Customer {entity_id:'checkpoint'}) SET n.lease='new-token'",
                &none,
            )
            .unwrap();
        new_writer.commit().unwrap();
        let conflict = old_writer.commit().unwrap_err();
        assert_eq!(conflict.code, "Neo.TransientError.Transaction.Outdated");
        assert!(conflict
            .message
            .ends_with("[brainwire.commit outcome=rolled_back]"));
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 1);

        new_writer.begin(None).unwrap();
        let failure = new_writer.run(None, assertion, &none).err().unwrap();
        assert_eq!(
            failure.code,
            "Neo.ClientError.Transaction.PreconditionFailed"
        );
        assert_eq!(failure.message, "node state precondition failed");
    }

    #[test]
    fn parameter_conversion_failure_discards_prior_writes_and_reservations() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        let db = dbs.get("default").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let mut engine = DbEngine::new(Arc::clone(&dbs), "default".into());
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "CREATE (c:Customer {entity_id:'pending-conversion'})",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert!(dbs.query_pool().usage().reserved_bytes > 0);
        assert!(engine
            .run(
                None,
                "RETURN $bad",
                &PackValue::Map(vec![(
                    "bad".into(),
                    PackValue::Struct {
                        tag: 1,
                        fields: vec![]
                    }
                )])
            )
            .is_err());
        assert!(engine.commit().is_err());
        assert_eq!(dbs.query_pool().usage().reserved_bytes, 0);
        assert_eq!(db.stats().unwrap().nodes, 0);
    }

    #[test]
    fn output_reservation_survives_autocommit_until_response_batch_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(24_000);
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        let engine = DbEngine::new(Arc::clone(&databases), "default".into());
        let mut session = Session::new(engine, AuthMode::AllowAll);
        session.handle(Request::Hello {
            extra: PackValue::Map(vec![]),
        });
        session.handle(Request::Logon {
            auth: PackValue::Map(vec![]),
        });
        let params = PackValue::Map(vec![("text".into(), PackValue::String("x".repeat(3000)))]);
        session.handle(Request::Run {
            query: "RETURN $text".into(),
            params: params.clone(),
            extra: PackValue::Map(vec![]),
        });
        let held = databases.query_pool().usage().reserved_bytes;
        assert!(held > 0);
        let pending = session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        assert!(matches!(pending[0], Response::Record(_)));
        assert_eq!(
            databases.query_pool().usage().reserved_bytes,
            held,
            "in-flight output must remain charged after autocommit"
        );
        let mut other = DbEngine::new(Arc::clone(&databases), "default".into());
        other.begin(None).unwrap();
        let error = other
            .run(None, "RETURN $text", &params)
            .err()
            .expect("pending output must constrain other sessions");
        assert_eq!(error.code, brainwire_bolt::session::MEMORY_REFUSED);
        assert!(
            error.message.contains("reason=query_pool"),
            "{}",
            error.message
        );
        other.abort().unwrap();
        drop(pending);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        other.begin(None).unwrap();
        other.run(None, "RETURN $text", &params).unwrap();
        other.commit().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn request_status_reservation_survives_autocommit_until_response_drop() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.server.request_ledger = true;
        // Authentication is supplied by protected_session's in-memory policy.
        config.server.auth_file = Some(dir.path().join("policy.json"));
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(64 << 10);
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        let engine = DbEngine::new_protected(Arc::clone(&databases), "default".into());
        let mut session = protected_session(engine);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        let run = session.handle(Request::Run {
            query: "CALL db.requestStatus($seed)".into(),
            params: PackValue::Map(vec![
                ("seed".into(), PackValue::String("unrecorded".into())),
                ("unused".into(), PackValue::String("x".repeat(4096))),
            ]),
            extra: PackValue::Map(vec![]),
        });
        assert!(matches!(run[0], Response::Success(_)), "{run:?}");
        drop(run);
        let held = databases.query_pool().usage().reserved_bytes;
        assert!(held > 4096, "both input and output must be reserved");
        let pending = session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        assert!(matches!(&pending[0], Response::Record(row)
            if row[0] == PackValue::String("not_recorded".into())));
        assert!(matches!(pending.last(), Some(Response::Success(_))));
        assert_eq!(databases.query_pool().usage().reserved_bytes, held);
        drop(session);
        assert_eq!(
            databases.query_pool().usage().reserved_bytes,
            held,
            "pending response owns its reservation after autocommit and session drop"
        );
        drop(pending);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn explicit_and_partial_output_keep_shared_reservations_until_cleanup() {
        for explicit in [false, true] {
            for cleanup in ["reset", "logoff", "drop"] {
                let dir = tempfile::tempdir().unwrap();
                let mut config = crate::config::Config::default();
                config.server.data_dir = dir.path().join("data");
                config.memory.cache = crate::size::ByteSize(64 << 20);
                config.memory.memtables = crate::size::ByteSize(16 << 20);
                let databases = Arc::new(Databases::open_all(&config).unwrap());
                let engine = DbEngine::new(Arc::clone(&databases), "default".into());
                let mut session = Session::new(engine, AuthMode::AllowAll);
                session.handle(Request::Hello {
                    extra: PackValue::Map(vec![]),
                });
                session.handle(Request::Logon {
                    auth: PackValue::Map(vec![]),
                });
                if explicit {
                    session.handle(Request::Begin {
                        extra: PackValue::Map(vec![]),
                    });
                }
                session.handle(Request::Run {
                    query: "UNWIND [1,2] AS x RETURN x".into(),
                    params: PackValue::Map(vec![]),
                    extra: PackValue::Map(vec![]),
                });
                let first = session.handle(Request::Pull {
                    extra: PackValue::Map(vec![("n".into(), PackValue::Int(1))]),
                });
                let held = databases.query_pool().usage().reserved_bytes;
                assert!(held > 0);
                let second = session.handle(Request::Pull {
                    extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
                });
                if explicit {
                    session.handle(Request::Commit);
                }
                let retained = databases.query_pool().usage().reserved_bytes;
                assert!(retained > 0);
                match cleanup {
                    "reset" => {
                        session.handle(Request::Reset);
                    }
                    "logoff" => {
                        session.handle(Request::Logoff);
                    }
                    "drop" => {
                        drop(session);
                    }
                    _ => unreachable!(),
                }
                assert_eq!(databases.query_pool().usage().reserved_bytes, retained);
                drop(first);
                let second_held = databases.query_pool().usage().reserved_bytes;
                assert!(second_held > 0 && second_held <= retained);
                drop(second);
                assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
            }
        }
    }

    #[test]
    fn dropped_worker_reply_does_not_leak_output_accounting() {
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        let (reply, receiver) = mpsc::channel();
        drop(receiver);
        engine
            .started()
            .unwrap()
            .send(Command::Run(
                None,
                "RETURN $text".into(),
                PackValue::Map(vec![("text".into(), PackValue::String("x".repeat(3000)))]),
                reply,
            ))
            .unwrap();
        engine.abort().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn named_database_workers_share_and_release_the_query_pool() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(24_000);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        dbs.create("second").unwrap();
        let mut a = DbEngine::new(Arc::clone(&dbs), "default".into());
        let mut b = DbEngine::new(Arc::clone(&dbs), "second".into());
        let params = PackValue::Map(vec![("text".into(), PackValue::String("x".repeat(3000)))]);
        a.begin(None).unwrap();
        a.run(None, "RETURN $text", &params).unwrap();
        let held = dbs.query_pool().usage().reserved_bytes;
        b.begin(None).unwrap();
        let error = b
            .run(None, "RETURN $text", &params)
            .err()
            .expect("shared pool must reject");
        assert_eq!(error.code, brainwire_bolt::session::MEMORY_REFUSED);
        assert!(
            error.message.contains("reason=query_pool"),
            "{}",
            error.message
        );
        assert!(b.commit().is_err());
        b.abort().unwrap();
        assert_eq!(dbs.query_pool().usage().reserved_bytes, held);
        a.abort().unwrap();
        assert_eq!(dbs.query_pool().usage().reserved_bytes, 0);
        b.begin(None).unwrap();
        b.run(None, "RETURN $text", &params).unwrap();
        b.commit().unwrap();
        assert_eq!(dbs.query_pool().usage().reserved_bytes, 0);
    }

    fn scoped_engine_fixture() -> (tempfile::TempDir, Arc<Databases>, DbEngine) {
        scoped_engine_fixture_with_timeout(30_000)
    }

    fn scoped_engine_fixture_with_timeout(
        timeout_ms: u64,
    ) -> (tempfile::TempDir, Arc<Databases>, DbEngine) {
        let directory = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.query_timeout_ms = timeout_ms;
        config.server.data_dir = directory.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        databases.create("other").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        databases
            .get("default")
            .unwrap()
            .apply_ontology(&mapping)
            .unwrap();
        let engine = DbEngine::new_protected(Arc::clone(&databases), "default".into());
        (directory, databases, engine)
    }

    /// The flag the transport sets on RESET, GOODBYE or a closed socket ends any kind of RUN,
    /// and the worker takes the next transaction.
    #[test]
    fn a_client_that_gives_up_ends_a_running_query_of_every_kind() {
        let (_directory, databases, mut engine) = scoped_engine_fixture_with_timeout(600_000);
        engine.set_access(AccessContext::Unrestricted).unwrap();
        let none = PackValue::Map(vec![]);
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "UNWIND range(1, 300) AS i CREATE (:Customer {entity_id: toString(i)})",
                &none,
            )
            .unwrap();
        engine.commit().unwrap();
        let gone = engine.client_gone().unwrap();
        let slow = "MATCH (a:Customer), (b:Customer), (c:Customer), (d:Customer) \
                    WHERE a.entity_id + b.entity_id + c.entity_id + d.entity_id = 'x'";
        for query in [
            format!("{slow} RETURN count(*) AS n"),
            format!("{slow} RETURN a.entity_id AS n"),
            format!("{slow} RETURN a AS n"),
            format!("{slow} RETURN count(*) AS n UNION {slow} RETURN 1 AS n"),
            format!("{slow} SET a.name = 'y'"),
            "UNWIND range(1, 100000000) AS i WITH i WHERE i < 0 RETURN i".to_string(),
        ] {
            engine.begin(None).unwrap();
            let flag = Arc::clone(&gone);
            let client = thread::spawn(move || {
                thread::sleep(Duration::from_millis(200));
                flag.store(true, Ordering::Release);
            });
            let ran = engine.run(None, &query, &none);
            let failed = match ran {
                Err(_) => true,
                Ok(_) => engine.deferred_rows() > 0 && engine.pull(1000, false).is_err(),
            };
            client.join().unwrap();
            let asked = Instant::now();
            engine.abort().unwrap();
            assert!(failed, "{query}");
            assert!(asked.elapsed() < Duration::from_secs(1), "{query}");
            gone.store(false, Ordering::Release);
        }
        engine.begin(None).unwrap();
        let output = engine
            .run(None, "MATCH (n:Customer) RETURN count(n)", &none)
            .unwrap();
        let rows = match engine.deferred_rows() {
            0 => output.rows.clone(),
            _ => engine.pull(10, false).unwrap(),
        };
        assert_eq!(rows, [[PackValue::Int(300)]]);
        drop((output, engine.take_pull_memory()));
        engine.commit().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn a_route_is_granted_and_named_as_a_begin_would_be() {
        let (_directory, _databases, mut engine) = scoped_engine_fixture();
        assert_eq!(
            engine.route(None).err().unwrap().code,
            "Neo.ClientError.Security.Forbidden"
        );
        engine
            .set_access(AccessContext::Authenticated(
                brainwire_bolt::auth::Principal {
                    id: "reader".into(),
                    graphs: BTreeMap::from([("other".into(), GraphAccess::Read)]),
                    instance_admin: false,
                    visibility_delegate: false,
                    node_visibility: None,
                },
            ))
            .unwrap();
        assert_eq!(engine.route(Some("other")).unwrap().db, "other");
        let hidden = engine.route(Some("default")).err().unwrap();
        let missing = engine.route(Some("nothing")).err().unwrap();
        assert_eq!(
            (hidden.code, hidden.message),
            (missing.code, missing.message)
        );
        engine.set_access(AccessContext::Unrestricted).unwrap();
        assert_eq!(engine.route(None).unwrap().db, "default");
        assert_eq!(
            engine.route(Some("nothing")).err().unwrap().code,
            "Neo.ClientError.Database.DatabaseNotFound"
        );
    }

    #[test]
    fn online_checkpoint_uses_configured_root_and_requires_instance_admin() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("checkpoints");
        std::fs::create_dir(&root).unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = directory.path().join("data");
        config.server.checkpoint_dir = Some(root.clone());
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        databases
            .get("default")
            .unwrap()
            .apply_ontology(&mapping)
            .unwrap();
        let mut engine = DbEngine::new_protected(Arc::clone(&databases), "default".into());
        let empty = PackValue::Map(vec![]);
        let query = "CALL db.checkpoint('online-1') YIELD name, tracked RETURN name";
        let principal = |instance_admin| {
            AccessContext::Authenticated(brainwire_bolt::auth::Principal {
                id: "synthetic-operator".into(),
                graphs: BTreeMap::from([("default".into(), GraphAccess::Write)]),
                instance_admin,
                node_visibility: None,
                visibility_delegate: false,
            })
        };

        engine.set_access(principal(false)).unwrap();
        engine.begin(None).unwrap();
        assert_eq!(
            engine.run(None, query, &empty).err().unwrap().code,
            "Neo.ClientError.Security.Forbidden"
        );
        engine.abort().unwrap();
        assert!(!root.join("online-1").exists());

        engine.set_access(principal(true)).unwrap();
        engine.begin(None).unwrap();
        engine
            .run(None, "CREATE (:Customer {entity_id:'kept'})", &empty)
            .unwrap();
        engine.commit().unwrap();
        engine.begin(None).unwrap();
        engine.run(None, query, &empty).unwrap();
        engine.commit().unwrap();
        let copy = brainwire_store::db::Database::open(
            &root.join("online-1"),
            &brainwire_store::db::Resources::new(brainwire_store::db::StoreConfig::for_tests()),
        )
        .unwrap();
        assert_eq!(copy.stats().unwrap().nodes, 1);
    }

    fn grant(graph: &str, access: GraphAccess) -> AccessContext {
        AccessContext::Authenticated(brainwire_bolt::auth::Principal {
            id: "synthetic-client".into(),
            graphs: BTreeMap::from([(graph.into(), access)]),
            instance_admin: false,
            node_visibility: None,
            visibility_delegate: false,
        })
    }

    #[test]
    fn trusted_node_visibility_survives_runs_and_resets_on_identity_change() {
        use brainwire_core::acl::{NodeAcl, ReadVisibility};
        use brainwire_store::graph::{find_by_entity_id, set_node_acl};
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        engine.run(None, "MERGE (a:Customer {entity_id:'alice'}) MERGE (b:Customer {entity_id:'bob'}) MERGE (u:Customer {entity_id:'untagged'})", &PackValue::Map(vec![])).unwrap();
        engine.commit().unwrap();
        let database = databases.get("default").unwrap();
        let mut tx = database.begin();
        for name in ["alice", "bob"] {
            let id = find_by_entity_id(&tx, name, None).unwrap()[0];
            set_node_acl(
                &mut tx,
                id,
                &NodeAcl {
                    allow: vec![name.into()],
                    ..Default::default()
                },
            )
            .unwrap();
        }
        tx.commit().unwrap();
        let access = |name: &str| {
            AccessContext::Authenticated(brainwire_bolt::auth::Principal {
                id: name.into(),
                graphs: BTreeMap::from([("default".into(), GraphAccess::Read)]),
                instance_admin: false,
                node_visibility: Some(ReadVisibility {
                    principals: vec![name.into()],
                    ..Default::default()
                }),
                visibility_delegate: false,
            })
        };
        engine.set_access(access("alice")).unwrap();
        engine.begin(None).unwrap();
        let spoof = PackValue::Map(vec![(
            "acl_principals".into(),
            PackValue::List(vec![PackValue::String("bob".into())]),
        )]);
        assert_eq!(
            read_rows(&mut engine, "MATCH (c:Customer) RETURN c.entity_id", &spoof),
            vec![vec![PackValue::String("alice".into())]]
        );
        assert_eq!(
            engine
                .run(
                    None,
                    "MATCH (c:Customer) RETURN count(*)",
                    &PackValue::Map(vec![])
                )
                .unwrap()
                .rows,
            vec![vec![PackValue::Int(1)]]
        );
        // Identity replacement aborts the old snapshot; the new transaction gets its own policy.
        engine.set_access(access("bob")).unwrap();
        assert!(engine.commit().is_err());
        engine.begin(None).unwrap();
        assert_eq!(
            read_rows(
                &mut engine,
                "MATCH (c:Customer) RETURN c.entity_id",
                &PackValue::Map(vec![])
            ),
            vec![vec![PackValue::String("bob".into())]]
        );
        engine.commit().unwrap();
        engine.set_access(AccessContext::Unauthenticated).unwrap();
        assert_eq!(
            engine.begin(None).unwrap_err().code,
            "Neo.ClientError.Security.Forbidden"
        );
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        // Whole-label counts come from metadata and stream: pull them.
        assert_eq!(
            read_rows(
                &mut engine,
                "MATCH (c:Customer) RETURN count(*)",
                &PackValue::Map(vec![])
            ),
            vec![vec![PackValue::Int(3)]]
        );
        engine.abort().unwrap();
    }

    #[test]
    fn a_visibility_delegate_reads_under_each_transactions_visibility() {
        use brainwire_core::acl::{NodeAcl, ReadVisibility};
        use brainwire_store::graph::{find_by_entity_id, set_node_acl};
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        let empty = PackValue::Map(vec![]);
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "MERGE (a:Customer {entity_id:'alice'}) MERGE (b:Customer {entity_id:'bob'})",
                &empty,
            )
            .unwrap();
        engine.commit().unwrap();
        let database = databases.get("default").unwrap();
        let mut tx = database.begin();
        for name in ["alice", "bob"] {
            let id = find_by_entity_id(&tx, name, None).unwrap()[0];
            set_node_acl(
                &mut tx,
                id,
                &NodeAcl {
                    allow: vec![name.into()],
                    ..Default::default()
                },
            )
            .unwrap();
        }
        tx.commit().unwrap();
        let principal = |delegate| {
            AccessContext::Authenticated(brainwire_bolt::auth::Principal {
                id: "reader".into(),
                graphs: BTreeMap::from([("default".into(), GraphAccess::Write)]),
                instance_admin: false,
                node_visibility: None,
                visibility_delegate: delegate,
            })
        };
        let caller = |name: &str| ReadVisibility {
            principals: vec![name.into()],
            ..Default::default()
        };
        let ids = |engine: &mut DbEngine| {
            read_rows(
                engine,
                "MATCH (c:Customer) RETURN c.entity_id",
                &PackValue::Map(vec![]),
            )
        };

        engine.set_access(principal(true)).unwrap();
        engine
            .begin_delegated(None, true, None, caller("bob"))
            .unwrap();
        assert_eq!(
            ids(&mut engine),
            vec![vec![PackValue::String("bob".into())]]
        );
        engine.commit().unwrap();
        // A delegate's write is refused even with a write grant.
        engine
            .begin_delegated(None, false, None, caller("alice"))
            .unwrap();
        assert_eq!(
            engine
                .run(None, "MERGE (n:Customer {entity_id:'x'})", &empty)
                .err()
                .unwrap()
                .code,
            "Neo.ClientError.Security.Forbidden"
        );
        engine.abort().unwrap();
        // Missing caller visibility must fail closed for both transaction modes.
        assert_eq!(
            engine.begin(None).unwrap_err().code,
            "Neo.ClientError.Security.Forbidden"
        );
        assert_eq!(
            engine.begin_read_only(None).unwrap_err().code,
            "Neo.ClientError.Security.Forbidden"
        );
        // A principal that is not a delegate cannot send one.
        engine.set_access(principal(false)).unwrap();
        assert_eq!(
            engine
                .begin_delegated(None, true, None, caller("bob"))
                .unwrap_err()
                .code,
            "Neo.ClientError.Security.Forbidden"
        );
    }

    /// M5: a delegated transaction acts for its caller, never as an admin, even when the
    /// delegate principal is one.
    #[test]
    fn a_delegated_transaction_refuses_admin_procedures() {
        use brainwire_core::acl::ReadVisibility;
        let (_directory, _databases, mut engine) = scoped_engine_fixture();
        let empty = PackValue::Map(vec![]);
        engine
            .set_access(AccessContext::Authenticated(
                brainwire_bolt::auth::Principal {
                    id: "app".into(),
                    graphs: BTreeMap::from([("default".into(), GraphAccess::Write)]),
                    instance_admin: true,
                    node_visibility: None,
                    visibility_delegate: true,
                },
            ))
            .unwrap();
        let caller = ReadVisibility {
            principals: vec!["user:ana".into()],
            ..Default::default()
        };
        for query in [
            "CALL dbms.housekeeping.status()",
            "CALL dbms.housekeeping.run()",
            "CALL db.checkpoint()",
            "CALL db.memory()",
            "CALL db.storage()",
        ] {
            engine
                .begin_delegated(None, true, None, caller.clone())
                .unwrap();
            let refused = engine.run(None, query, &empty).err();
            assert_eq!(
                refused.map(|e| e.code),
                Some("Neo.ClientError.Security.Forbidden".to_string()),
                "{query}"
            );
            let _ = engine.abort();
        }
    }

    #[test]
    fn read_only_transaction_disallows_writes_and_acl_stamp_for_admin() {
        let (_directory, _databases, mut engine) = scoped_engine_fixture();
        engine.set_access(AccessContext::Unrestricted).unwrap();
        for query in [
            "MERGE (n:Customer {entity_id:'read-write'})",
            "CALL db.setNodeAcl({label:'Customer',entityId:'read-write',allow:['user']}) YIELD updated RETURN updated",
            "CREATE DATABASE another",
            "DROP DATABASE another IF EXISTS",
        ] {
            engine.begin_read_only(None).unwrap();
            assert_eq!(
                engine
                    .run(None, query, &PackValue::Map(vec![]))
                    .err()
                    .expect("read mode must deny mutation")
                    .code,
                "Neo.ClientError.Security.Forbidden"
            );
            engine.abort().unwrap();
        }
        engine.begin_read_only(None).unwrap();
        // Whole-label counts come from metadata and stream: pull them.
        assert_eq!(
            read_rows(
                &mut engine,
                "MATCH (n:Customer) RETURN count(*)",
                &PackValue::Map(vec![])
            ),
            vec![vec![PackValue::Int(0)]]
        );
        engine.commit().unwrap();
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "MERGE (n:Customer {entity_id:'write-mode'})",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        engine.commit().unwrap();
    }

    #[test]
    fn protected_engine_checks_default_and_explicit_graph_before_lookup() {
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        for name in [None, Some("other"), Some("missing")] {
            assert_eq!(
                engine.begin(name).unwrap_err().code,
                "Neo.ClientError.Security.Forbidden"
            );
        }
        engine
            .set_access(grant("other", GraphAccess::Read))
            .unwrap();
        assert_eq!(
            engine.begin(None).unwrap_err().code,
            "Neo.ClientError.Security.Forbidden"
        );
        engine.begin(Some("other")).unwrap();
        assert_eq!(
            read_rows(&mut engine, "RETURN 1", &PackValue::Map(vec![])),
            vec![vec![PackValue::Int(1)]]
        );
        engine.commit().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        engine.set_access(AccessContext::Unauthenticated).unwrap();
        assert_eq!(
            engine.begin(Some("other")).unwrap_err().code,
            "Neo.ClientError.Security.Forbidden"
        );
    }

    #[test]
    fn graph_reader_cannot_mutate_and_writer_cannot_read_instance_telemetry() {
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        let empty = PackValue::Map(vec![]);
        engine
            .set_access(grant("default", GraphAccess::Read))
            .unwrap();
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "CALL db.schema() YIELD version RETURN version",
                &empty,
            )
            .unwrap();
        assert_eq!(
            engine
                .run(None, "MERGE (c:Customer {entity_id:'denied'})", &empty)
                .err()
                .unwrap()
                .code,
            "Neo.ClientError.Security.Forbidden"
        );
        assert!(engine.commit().is_err());
        engine.abort().unwrap();
        let db = databases.get("default").unwrap();
        assert_eq!(db.stats().unwrap().nodes, 0);
        engine
            .set_access(grant("default", GraphAccess::Write))
            .unwrap();
        engine.begin(None).unwrap();
        engine
            .run(None, "CREATE (c:Customer {entity_id:'pending'})", &empty)
            .unwrap();
        assert_eq!(
            engine
                .run(
                    None,
                    "CALL db.memory() YIELD poolLimitBytes RETURN poolLimitBytes",
                    &empty
                )
                .err()
                .unwrap()
                .code,
            "Neo.ClientError.Security.Forbidden"
        );
        assert!(engine.commit().is_err());
        engine.abort().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 0);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn privilege_change_and_graph_switch_discard_pending_writes() {
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        let empty = PackValue::Map(vec![]);
        let db = databases.get("default").unwrap();
        for change_principal in [true, false] {
            engine
                .set_access(grant("default", GraphAccess::Write))
                .unwrap();
            engine.begin(None).unwrap();
            engine
                .run(None, "CREATE (c:Customer {entity_id:'pending'})", &empty)
                .unwrap();
            if change_principal {
                engine.set_access(AccessContext::Unauthenticated).unwrap();
            } else {
                assert_eq!(
                    engine
                        .run(Some("other"), "RETURN 1", &empty)
                        .err()
                        .unwrap()
                        .code,
                    "Neo.ClientError.Security.Forbidden"
                );
            }
            assert!(engine.commit().is_err());
            engine.abort().unwrap();
            assert_eq!(db.stats().unwrap().nodes, 0);
            assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        }
    }

    fn service_credentials(principal: &str) -> PackValue {
        PackValue::Map(vec![
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String(principal.into())),
            (
                "credentials".into(),
                PackValue::String(
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
                ),
            ),
        ])
    }

    fn protected_session(engine: DbEngine) -> Session<DbEngine> {
        let policy = brainwire_bolt::auth::AuthPolicy::from_json(br#"{"principals":[{"id":"writer","token_sha256":"a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e","graphs":{"default":"write"},"instance_admin":false},{"id":"reader","token_sha256":"a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e","graphs":{"default":"read"},"instance_admin":false}]}"#).unwrap();
        let mut session = Session::new(engine, AuthMode::Required(Arc::new(policy)));
        session.handle(Request::Hello {
            extra: PackValue::Map(vec![]),
        });
        assert!(matches!(
            session.handle(Request::Logon {
                auth: service_credentials("writer")
            })[0],
            Response::Success(_)
        ));
        session
    }

    fn stage_session_write(session: &mut Session<DbEngine>, databases: &Databases, explicit: bool) {
        let empty = PackValue::Map(vec![]);
        if explicit {
            assert!(matches!(
                session.handle(Request::Begin {
                    extra: empty.clone()
                })[0],
                Response::Success(_)
            ));
        }
        let result = session.handle(Request::Run {
            query: "CREATE (c:Customer {entity_id:'pending-auth'}) RETURN 'pending-row'".into(),
            params: empty.clone(),
            extra: empty,
        });
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0], Response::Success(_)));
        assert_eq!(
            session.state(),
            if explicit {
                brainwire_bolt::session::State::TxStreaming
            } else {
                brainwire_bolt::session::State::Streaming
            }
        );
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
    }

    fn assert_session_write_discarded(databases: &Databases) {
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
    }

    fn check_protected_logoff(explicit: bool) {
        let (_directory, databases, engine) = scoped_engine_fixture();
        let mut session = protected_session(engine);
        stage_session_write(&mut session, &databases, explicit);
        if explicit {
            // Refused, and the transaction is gone.
            assert!(matches!(
                session.handle(Request::Logoff)[0],
                Response::Failure { .. }
            ));
            assert_session_write_discarded(&databases);
        }
        let result = session.handle(Request::Logoff);
        assert_eq!(result, vec![Response::Success(vec![])]);
        assert_eq!(
            session.state(),
            brainwire_bolt::session::State::Authentication
        );
        assert_session_write_discarded(&databases);

        assert!(matches!(
            session.handle(Request::Logon {
                auth: service_credentials("reader")
            })[0],
            Response::Success(_)
        ));
        // A new identity cannot fetch the old identity's unconsumed result.
        let result = session.handle(Request::Pull {
            extra: PackValue::Map(vec![]),
        });
        assert_eq!(result.len(), 1);
        assert!(matches!(result[0], Response::Failure { .. }));
        session.handle(Request::Reset);
        session.handle(Request::Run {
            query: "MATCH (c:Customer) RETURN count(*)".into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        });
        let result = session.handle(Request::Pull {
            extra: PackValue::Map(vec![]),
        });
        assert_eq!(result.len(), 2);
        assert_eq!(result[0], Response::Record(vec![PackValue::Int(0)]));
        assert!(matches!(result[1], Response::Success(_)));
        drop(result); // The transport has finished writing the previous response.
        let denied = session.handle(Request::Run {
            query: "CREATE (c:Customer {entity_id:'reader-write'})".into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        });
        assert!(
            matches!(&denied[0], Response::Failure { code, .. } if code == "Neo.ClientError.Security.Forbidden")
        );
        assert_session_write_discarded(&databases);
    }

    #[test]
    fn protected_session_logoff_aborts_implicit_write_and_unconsumed_rows() {
        check_protected_logoff(false);
    }

    #[test]
    fn protected_session_logoff_aborts_explicit_write_and_unconsumed_rows() {
        check_protected_logoff(true);
    }

    #[test]
    fn protected_session_reset_cannot_restore_logged_out_access() {
        for explicit in [false, true] {
            let (_directory, databases, engine) = scoped_engine_fixture();
            let mut session = protected_session(engine);
            stage_session_write(&mut session, &databases, explicit);
            if explicit {
                session.handle(Request::Rollback);
            }
            session.handle(Request::Logoff);
            assert!(matches!(
                session.handle(Request::Reset)[0],
                Response::Success(_)
            ));
            for request in [
                Request::Run {
                    query: "RETURN 1".into(),
                    params: PackValue::Map(vec![]),
                    extra: PackValue::Map(vec![]),
                },
                Request::Pull {
                    extra: PackValue::Map(vec![]),
                },
                Request::Commit,
            ] {
                assert!(matches!(
                    session.handle(request)[0],
                    Response::Failure { .. }
                ));
                assert_eq!(
                    session.state(),
                    brainwire_bolt::session::State::Authentication
                );
            }
            assert_session_write_discarded(&databases);
        }
    }

    #[test]
    fn protected_session_repeated_or_invalid_logon_aborts_streaming_writes() {
        for explicit in [false, true] {
            for valid_credentials in [false, true] {
                let (_directory, databases, engine) = scoped_engine_fixture();
                let mut session = protected_session(engine);
                stage_session_write(&mut session, &databases, explicit);
                let auth = if valid_credentials {
                    service_credentials("writer")
                } else {
                    PackValue::Map(vec![])
                };
                let result = session.handle(Request::Logon { auth });
                assert_eq!(result.len(), 1);
                assert!(matches!(result[0], Response::Failure { .. }));
                assert_eq!(session.state(), brainwire_bolt::session::State::Defunct);
                assert!(session
                    .handle(Request::Pull {
                        extra: PackValue::Map(vec![])
                    })
                    .is_empty());
                assert!(session.handle(Request::Commit).is_empty());
                assert!(session.handle(Request::Reset).is_empty());
                assert_session_write_discarded(&databases);
            }
        }
    }

    #[test]
    fn configured_query_guard_rejects_large_runs_and_discards_prior_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(32_768);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        let db = dbs.get("default").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let mut engine = DbEngine::new(dbs, "default".into());
        let empty = PackValue::Map(vec![]);
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "CREATE (c:Customer {entity_id:'pending-limit'})",
                &empty,
            )
            .unwrap();
        let params = PackValue::Map(vec![(
            "large".into(),
            PackValue::String("x".repeat(40_000)),
        )]);
        let error = engine
            .run(None, "RETURN $large", &params)
            .err()
            .expect("guard must reject oversized parameter");
        assert_eq!(error.code, brainwire_bolt::session::MEMORY_LIMIT);
        assert!(
            error.message.contains("reason=statement_limit")
                && error.message.contains("rolled_back=true"),
            "{}",
            error.message
        );
        assert!(engine.commit().is_err());
        engine.abort().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 0);
        engine.begin(None).unwrap();
        assert_eq!(
            read_rows(&mut engine, "RETURN 1", &empty),
            vec![vec![PackValue::Int(1)]]
        );
        engine.commit().unwrap();
    }

    #[test]
    fn worker_preserves_transaction_visibility_commit_and_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        let db = dbs.get("default").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let mut engine = DbEngine::new(Arc::clone(&dbs), "default".into());
        let empty = PackValue::Map(vec![]);
        assert_eq!(
            engine.begin(Some("missing")).unwrap_err().code,
            "Neo.ClientError.Database.DatabaseNotFound"
        );
        engine.abort().unwrap();

        engine.begin(None).unwrap();
        engine
            .run(None, "CREATE (c:Customer {entity_id: 'one'})", &empty)
            .unwrap();
        assert_eq!(db.stats().unwrap().nodes, 0);
        assert_eq!(
            engine
                .run(None, "MATCH (c:Customer) RETURN count(*)", &empty)
                .unwrap()
                .rows,
            vec![vec![PackValue::Int(1)]]
        );
        engine.abort().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 0);

        engine.begin(None).unwrap();
        engine
            .run(None, "CREATE (c:Customer {entity_id: 'two'})", &empty)
            .unwrap();
        assert!(engine.commit().unwrap().is_some());
        assert_eq!(db.stats().unwrap().nodes, 1);

        engine.begin(None).unwrap();
        engine
            .run(None, "CREATE (c:Customer {entity_id: 'three'})", &empty)
            .unwrap();
        assert!(engine.run(None, "this is not Cypher", &empty).is_err());
        engine.abort().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 1);
    }

    #[test]
    fn production_session_reset_and_drop_discard_pending_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        let db = dbs.get("default").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let empty = PackValue::Map(vec![]);
        for reset in [true, false] {
            let engine = DbEngine::new(Arc::clone(&dbs), "default".into());
            let mut session = Session::new(engine, AuthMode::AllowAll);
            session.handle(Request::Hello {
                extra: empty.clone(),
            });
            session.handle(Request::Logon {
                auth: empty.clone(),
            });
            assert!(matches!(
                session.handle(Request::Begin {
                    extra: empty.clone()
                })[0],
                Response::Success(_)
            ));
            assert!(matches!(
                session.handle(Request::Run {
                    query: format!("CREATE (c:Customer {{entity_id: 'pending-{reset}'}})"),
                    params: empty.clone(),
                    extra: empty.clone(),
                })[0],
                Response::Success(_)
            ));
            session.handle(Request::Pull {
                extra: empty.clone(),
            });
            if reset {
                assert!(matches!(
                    session.handle(Request::Reset)[0],
                    Response::Success(_)
                ));
            }
            drop(session);
            assert_eq!(db.stats().unwrap().nodes, 0);
        }
    }

    #[test]
    fn concurrent_writers_report_retryable_commit_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let dbs = Arc::new(Databases::open_all(&config).unwrap());
        let db = dbs.get("default").unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let mut first = DbEngine::new(Arc::clone(&dbs), "default".into());
        let mut second = DbEngine::new(Arc::clone(&dbs), "default".into());
        let empty = PackValue::Map(vec![]);
        first.begin(None).unwrap();
        second.begin(None).unwrap();
        first
            .run(None, "CREATE (c:Customer {entity_id: 'same'})", &empty)
            .unwrap();
        second
            .run(None, "CREATE (c:Customer {entity_id: 'same'})", &empty)
            .unwrap();
        first.commit().unwrap();
        let err = second.commit().unwrap_err();
        assert_eq!(err.code, "Neo.TransientError.Transaction.Outdated");
        second.abort().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 1);
    }
    /// Many sessions add to one node, each in an explicit transaction of one statement: the
    /// server puts them in line, and what each one read is what it committed.
    #[test]
    fn sessions_that_write_one_node_take_turns() {
        let (_directory, databases, mut left) = scoped_engine_fixture();
        left.set_access(AccessContext::Unrestricted).unwrap();
        let none = PackValue::Map(vec![]);
        let add = "MERGE (n:Customer {entity_id:'hot'}) SET n.v = coalesce(n.v, 0) + 1 RETURN n.v";
        // A client that vanishes in the middle leaves nothing behind.
        left.begin(None).unwrap();
        left.run(None, add, &none).unwrap();
        drop(left);
        let mut seen: Vec<i64> = thread::scope(|scope| {
            let client = |_| {
                scope.spawn(|| {
                    let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
                    let mut seen = vec![];
                    while seen.len() < 10 {
                        engine.begin(None).unwrap();
                        let output = engine.run(None, add, &none).unwrap();
                        let [row] = output.rows.as_slice() else {
                            panic!("one row");
                        };
                        let [PackValue::Int(value)] = row.as_slice() else {
                            panic!("one number");
                        };
                        match engine.commit() {
                            Ok(_) => seen.push(*value),
                            // Its turn passed: only when the whole machine stood still.
                            Err(error) => {
                                assert_eq!(error.code, "Neo.TransientError.Transaction.Outdated")
                            }
                        }
                    }
                    seen
                })
            };
            let clients: Vec<_> = (0..8).map(client).collect();
            clients
                .into_iter()
                .flat_map(|client| client.join().unwrap())
                .collect()
        });
        seen.sort_unstable();
        assert_eq!(seen, (1..=80).collect::<Vec<_>>());
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    fn timeout_extra(ms: i64) -> PackValue {
        PackValue::Map(vec![("tx_timeout".into(), PackValue::Int(ms))])
    }

    fn assert_transaction_timeout(responses: &[Response]) {
        assert!(
            matches!(responses, [Response::Failure {code,..}]
            if code == "Neo.ClientError.Statement.ExecutionTimedOut"),
            "{responses:?}"
        );
    }

    #[test]
    fn client_timeout_rolls_back_idle_explicit_writes_and_reset_recovers() {
        let (_directory, databases, engine) = scoped_engine_fixture();
        let mut session = protected_session(engine);
        assert!(matches!(
            session.handle(Request::Begin {
                extra: timeout_extra(1_000)
            })[0],
            Response::Success(_)
        ));
        assert!(matches!(
            session.handle(Request::Run {
                query: "CREATE (:Customer {entity_id:'timeout-staged'}) RETURN 1".into(),
                params: PackValue::Map(vec![]),
                extra: PackValue::Map(vec![])
            })[0],
            Response::Success(_)
        ));
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        assert!(matches!(
            session
                .handle(Request::Pull {
                    extra: PackValue::Map(vec![])
                })
                .last(),
            Some(Response::Success(_))
        ));
        thread::sleep(Duration::from_millis(1_200));
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        assert_transaction_timeout(&session.handle(Request::Commit));
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
        assert!(matches!(
            session.handle(Request::Reset)[0],
            Response::Success(_)
        ));
        assert!(matches!(
            session.handle(Request::Run {
                query: "RETURN 1".into(),
                params: PackValue::Map(vec![]),
                extra: PackValue::Map(vec![])
            })[0],
            Response::Success(_)
        ));
    }

    #[test]
    fn client_timeout_prevents_implicit_pull_of_expired_rows_and_writes() {
        let (_directory, databases, engine) = scoped_engine_fixture();
        let mut session = protected_session(engine);
        assert!(matches!(
            session.handle(Request::Run {
                query: "CREATE (:Customer {entity_id:'timeout-implicit'}) RETURN 'buffered'".into(),
                params: PackValue::Map(vec![]),
                extra: timeout_extra(1_000)
            })[0],
            Response::Success(_)
        ));
        thread::sleep(Duration::from_millis(1_200));
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        assert_transaction_timeout(&session.handle(Request::Pull {
            extra: PackValue::Map(vec![]),
        }));
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert_eq!(databases.get("default").unwrap().stats().unwrap().nodes, 0);
        assert!(matches!(
            session.handle(Request::Reset)[0],
            Response::Success(_)
        ));
    }

    #[test]
    fn client_deadline_is_shared_across_runs_instead_of_resetting() {
        let (_directory, _databases, engine) = scoped_engine_fixture();
        let mut session = protected_session(engine);
        assert!(matches!(
            session.handle(Request::Begin {
                extra: timeout_extra(1_000)
            })[0],
            Response::Success(_)
        ));
        thread::sleep(Duration::from_millis(600));
        assert!(matches!(
            session.handle(Request::Run {
                query: "RETURN 1".into(),
                params: PackValue::Map(vec![]),
                extra: PackValue::Map(vec![])
            })[0],
            Response::Success(_)
        ));
        session.handle(Request::Pull {
            extra: PackValue::Map(vec![]),
        });
        thread::sleep(Duration::from_millis(600));
        assert_transaction_timeout(&session.handle(Request::Run {
            query: "RETURN 2".into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        }));
    }

    #[test]
    fn client_timeout_cancels_active_low_memory_fanout() {
        let (_directory, databases, engine) = scoped_engine_fixture();
        let mut session = protected_session(engine);
        let began = Instant::now();
        let responses = session.handle(Request::Run {
            query: "UNWIND $v AS a UNWIND $v AS b UNWIND $v AS c UNWIND $v AS d RETURN count(*)"
                .into(),
            params: PackValue::Map(vec![(
                "v".into(),
                PackValue::List((0..200).map(PackValue::Int).collect()),
            )]),
            extra: timeout_extra(50),
        });
        assert_transaction_timeout(&responses);
        assert!(
            began.elapsed() < Duration::from_secs(2),
            "cooperative fanout deadline was not enforced"
        );
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn server_timeout_caps_client_duration_without_changing_legacy_transactions() {
        let (_directory, _databases, mut engine) = scoped_engine_fixture_with_timeout(50);
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine
            .begin_with_timeout(
                None,
                false,
                None,
                None,
                Some(Duration::from_millis(i64::MAX as u64)),
            )
            .unwrap();
        thread::sleep(Duration::from_millis(120));
        assert_eq!(
            engine.commit().unwrap_err().code,
            "Neo.ClientError.Statement.ExecutionTimedOut"
        );
        engine.abort().unwrap();
        // Missing/zero client timeout retains the existing per-RUN server policy.
        for timeout in [None, Some(Duration::ZERO)] {
            engine
                .begin_with_timeout(None, false, None, None, timeout)
                .unwrap();
            thread::sleep(Duration::from_millis(80));
            engine
                .run(None, "RETURN 1", &PackValue::Map(vec![]))
                .unwrap();
            engine.commit().unwrap();
        }
    }

    // -- deferred result materialization (docs/design/bolt-result-streaming.md) --

    fn streaming_session(
        query_budget: u64,
    ) -> (tempfile::TempDir, Arc<Databases>, Session<DbEngine>) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(query_budget);
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        databases
            .get("default")
            .unwrap()
            .apply_ontology(&mapping)
            .unwrap();
        let mut session = Session::new(
            DbEngine::new(Arc::clone(&databases), "default".into()),
            AuthMode::AllowAll,
        );
        session.handle(Request::Hello {
            extra: PackValue::Map(vec![]),
        });
        session.handle(Request::Logon {
            auth: PackValue::Map(vec![]),
        });
        (dir, databases, session)
    }

    /// `count` customers, each with a `name` of `width` characters, ten per write.
    fn seed_customers(databases: &Arc<Databases>, count: usize, width: usize) {
        let mut engine = DbEngine::new(Arc::clone(databases), "default".into());
        for start in (0..count).step_by(10) {
            let rows = (start..count.min(start + 10))
                .map(|i| PackValue::String(format!("c{i}")))
                .collect();
            engine.begin(None).unwrap();
            engine
                .run(
                    None,
                    "UNWIND $ids AS id CREATE (c:Customer {entity_id: id, name: $name})",
                    &PackValue::Map(vec![
                        ("ids".into(), PackValue::List(rows)),
                        ("name".into(), PackValue::String("x".repeat(width))),
                    ]),
                )
                .unwrap();
            engine.commit().unwrap();
        }
    }

    fn pull_n(session: &mut Session<DbEngine>, n: i64) -> (usize, bool, Vec<Response>) {
        let responses: Vec<Response> = session
            .handle(Request::Pull {
                extra: PackValue::Map(vec![("n".into(), PackValue::Int(n))]),
            })
            .into_iter()
            .collect();
        let records = responses
            .iter()
            .filter(|r| matches!(r, Response::Record(_)))
            .count();
        let more = matches!(
            responses.last(),
            Some(Response::Success(meta)) if meta.iter().any(|(k, v)| k == "has_more" && *v == PackValue::Bool(true))
        );
        (records, more, responses)
    }

    fn run_query(session: &mut Session<DbEngine>, query: &str) -> Vec<Response> {
        session
            .handle(Request::Run {
                query: query.into(),
                params: PackValue::Map(vec![]),
                extra: PackValue::Map(vec![]),
            })
            .into_iter()
            .collect()
    }

    #[test]
    fn a_node_result_is_pulled_in_pages_and_the_last_page_ends_the_stream() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        seed_customers(&databases, 25, 2_000);
        assert!(matches!(
            run_query(&mut session, "MATCH (c:Customer) RETURN c")[0],
            Response::Success(_)
        ));
        // RUN holds row handles, not the 25 x 2 KB of properties.
        let after_run = databases.query_pool().usage().reserved_bytes;
        assert!(after_run < 25 * 2_000, "reserved {after_run} at RUN");
        let (first, more, page) = pull_n(&mut session, 10);
        assert_eq!((first, more), (10, true));
        let Response::Record(row) = &page[0] else {
            panic!("record expected")
        };
        assert!(
            matches!(&row[0], PackValue::Struct { .. }),
            "a node, materialized"
        );
        assert_eq!(pull_n(&mut session, 10).0, 10);
        let (last, more, page) = pull_n(&mut session, 10);
        assert_eq!((last, more), (5, false));
        assert!(
            matches!(page.last(), Some(Response::Success(meta)) if meta.iter().any(|(k, _)| k == "type"))
        );
        assert_eq!(session.state(), brainwire_bolt::session::State::Ready);
        // auto-commit completed with the last page: nothing stays reserved
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn lazy_run_returns_fields_without_waiting_for_an_initial_page() {
        let (_directory, databases, session) = streaming_session(4 << 20);
        drop(session);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(None).unwrap();
        let result = engine
            .run(
                None,
                "UNWIND range(1, 5000) AS i RETURN i",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(result.fields, ["i"]);
        assert!(result.rows.is_empty(), "RUN enumerated an initial page");
        assert_eq!(engine.deferred_rows(), LAZY_OPEN);
        drop(result);
        assert_eq!(engine.pull(1, false).unwrap(), [vec![PackValue::Int(1)]]);
        engine.take_pull_memory();
        engine.abort().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn finite_discard_crosses_lazy_pages_and_preserves_the_next_row() {
        let (_directory, databases, mut session) = streaming_session(4 << 20);
        let result = run_query(&mut session, "UNWIND range(1, 5000) AS i RETURN i");
        assert!(matches!(result[0], Response::Success(_)), "{result:?}");
        let response = session.handle(Request::Discard {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(2500))]),
        });
        assert!(
            matches!(response.last(), Some(Response::Success(meta)) if meta.iter().any(|(key,value)| key == "has_more" && *value == PackValue::Bool(true))),
            "{response:?}"
        );
        assert_eq!(session.state(), brainwire_bolt::session::State::Streaming);
        drop(response);
        let (count, more, rows) = pull_n(&mut session, 1);
        assert_eq!((count, more), (1, true));
        assert_eq!(rows[0], Response::Record(vec![PackValue::Int(2501)]));
        drop(rows);
        session.handle(Request::Reset);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert_eq!(session.state(), brainwire_bolt::session::State::Ready);
    }

    /// The metadata of the result's last SUCCESS.
    fn summary(session: &mut Session<DbEngine>, query: &str) -> BTreeMap<String, PackValue> {
        let run = run_query(session, query);
        assert!(matches!(run[0], Response::Success(_)), "{query}: {run:?}");
        match pull_n(session, -1).2.pop() {
            Some(Response::Success(meta)) => meta.into_iter().collect(),
            last => panic!("{query}: {last:?}"),
        }
    }

    #[test]
    fn the_summary_says_what_a_query_was_and_what_it_changed() {
        let (_dir, _databases, mut session) = streaming_session(64 << 20);
        for (query, kind, stats) in [
            ("RETURN 1", "r", vec![]),
            (
                "CREATE (:Customer {entity_id: 'a', name: 'x', gone: null})",
                "w",
                vec![
                    ("nodes-created", 1),
                    ("properties-set", 2),
                    ("labels-added", 1),
                ],
            ),
            // The server makes the id of this one up.
            (
                "CREATE (c:Customer {name: 'y'}) RETURN c.name",
                "rw",
                vec![
                    ("nodes-created", 1),
                    ("properties-set", 1),
                    ("labels-added", 1),
                ],
            ),
            ("MERGE (:Customer {entity_id: 'a'})", "w", vec![]),
            (
                "MATCH (c:Customer {entity_id: 'a'}) SET c.name = 'z' REMOVE c.gone",
                "w",
                vec![("properties-set", 1)],
            ),
            (
                "MATCH (c:Customer {entity_id: 'a'}) REMOVE c.name RETURN 1",
                "rw",
                vec![("properties-set", 1)],
            ),
            (
                "MATCH (c:Customer {entity_id: 'a'}) \
                 MERGE (t:Segment {entity_id: 't'}) MERGE (c)-[:IN_SEGMENT]->(t)",
                "w",
                vec![
                    ("nodes-created", 1),
                    ("relationships-created", 1),
                    ("properties-set", 1),
                    ("labels-added", 1),
                ],
            ),
            (
                "MATCH (c:Customer {entity_id: 'a'}), (t:Segment {entity_id: 't'}) \
                 MERGE (c)-[:IN_SEGMENT]->(t)",
                "w",
                vec![],
            ),
            (
                "MATCH (n) DETACH DELETE n",
                "w",
                vec![("nodes-deleted", 3), ("relationships-deleted", 1)],
            ),
            ("MATCH (n) DETACH DELETE n", "w", vec![]),
        ] {
            let summary = summary(&mut session, query);
            assert_eq!(summary["type"], PackValue::String(kind.into()), "{query}");
            assert_eq!(summary["db"], PackValue::String("default".into()));
            let expected = (!stats.is_empty()).then(|| {
                let counts = stats
                    .iter()
                    .map(|(name, n)| (name.to_string(), PackValue::Int(*n)));
                let updates = ("contains-updates".to_owned(), PackValue::Bool(true));
                PackValue::Map(counts.chain([updates]).collect())
            });
            assert_eq!(summary.get("stats"), expected.as_ref(), "{query}");
        }
        let index = "CALL db.createIndex('Customer', 'name')";
        let made = summary(&mut session, index);
        assert_eq!(made["type"], PackValue::String("s".into()));
    }

    #[test]
    fn a_bookmark_names_the_commit_a_write_made_or_a_read_saw() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        let wrote = summary(&mut session, "CREATE (:Customer {entity_id: 'a'})");
        let sequence = databases.get("default").unwrap().commit_sequence().unwrap();
        let expected = PackValue::String(format!("brainwire:default:{sequence}"));
        assert_eq!(wrote["bookmark"], expected);
        assert_eq!(summary(&mut session, "RETURN 1")["bookmark"], expected);

        session.handle(Request::Begin {
            extra: PackValue::Map(vec![(
                "bookmarks".into(),
                PackValue::List(vec![expected.clone()]),
            )]),
        });
        assert!(
            !summary(&mut session, "CREATE (:Customer {entity_id: 'b'})").contains_key("bookmark")
        );
        let commit = session.handle(Request::Commit);
        let next = PackValue::String(format!("brainwire:default:{}", sequence + 1));
        assert!(
            matches!(&commit[0], Response::Success(meta) if meta.contains(&("bookmark".into(), next))),
            "{commit:?}"
        );
    }

    #[test]
    fn explain_answers_with_a_plan_beside_its_rows() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        let field = |plan: &PackValue, name: &str| plan.get(name).cloned().unwrap();
        let query = "EXPLAIN MATCH (c:Customer) WHERE c.name = 'x' RETURN c.name";
        let mut plan = summary(&mut session, query)["plan"].clone();
        let mut operators = 0;
        loop {
            operators += 1;
            assert!(matches!(field(&plan, "operatorType"), PackValue::String(_)));
            assert!(matches!(field(&plan, "args"), PackValue::Map(args) if !args.is_empty()));
            assert_eq!(field(&plan, "identifiers"), PackValue::List(vec![]));
            let PackValue::List(mut children) = field(&plan, "children") else {
                panic!("{plan:?}")
            };
            let Some(child) = children.pop() else { break };
            plan = child;
        }
        run_query(&mut session, query);
        assert_eq!(pull_n(&mut session, -1).0, operators);

        // Two trees, as with a subquery, come under one operator, in order.
        let fields = ["id", "parent", "operator"].map(String::from);
        let row = |id, parent: Option<i64>| {
            let parent = parent.map_or(PackValue::Null, PackValue::Int);
            vec![
                PackValue::Int(id),
                parent,
                PackValue::String(format!("o{id}")),
            ]
        };
        let rows = [row(1, None), row(2, Some(1)), row(3, Some(1)), row(4, None)];
        let (_, root) = super::plan(&fields, &rows).unwrap();
        fn names(plan: &PackValue) -> String {
            let (Some(PackValue::String(name)), Some(PackValue::List(children))) =
                (plan.get("operatorType"), plan.get("children"))
            else {
                panic!("{plan:?}")
            };
            let children: Vec<_> = children.iter().map(names).collect();
            format!("{name}({})", children.join(","))
        }
        assert_eq!(names(&root), "Query(o1(o2(),o3()),o4())");
        let long: Vec<_> = (1..=500)
            .map(|id| row(id, (id > 1).then_some(id - 1)))
            .collect();
        assert!(super::plan(&fields, &long).is_none());

        // EXPLAIN of a write writes nothing.
        let explained = summary(&mut session, "EXPLAIN CREATE (:Customer {entity_id: 'a'})");
        assert!(explained.contains_key("plan") && !explained.contains_key("stats"));
        assert_eq!(
            databases
                .get("default")
                .unwrap()
                .begin()
                .counts()
                .unwrap()
                .map_or(0, |c| c.total_nodes()),
            0
        );
    }

    #[test]
    fn a_write_between_does_not_change_an_open_read() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        seed_customers(&databases, 30, 8);
        let none = || PackValue::Map(vec![]);
        for read in [
            "MATCH (c:Customer) RETURN c.name",
            "MATCH (c:Customer) RETURN c",
            "MATCH (c:Customer) RETURN c ORDER BY c.entity_id",
            "UNWIND range(1, 30) AS i WITH collect(i) AS all UNWIND all AS i RETURN i",
        ] {
            session.handle(Request::Begin { extra: none() });
            run_query(&mut session, read);
            assert_eq!(pull_n(&mut session, 5).0, 5);
            let write = "MATCH (c:Customer) DETACH DELETE c RETURN count(*)";
            let run = run_query(&mut session, write);
            assert!(matches!(run[0], Response::Success(_)), "{read}: {run:?}");
            assert_eq!(pull_n(&mut session, -1).0, 1);
            let batch = session.handle(Request::Pull {
                extra: PackValue::Map(vec![("qid".into(), PackValue::Int(0))]),
            });
            assert!(databases.query_pool().usage().reserved_bytes > 0);
            let rows = batch
                .into_iter()
                .filter(|r| matches!(r, Response::Record(_)))
                .count();
            assert_eq!(rows, 25, "{read}");
            assert!(matches!(
                session.handle(Request::Rollback)[0],
                Response::Success(_)
            ));
            assert_eq!(databases.query_pool().usage().reserved_bytes, 0, "{read}");
        }
    }

    #[test]
    fn an_open_result_that_does_not_fit_fails_the_transaction() {
        let (_dir, databases, mut session) = streaming_session(1 << 20);
        seed_customers(&databases, 60, 32 << 10);
        for read in [
            "MATCH (c:Customer) RETURN c.name",
            "MATCH (c:Customer) RETURN c ORDER BY c.entity_id",
        ] {
            session.handle(Request::Begin {
                extra: PackValue::Map(vec![]),
            });
            run_query(&mut session, read);
            assert_eq!(pull_n(&mut session, 1).0, 1);
            let run = run_query(&mut session, "RETURN 1");
            assert!(
                matches!(&run[0], Response::Failure { message, .. }
                    if message.contains("brainwire.memory")),
                "{read}: {run:?}"
            );
            session.handle(Request::Reset);
            assert_eq!(databases.query_pool().usage().reserved_bytes, 0, "{read}");
        }
    }

    #[test]
    fn discard_and_reset_drop_deferred_rows_and_release_their_reservation() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        seed_customers(&databases, 30, 8);
        run_query(&mut session, "MATCH (c:Customer) RETURN c");
        assert_eq!(pull_n(&mut session, 4).0, 4);
        let discarded: Vec<Response> = session
            .handle(Request::Discard {
                extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
            })
            .into_iter()
            .collect();
        assert!(!discarded.iter().any(|r| matches!(r, Response::Record(_))));
        assert_eq!(session.state(), brainwire_bolt::session::State::Ready);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        run_query(&mut session, "MATCH (c:Customer) RETURN c");
        assert_eq!(pull_n(&mut session, 2).0, 2);
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        session.handle(Request::Reset);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn a_node_result_larger_than_the_query_budget_streams_within_it() {
        // 200 nodes of ~4 KB each: materialized at once they need several times the
        // 400 KB budget, which refused the RUN; a 10-row page fits.
        let budget = 400_000;
        let (_dir, databases, mut session) = streaming_session(budget);
        seed_customers(&databases, 200, 4_000);
        let run = run_query(&mut session, "MATCH (c:Customer) RETURN c");
        assert!(
            matches!(run[0], Response::Success(_)),
            "RUN refused: {:?}",
            run[0]
        );
        let mut records = 0;
        loop {
            let (got, more, page) = pull_n(&mut session, 10);
            assert!(
                !page.iter().any(|r| matches!(r, Response::Failure { .. })),
                "{page:?}"
            );
            records += got;
            if !more {
                break;
            }
        }
        assert_eq!(records, 200);
        let peak = databases.query_pool().usage().peak_bytes;
        assert!(peak <= budget as usize, "peak {peak}");
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn streamed_pages_keep_the_delegated_visibility() {
        use brainwire_core::acl::{NodeAcl, ReadVisibility};
        use brainwire_store::graph::{find_by_entity_id, set_node_acl};
        let (_directory, databases, mut engine) = scoped_engine_fixture();
        engine.set_access(AccessContext::Unrestricted).unwrap();
        engine.begin(None).unwrap();
        engine
            .run(
                None,
                "UNWIND range(1, 12) AS i CREATE (:Customer {entity_id: 'n' + toString(i)})",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        engine.commit().unwrap();
        let database = databases.get("default").unwrap();
        let mut tx = database.begin();
        for i in 1..=12 {
            let id = find_by_entity_id(&tx, &format!("n{i}"), None).unwrap()[0];
            let owner = if i % 3 == 0 { "bob" } else { "alice" };
            set_node_acl(
                &mut tx,
                id,
                &NodeAcl {
                    allow: vec![owner.into()],
                    ..Default::default()
                },
            )
            .unwrap();
        }
        tx.commit().unwrap();
        engine
            .set_access(AccessContext::Authenticated(
                brainwire_bolt::auth::Principal {
                    id: "reader".into(),
                    graphs: BTreeMap::from([("default".into(), GraphAccess::Read)]),
                    instance_admin: false,
                    node_visibility: None,
                    visibility_delegate: true,
                },
            ))
            .unwrap();
        engine
            .begin_delegated(
                None,
                true,
                None,
                ReadVisibility {
                    principals: vec!["bob".into()],
                    ..Default::default()
                },
            )
            .unwrap();
        let result = engine
            .run(None, "MATCH (c:Customer) RETURN c", &PackValue::Map(vec![]))
            .unwrap();
        // Entity rows: handles, materialized page by page (any rows at RUN count too).
        let mut rows = result.rows;
        while engine.deferred_rows() > 0 {
            rows.extend(engine.pull(3, false).unwrap());
        }
        let mut seen = vec![];
        for row in rows {
            let PackValue::Struct { fields, .. } = &row[0] else {
                panic!("node expected")
            };
            let PackValue::Map(props) = &fields[2] else {
                panic!("properties expected")
            };
            assert!(!props.iter().any(|(k, _)| k.starts_with("acl_")));
            let entity = props.iter().find(|(k, _)| k == "entity_id").unwrap();
            seen.push(entity.1.clone());
        }
        assert_eq!(engine.deferred_rows(), 0);
        seen.sort_by_key(|v| format!("{v:?}"));
        assert_eq!(
            seen,
            ["n12", "n3", "n6", "n9"].map(|s| PackValue::String(s.into()))
        );
        // A commit number would tell this reader when others write.
        assert_eq!(engine.commit().unwrap(), None);
    }

    #[test]
    fn small_pulls_do_not_accumulate_prefetched_pages() {
        let (_dir, databases, session) = streaming_session(10_000);
        drop(session);
        let database = databases.get("default").unwrap();
        let transaction = QueryTransaction::begin_with_limits(
            &database,
            brainwire_cypher::ExecutionLimits {
                memory_bytes: 10_000,
                timeout: None,
            },
        )
        .unwrap();
        let lease = transaction.output_memory_lease();
        let (send, produced) = mpsc::channel();
        for _ in 0..20 {
            let page = (0..3)
                .map(|_| {
                    (
                        vec![PackValue::Int(1)],
                        lease.reserve_output(100).unwrap(),
                        100,
                    )
                })
                .collect();
            send.send(Produced::Page(page)).unwrap();
        }
        send.send(Produced::Done).unwrap();
        drop(send);
        let mut lazy = LazyRows {
            produced,
            stop: Default::default(),
            buffer: Default::default(),
            bytes: 0,
            page_limit: 300,
            open: true,
            failure: None,
        };
        for _ in 0..60 {
            lazy.fill(1);
            assert!(
                lazy.bytes <= 600,
                "prefetch grew while consuming one row: {}",
                lazy.bytes
            );
            let (rows, _, memory, _) = lazy.take(1);
            assert_eq!(rows.len(), 1);
            drop(memory);
        }
        lazy.fill(1);
        assert!(!lazy.open);
    }

    #[test]
    fn rows_that_stop_without_an_end_are_not_the_whole_answer() {
        let (send, produced) = mpsc::channel();
        send.send(Produced::Page(vec![])).unwrap();
        drop(send);
        let mut lazy = LazyRows {
            produced,
            stop: Default::default(),
            buffer: Default::default(),
            bytes: 0,
            page_limit: 300,
            open: true,
            failure: None,
        };
        lazy.fill(10);
        assert!(lazy.failure.is_some());
    }

    // -- lazy results (docs/design/lazy-executor.md) --

    #[test]
    fn a_large_parallel_entity_result_can_be_pulled_and_discarded_with_bounded_memory() {
        if std::thread::available_parallelism().map_or(1, |n| n.get()) < 2 {
            return;
        }
        let budget = 8 << 20;
        let (_directory, databases, mut session) = streaming_session(budget);
        let database = databases.get("default").unwrap();
        for start in (0..60_000).step_by(5_000) {
            brainwire_cypher::execute(&database, &format!("UNWIND range({start}, {}) AS i CREATE (:Customer {{entity_id:'parallel-' + i, name:'item'}})", start + 4_999), &BTreeMap::new()).unwrap();
        }
        // A no-match parallel RUN returns fields before PULL enumerates its result,
        // so RESET can cancel the producer even though it has emitted no records.
        let empty_query = "MATCH (n:Customer) WHERE n.name = 'missing' RETURN n";
        let mut direct = DbEngine::new(Arc::clone(&databases), "default".into());
        direct.begin(None).unwrap();
        let header = direct
            .run(None, empty_query, &PackValue::Map(vec![]))
            .unwrap();
        assert!(header.rows.is_empty());
        assert_eq!(
            direct.deferred_rows(),
            LAZY_OPEN,
            "RUN enumerated the empty parallel scan before reporting its fields"
        );
        drop(header);
        direct.abort().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        drop(direct);
        // The system starts only so many threads: none; the worker; also the producer; also one
        // of the scan. Each time that is an error to try again, and nothing stays behind.
        for threads in 0..4 {
            let mut short = DbEngine::new(Arc::clone(&databases), "default".into());
            assert!(short.set_access(AccessContext::Unrestricted).is_ok());
            assert!(short.abort().is_ok(), "needs no thread");
            let before = brainwire_core::threads::refused_total();
            brainwire_core::threads::allow_only(threads);
            let answer = short.begin(None).and_then(|()| {
                short.run(None, "MATCH (n:Customer) RETURN n", &PackValue::Map(vec![]))?;
                short.pull(60_000, false)
            });
            brainwire_core::threads::allow_only(usize::MAX);
            let Err(error) = answer else {
                panic!("an answer without its threads");
            };
            assert_eq!(error.code, brainwire_core::threads::NO_THREADS, "{threads}");
            assert!(brainwire_core::threads::refused_total() > before);
            short.abort().unwrap();
            drop(short);
            assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        }
        let header = run_query(&mut session, empty_query);
        assert!(matches!(header[0], Response::Success(_)), "{header:?}");
        session.handle(Request::Reset);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert!(matches!(
            run_query(&mut session, empty_query)[0],
            Response::Success(_)
        ));
        assert_eq!(
            (pull_n(&mut session, -1).0, session.state()),
            (0, brainwire_bolt::session::State::Ready)
        );
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        let result = run_query(&mut session, "MATCH (n:Customer) RETURN n");
        assert!(matches!(result[0], Response::Success(_)), "{result:?}");
        let (count, more, page) = pull_n(&mut session, 1);
        assert_eq!(count, 1);
        assert!(more);
        drop(page);
        let result = session.handle(Request::Discard {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        assert!(
            matches!(result.last(), Some(Response::Success(_))),
            "{result:?}"
        );
        drop(result);
        assert_eq!(session.state(), brainwire_bolt::session::State::Ready);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert!(databases.query_pool().usage().peak_bytes <= budget as usize);
        let result = run_query(&mut session, "MATCH (n:Customer) RETURN n");
        assert!(matches!(result[0], Response::Success(_)), "{result:?}");
        let held = session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(1))]),
        });
        assert!(held.iter().any(|item| matches!(item, Response::Record(_))));
        let reset = session.handle(Request::Reset);
        assert!(matches!(reset.last(), Some(Response::Success(_))));
        drop(reset);
        assert!(databases.query_pool().usage().reserved_bytes > 0);
        drop(held);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn parallel_entity_pages_flush_over_bolt_for_large_and_unlimited_pulls() {
        use std::io::{Read, Write};
        if std::thread::available_parallelism().map_or(1, |n| n.get()) < 2 {
            return;
        }
        let budget = 4 << 20;
        let (_directory, databases, session) = streaming_session(budget);
        drop(session);
        let database = databases.get("default").unwrap();
        for start in (0..60_000).step_by(5_000) {
            brainwire_cypher::execute(&database, &format!("UNWIND range({start}, {}) AS i CREATE (:Customer {{entity_id:'wire-parallel-' + i, name:$name}})", start + 4_999), &BTreeMap::from([("name".into(), Value::Str("x".repeat(200)))])).unwrap();
        }
        let (address, listening) = std::sync::mpsc::channel();
        let (stop, stopping) = tokio::sync::oneshot::channel::<()>();
        let server_databases = Arc::clone(&databases);
        let server = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                address.send(listener.local_addr().unwrap()).unwrap();
                brainwire_bolt::server::serve_until(
                    listener,
                    move || DbEngine::new(Arc::clone(&server_databases), "default".into()),
                    brainwire_bolt::server::ConnectionLimits::default(),
                    AuthMode::AllowAll,
                    async {
                        let _ = stopping.await;
                    },
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
            });
        });
        let mut wire =
            std::net::TcpStream::connect(listening.recv_timeout(Duration::from_secs(5)).unwrap())
                .unwrap();
        wire.set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        wire.set_write_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let mut handshake = [0u8; 20];
        handshake[..4].copy_from_slice(&brainwire_bolt::handshake::MAGIC);
        handshake[4..8].copy_from_slice(&[0, 0, 4, 5]);
        wire.write_all(&handshake).unwrap();
        let mut version = [0; 4];
        wire.read_exact(&mut version).unwrap();
        assert_eq!(version, [0, 0, 4, 5]);
        fn send(wire: &mut std::net::TcpStream, tag: u8, fields: Vec<PackValue>) {
            let mut payload = Vec::new();
            brainwire_bolt::packstream::pack(&PackValue::Struct { tag, fields }, &mut payload);
            wire.write_all(&brainwire_bolt::chunk::encode_message(&payload))
                .unwrap();
        }
        fn receive(wire: &mut std::net::TcpStream) -> PackValue {
            let mut payload = Vec::new();
            loop {
                let mut size = [0; 2];
                wire.read_exact(&mut size).unwrap();
                let size = u16::from_be_bytes(size) as usize;
                if size == 0 {
                    if payload.is_empty() {
                        continue;
                    }
                    break;
                }
                assert!(payload.len() + size <= 1 << 20);
                let offset = payload.len();
                payload.resize(offset + size, 0);
                wire.read_exact(&mut payload[offset..]).unwrap();
            }
            brainwire_bolt::packstream::unpack(&mut payload.as_slice()).unwrap()
        }
        for tag in [0x01, 0x6a] {
            send(&mut wire, tag, vec![PackValue::Map(vec![])]);
            assert!(matches!(
                receive(&mut wire),
                PackValue::Struct { tag: 0x70, .. }
            ));
        }
        send(
            &mut wire,
            0x10,
            vec![
                PackValue::String("MATCH (n:Customer) RETURN n".into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        );
        assert!(matches!(
            receive(&mut wire),
            PackValue::Struct { tag: 0x70, .. }
        ));
        let mut total = 0;
        for (n, expected) in [(1000, 1000), (-1, 59_000)] {
            send(
                &mut wire,
                0x3f,
                vec![PackValue::Map(vec![("n".into(), PackValue::Int(n))])],
            );
            let mut records = 0;
            loop {
                match receive(&mut wire) {
                    PackValue::Struct { tag: 0x71, .. } => records += 1,
                    PackValue::Struct { tag: 0x70, fields } => {
                        assert_eq!(
                            fields[0].get("has_more"),
                            if n == 1000 {
                                Some(&PackValue::Bool(true))
                            } else {
                                None
                            }
                        );
                        break;
                    }
                    other => panic!("unexpected wire response: {other:?}"),
                }
            }
            assert_eq!(records, expected);
            total += records;
        }
        assert_eq!(total, 60_000);
        drop(wire);
        stop.send(()).unwrap();
        server.join().unwrap();
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
        assert!(databases.query_pool().usage().peak_bytes <= budget as usize);
    }

    #[test]
    fn a_scalar_result_larger_than_the_query_budget_streams_lazily() {
        // 200 names of 4 KB: the eager path materialized all 800 KB of strings at RUN
        // and refused it against a 400 KB budget; produced lazily, pages fit.
        let budget = 400_000;
        for pull_size in [1, 10] {
            let (_dir, databases, mut session) = streaming_session(budget);
            seed_customers(&databases, 200, 4_000);
            let run = run_query(&mut session, "MATCH (c:Customer) RETURN c.name AS name");
            assert!(
                matches!(run[0], Response::Success(_)),
                "RUN refused: {:?}",
                run[0]
            );
            let mut records = 0;
            loop {
                let (got, more, page) = pull_n(&mut session, pull_size);
                assert!(
                    !page.iter().any(|r| matches!(r, Response::Failure { .. })),
                    "{page:?}"
                );
                records += got;
                if !more {
                    break;
                }
            }
            assert_eq!(records, 200);
            assert_eq!(session.state(), brainwire_bolt::session::State::Ready);
            assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
            assert!(databases.query_pool().usage().peak_bytes <= budget as usize);
        }
    }

    #[test]
    fn lazy_page_accounting_survives_reset_until_the_response_is_dropped() {
        let (_dir, databases, mut session) = streaming_session(400_000);
        seed_customers(&databases, 200, 4_000);
        run_query(&mut session, "MATCH (c:Customer) RETURN c.name AS name");
        let page = session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(10))]),
        });
        assert!(page.iter().any(|r| matches!(r, Response::Record(_))));
        session.handle(Request::Reset);
        let held = databases.query_pool().usage().reserved_bytes;
        assert!(held >= 10 * 4_000, "response lost its accounting: {held}");
        drop(page);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn unlimited_direct_pull_refuses_accumulation_and_releases_after_reset() {
        let (_dir, databases, mut session) = streaming_session(400_000);
        seed_customers(&databases, 200, 4_000);
        run_query(&mut session, "MATCH (c:Customer) RETURN c.name AS name");
        let batch = session.handle(Request::Pull {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        assert!(batch.iter().any(|r| matches!(r, Response::Failure { code, .. } if code == brainwire_bolt::session::MEMORY_LIMIT)), "an unconsumed materialized batch must respect the pool");
        assert!(databases.query_pool().usage().reserved_bytes <= 400_000);
        session.handle(Request::Reset);
        drop(batch);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn a_discarded_lazy_result_stops_and_the_transaction_keeps_working() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        seed_customers(&databases, 2_500, 8);
        session.handle(Request::Begin {
            extra: PackValue::Map(vec![]),
        });
        run_query(&mut session, "MATCH (c:Customer) RETURN c.entity_id AS id");
        let (got, more, _) = pull_n(&mut session, 10);
        assert_eq!((got, more), (10, true));
        // DISCARD stops the producer mid-result; the transaction goes on writing.
        session.handle(Request::Discard {
            extra: PackValue::Map(vec![("n".into(), PackValue::Int(-1))]),
        });
        let write = run_query(&mut session, "CREATE (:Customer {entity_id: 'late'})");
        assert!(matches!(write[0], Response::Success(_)), "{write:?}");
        assert_eq!(pull_n(&mut session, -1).0, 0);
        let commit: Vec<Response> = session.handle(Request::Commit).into_iter().collect();
        assert!(matches!(commit[0], Response::Success(_)), "{commit:?}");
        run_query(&mut session, "MATCH (c:Customer) RETURN c.entity_id AS id");
        let mut records = 0;
        loop {
            let (got, more, _) = pull_n(&mut session, 1000);
            records += got;
            if !more {
                break;
            }
        }
        assert_eq!(records, 2_501);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }

    #[test]
    fn an_error_after_a_lazy_run_answered_fails_the_pull_and_reset_recovers() {
        let (_dir, databases, mut session) = streaming_session(64 << 20);
        session.handle(Request::Begin {
            extra: PackValue::Map(vec![]),
        });
        assert!(matches!(
            run_query(
                &mut session,
                "CREATE (:Customer {entity_id:'pending-lazy-error'})"
            )[0],
            Response::Success(_)
        ));
        assert_eq!(pull_n(&mut session, -1).0, 0);
        // Once fields exist, even a first-page execution error belongs to PULL.
        let early = run_query(&mut session, "UNWIND [1, 2, 'a'] AS x RETURN abs(x) AS y");
        assert!(matches!(early[0], Response::Success(_)), "{early:?}");
        let (_, _, failure) = pull_n(&mut session, -1);
        assert!(
            matches!(failure.last(), Some(Response::Failure { .. })),
            "{failure:?}"
        );
        session.handle(Request::Reset);
        assert_eq!(
            databases.get("default").unwrap().stats().unwrap().nodes,
            0,
            "PULL failure left prior writes visible"
        );
        // After 2,000 good rows the RUN has answered; the error arrives on a PULL.
        let run = run_query(
            &mut session,
            "UNWIND range(1, 2000) + ['a'] AS x RETURN abs(x) AS y",
        );
        assert!(matches!(run[0], Response::Success(_)), "{run:?}");
        let mut failed = false;
        for _ in 0..10 {
            let (_, more, page) = pull_n(&mut session, 500);
            if matches!(page.last(), Some(Response::Failure { .. })) {
                failed = true;
                break;
            }
            assert!(more, "the stream ended without the error");
        }
        assert!(failed);
        session.handle(Request::Reset);
        let again = run_query(&mut session, "RETURN 1 AS one");
        assert!(matches!(again[0], Response::Success(_)), "{again:?}");
        assert_eq!(pull_n(&mut session, -1).0, 1);
        assert_eq!(databases.query_pool().usage().reserved_bytes, 0);
    }
}
