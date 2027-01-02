//! One Bolt transaction on a read-only virtual graph.
//!
//! The worker owns the transaction like it owns a stored one. A RUN streams its result in pages
//! ([`VirtualTxn::start`]): RUN waits for the first page and PULL for the next ones, each on a
//! scoped thread so this thread can watch the deadlines and the command channel and interrupt
//! DuckDB. Only the pages in flight are reserved from the query pool, never the whole result.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use brainwire_bolt::auth::AccessContext;
use brainwire_bolt::packstream::PackValue;
use brainwire_bolt::session::{EngineError, OutputMemory, QueryResult};
use brainwire_core::acl::ReadVisibility;
use brainwire_cypher::exec::QueryOutputLease;
use brainwire_cypher::{explain_prefix, ExternalQueryBudget, QueryAccess, QueryOutput};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::{Page, Streaming, VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::SnapshotSpec;

use super::{
    already_active, described, error, execution_error, expired_transaction, forbidden,
    output_to_bolt, params_from_pack, plan, timeout_error, Command, PulledRows, RunAdmission,
    LAZY_OPEN, LAZY_PAGE, NONE,
};
use crate::databases::Databases;

/// How often the worker looks for a deadline or a command while a query runs.
const WATCH_SLICE: Duration = Duration::from_millis(10);

fn virtual_error(e: VirtualError) -> EngineError {
    match e {
        VirtualError::Memory(e) | VirtualError::Procedure(e) => execution_error(e),
        e => error(e.code(), e.to_string()),
    }
}

/// Codes whose message can quote source text: values of rows (overflow and conversion errors
/// that may have read a hidden row, H1), paths, hosts and statements (M6).
const SOURCE_DETAIL: [&str; 5] = [
    "Neo.ClientError.Statement.TypeError",
    "Neo.ClientError.Statement.ArithmeticError",
    "Neo.ClientError.Statement.ArgumentError",
    "Neo.TransientError.General.DatabaseUnavailable",
    "Neo.DatabaseError.General.UnknownError",
];

/// The error a reader under row visibility receives: its code, and a fixed message with an id
/// that names the detail in the server log. Unrestricted readers get the detail.
fn for_reader(e: EngineError, restricted: bool) -> EngineError {
    if !restricted || !SOURCE_DETAIL.contains(&e.code.as_str()) {
        return e;
    }
    let id = uuid::Uuid::new_v4();
    eprintln!(
        "virtual graph error {id} (restricted reader): {}: {}",
        e.code, e.message
    );
    error(
        &e.code,
        format!("the virtual graph source could not run this query (error id {id})"),
    )
}

/// Runs `work` on a scoped thread and returns its value. A command that arrives meanwhile (the
/// session is discarding), `gone` (its client left or sent RESET) or a passed deadline sets `cancel` and interrupts
/// DuckDB until `work` returns; the command is handed back, and `true` says it was interrupted.
fn watched<T: Send>(
    receiver: &mpsc::Receiver<Command>,
    deadlines: [Option<Instant>; 2],
    cancel: &AtomicBool,
    gone: &AtomicBool,
    interrupt: &duckdb::InterruptHandle,
    work: impl FnOnce() -> T + Send,
) -> Result<(T, bool, Option<Command>), VirtualError> {
    let mut pending = None;
    let mut interrupted = false;
    let value = std::thread::scope(|scope| {
        let (done, finished) = mpsc::channel();
        let started = brainwire_core::threads::spawn_scoped(scope, move || {
            let _ = done.send(work());
        });
        if let Err(refused) = started {
            return Err(VirtualError::Procedure(refused.into()));
        }
        Ok(loop {
            match finished.recv_timeout(WATCH_SLICE) {
                Ok(value) => break Some(value),
                Err(RecvTimeoutError::Timeout) => {}
                // The work panicked: the scope resumes the panic.
                Err(RecvTimeoutError::Disconnected) => break None,
            }
            if !interrupted {
                let now = Instant::now();
                if gone.load(Ordering::Acquire) || deadlines.iter().flatten().any(|d| now >= *d) {
                    interrupted = true;
                } else {
                    match receiver.try_recv() {
                        Ok(command) => {
                            pending = Some(command);
                            interrupted = true;
                        }
                        Err(TryRecvError::Disconnected) => interrupted = true,
                        Err(TryRecvError::Empty) => {}
                    }
                }
            }
            if interrupted {
                cancel.store(true, Ordering::Release);
                // Sent on every slice until the work returns: DuckDB clears the flag when it
                // prepares and when it starts a query, so one interrupt sent just before either
                // is lost. Interrupting an interrupted query is harmless.
                interrupt.interrupt();
            }
        })
    })?;
    Ok((
        value.expect("the watched work panicked"),
        interrupted,
        pending,
    ))
}

/// The result of the last RUN while the producer still reads the source.
struct Live {
    stream: Streaming,
    interrupt: Arc<duckdb::InterruptHandle>,
    cancel: Arc<AtomicBool>,
    /// The query's deadline when it started; see [`Live::deadline`].
    started_deadline: Option<Instant>,
}

impl Live {
    /// The query's deadline, moved by the time the producer spent blocked handing pages over
    /// (waiting for the client), exactly as the producer moves its own: time it spends
    /// computing the next page while the client is idle still counts.
    fn deadline(&self) -> Option<Instant> {
        self.started_deadline.map(|d| d + self.stream.waited())
    }
}

/// The transaction and the result being read from it. While the producer runs it owns the
/// transaction; it comes back when the result ends or is discarded.
struct Results {
    /// The session's client left or sent RESET.
    gone: Arc<AtomicBool>,
    txn: Option<VirtualTxn>,
    live: Option<Live>,
    /// Rows received and not yet pulled, each holding its page's lease.
    rows: VecDeque<(Vec<PackValue>, Arc<QueryOutputLease>)>,
    /// The result reached its query deadline while the client was idle: the next PULL fails.
    timed_out: bool,
}

impl Results {
    fn open(&self) -> bool {
        self.live.is_some() || !self.rows.is_empty() || self.timed_out
    }

    /// Ends the result if its query deadline passed while the client was idle: the producer was
    /// computing the next page, not waiting. The next PULL reports the timeout.
    fn expire_if_late(&mut self) {
        if self
            .live
            .as_ref()
            .and_then(Live::deadline)
            .is_some_and(|d| Instant::now() >= d)
        {
            self.discard();
            self.timed_out = true;
        }
    }

    /// Takes the transaction back once the stream returned its end or an error. A producer that
    /// panicked loses the transaction: its failure ends it.
    fn finish(&mut self) -> Result<(), EngineError> {
        if let Some(live) = self.live.take() {
            self.txn = Some(live.stream.finish().map_err(virtual_error)?);
        }
        Ok(())
    }

    /// Drops the current result, read or not, stopping the producer (DuckDB interrupted). A
    /// producer that panicked loses the transaction.
    fn discard(&mut self) {
        if let Some(live) = self.live.take() {
            self.txn = live.stream.stop();
        }
        self.rows.clear();
        self.timed_out = false;
    }

    /// Starts `query` and waits for its first page.
    // `VirtualTxn::start` hands the transaction back with its error.
    #[allow(clippy::result_large_err)]
    fn start(
        &mut self,
        receiver: &mpsc::Receiver<Command>,
        databases: &Databases,
        deadline: Option<Instant>,
        query: &str,
        params: &std::collections::BTreeMap<String, brainwire_core::value::Value>,
    ) -> (Result<Vec<String>, EngineError>, Option<Command>) {
        let mut limits = databases.query_limits();
        if let Some(deadline) = deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            limits.timeout = Some(
                limits
                    .timeout
                    .map_or(remaining, |server| server.min(remaining)),
            );
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let budget =
            match ExternalQueryBudget::begin(&limits, &databases.query_pool(), Arc::clone(&cancel))
            {
                Ok(budget) => budget,
                Err(e) => return (Err(execution_error(e)), None),
            };
        // Both move into the producer: the watch needs its own copies.
        let query_deadline = budget.deadline();
        let Some(txn) = self.txn.take() else {
            return (Err(transaction_lost()), None);
        };
        let interrupt = txn.interrupt_handle();
        let watched = watched(
            receiver,
            [query_deadline, deadline],
            &cancel,
            &self.gone,
            &interrupt,
            move || txn.start(query, params, budget, LAZY_PAGE),
        );
        let (started, interrupted, pending) = match watched {
            Ok(watched) => watched,
            // The transaction went with the thread that did not start.
            Err(refused) => return (Err(virtual_error(refused)), None),
        };
        let stream = match started {
            Ok(stream) if interrupted => {
                self.txn = stream.stop();
                let e = match pending {
                    Some(_) => interruption(true),
                    None => expired(query_deadline),
                };
                return (Err(e), pending);
            }
            Ok(stream) => stream,
            Err((txn, e)) => {
                self.txn = Some(txn);
                let e = match e {
                    _ if pending.is_some() => interruption(true),
                    VirtualError::Cancelled if interrupted => expired(query_deadline),
                    e => virtual_error(e),
                };
                return (Err(e), pending);
            }
        };
        let fields = stream.fields().to_vec();
        self.live = Some(Live {
            stream,
            interrupt,
            cancel,
            started_deadline: query_deadline,
        });
        let (filled, pending) = self.fill(1, receiver, deadline);
        (filled.map(|()| fields), pending)
    }

    /// Receives pages until `n` rows are buffered or the result ends. An error ends the result.
    fn fill(
        &mut self,
        n: usize,
        receiver: &mpsc::Receiver<Command>,
        deadline: Option<Instant>,
    ) -> (Result<(), EngineError>, Option<Command>) {
        while self.rows.len() < n {
            let Some(live) = self.live.as_mut() else {
                break;
            };
            let live_deadline = live.deadline();
            let stream = &mut live.stream;
            let watched = watched(
                receiver,
                [live_deadline, deadline],
                &live.cancel,
                &self.gone,
                &live.interrupt,
                || stream.next(),
            );
            let (item, interrupted, pending) = match watched {
                Ok(watched) => watched,
                Err(refused) => {
                    self.discard();
                    return (Err(virtual_error(refused)), None);
                }
            };
            // The query's own deadline is never later than the transaction's, so when both have
            // passed the query is the one that ran out, as on a stored graph.
            let item = match item {
                _ if pending.is_some() => Err(interruption(true)),
                // The producer's own error, including the query deadline it saw itself.
                Err(e) if !matches!(e, VirtualError::Cancelled) => Err(virtual_error(e)),
                Err(_) => Err(expired(live_deadline)),
                Ok(_) if passed(deadline) => Err(timeout_error()),
                Ok(_) if interrupted => Err(expired(live_deadline)),
                ok => ok.map_err(virtual_error),
            };
            match item {
                Ok(Some(page)) => {
                    // A short page is the last one: the producer has already ended.
                    let last = page.rows.len() < LAZY_PAGE;
                    if let Err(e) = self.absorb(page) {
                        self.discard();
                        return (Err(e), pending);
                    }
                    if !last {
                        continue;
                    }
                    // A short page is only ever the last; anything after it would be lost.
                    let end = self.live.as_mut().map(|live| live.stream.next());
                    if let Some(end @ (Ok(Some(_)) | Err(_))) = end {
                        self.discard();
                        let e = match end {
                            Err(e) => virtual_error(e),
                            _ => error(
                                "Neo.DatabaseError.General.UnknownError",
                                "a virtual result continued after its last page",
                            ),
                        };
                        return (Err(e), pending);
                    }
                    if let Err(e) = self.finish() {
                        self.rows.clear();
                        return (Err(e), pending);
                    }
                }
                Ok(None) => {
                    if let Err(e) = self.finish() {
                        self.rows.clear();
                        return (Err(e), pending);
                    }
                }
                Err(e) => {
                    self.discard();
                    return (Err(e), pending);
                }
            }
        }
        (Ok(()), None)
    }

    fn absorb(&mut self, page: Page) -> Result<(), EngineError> {
        let lease = Arc::new(page.lease);
        let rows = output_to_bolt(QueryOutput {
            fields: vec![],
            rows: page.rows,
        })?
        .rows;
        self.rows
            .extend(rows.into_iter().map(|row| (row, Arc::clone(&lease))));
        Ok(())
    }

    /// Up to `n` buffered rows, their memory, and what is left (`LAZY_OPEN` while more may come).
    fn take(&mut self, n: usize) -> (Vec<Vec<PackValue>>, Option<OutputMemory>, usize) {
        let mut rows = Vec::new();
        let mut leases: Vec<Arc<QueryOutputLease>> = Vec::new();
        for (row, lease) in self.rows.drain(..n.min(self.rows.len())) {
            if !leases.last().is_some_and(|last| Arc::ptr_eq(last, &lease)) {
                leases.push(lease);
            }
            rows.push(row);
        }
        let memory = (!leases.is_empty()).then(|| OutputMemory::new(leases));
        let left = if self.open() { LAZY_OPEN } else { 0 };
        (rows, memory, left)
    }

    /// Answers a PULL from the current result.
    fn pull(
        &mut self,
        n: usize,
        discard: bool,
        receiver: &mpsc::Receiver<Command>,
        deadline: Option<Instant>,
    ) -> (Result<PulledRows, EngineError>, Option<Command>) {
        if !self.open() {
            let e = error(
                "Neo.ClientError.Request.Invalid",
                "no deferred rows to pull",
            );
            return (Err(e), None);
        }
        if std::mem::take(&mut self.timed_out) {
            return (Err(virtual_error(VirtualError::TimedOut)), None);
        }
        if discard && n == LAZY_OPEN {
            self.discard();
            return (Ok((vec![], 0, None, 0)), None);
        }
        // One page at a time, also when discarding: the session asks again for the rest.
        let n = n.min(LAZY_PAGE);
        let (filled, pending) = self.fill(n, receiver, deadline);
        if let Err(e) = filled {
            return (Err(e), pending);
        }
        let (rows, memory, left) = self.take(n);
        let consumed = rows.len();
        let pulled = if discard {
            (vec![], left, None, consumed)
        } else {
            (rows, left, memory, consumed)
        };
        (Ok(pulled), pending)
    }
}

/// A RUN after a result producer panicked: the transaction went with it.
fn transaction_lost() -> EngineError {
    error(
        "Neo.ClientError.Transaction.TransactionNotFound",
        "the transaction ended with a failed result; roll it back",
    )
}

/// The error of a page the worker interrupted: a command arrived, or a deadline passed.
fn passed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// The timeout for a run the watch interrupted on a deadline: the query's own when it has
/// passed (it is never later than the transaction's), else the transaction's.
fn expired(query_deadline: Option<Instant>) -> EngineError {
    if passed(query_deadline) {
        virtual_error(VirtualError::TimedOut)
    } else {
        timeout_error()
    }
}

fn interruption(by_command: bool) -> EngineError {
    if by_command {
        virtual_error(VirtualError::Cancelled)
    } else {
        timeout_error()
    }
}

/// `tx_metadata.brainwire_snapshot`: a version or a date.
pub(super) fn snapshot(value: PackValue) -> Result<SnapshotSpec, EngineError> {
    SnapshotSpec::from_value(&super::value_from_pack(value, 0)?)
        .map_err(|e| error("Neo.ClientError.Statement.ArgumentError", e))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn serve(
    receiver: &mpsc::Receiver<Command>,
    databases: &Databases,
    graph: &VirtualGraph,
    query_access: QueryAccess,
    // Who reads, and the snapshot of a DuckLake source.
    (visibility, at): (Option<ReadVisibility>, SnapshotSpec),
    deadline: Option<Instant>,
    name: &str,
    access: &mut AccessContext,
    admission: &RunAdmission,
    reply: mpsc::Sender<Result<(), EngineError>>,
) {
    if deadline.is_some_and(|d| Instant::now() >= d) {
        let _ = reply.send(Err(timeout_error()));
        return;
    }
    let restricted = visibility.is_some();
    let txn = match graph.begin_at(visibility.as_ref(), at) {
        Ok(txn) => txn.with_access(query_access),
        Err(e) => {
            let _ = reply.send(Err(for_reader(virtual_error(e), restricted)));
            return;
        }
    };
    let _ = reply.send(Ok(()));
    let mut results = Results {
        gone: Arc::clone(&admission.gone),
        txn: Some(txn),
        live: None,
        rows: VecDeque::new(),
        timed_out: false,
    };
    let mut pending: Option<Command> = None;
    loop {
        let command = match pending.take() {
            Some(command) => command,
            // Also wakes at an open result's query deadline, which passes only while its
            // producer computes; the client may be idle meanwhile.
            None => loop {
                let wake = [deadline, results.live.as_ref().and_then(Live::deadline)]
                    .into_iter()
                    .flatten()
                    .min();
                let received = match wake {
                    Some(wake) => {
                        receiver.recv_timeout(wake.saturating_duration_since(Instant::now()))
                    }
                    None => receiver.recv().map_err(|_| RecvTimeoutError::Disconnected),
                };
                match received {
                    Ok(command) => break command,
                    Err(RecvTimeoutError::Timeout) => {
                        if deadline.is_some_and(|d| Instant::now() >= d) {
                            drop(results);
                            expired_transaction(receiver, access, None, ());
                            return;
                        }
                        results.expire_if_late();
                    }
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            },
        };
        if deadline.is_some_and(|d| Instant::now() >= d) {
            drop(results);
            expired_transaction(receiver, access, Some(command), ());
            return;
        }
        // As on a stored graph, anything but PULL or a check ends an open result unread.
        if !matches!(command, Command::Pull(..) | Command::Check(_)) {
            results.discard();
        }
        match command {
            Command::SetAccess(next, reply) => {
                *access = next;
                let _ = reply.send(Ok(()));
                return;
            }
            Command::Run(requested, query, params, reply) => {
                if requested.as_deref().is_some_and(|r| r != name) {
                    let _ = reply.send(Err(forbidden()));
                    return;
                }
                let params = admission
                    .admit(deadline, None)
                    .and_then(|()| params_from_pack(params));
                let (started, interrupting) = match params {
                    Err(e) => (Err(e), None),
                    Ok(params) => results.start(receiver, databases, deadline, &query, &params),
                };
                let result = started.map(|fields| {
                    // A result that already ended is answered whole, as before paging.
                    let (rows, memory, left) = if results.live.is_none() {
                        results.take(usize::MAX)
                    } else {
                        (vec![], None, LAZY_OPEN)
                    };
                    let plan = explain_prefix(&query).and_then(|_| plan(&fields, &rows));
                    let result = QueryResult {
                        memory,
                        fields,
                        rows,
                        summary: plan.into_iter().collect(),
                    };
                    (described(result, name, "r", NONE), left)
                });
                let _ = reply.send(result.map_err(|e| for_reader(e, restricted)));
                pending = interrupting;
            }
            Command::Pull(n, discard, reply) => {
                let (pulled, interrupting) = results.pull(n, discard, receiver, deadline);
                let _ = reply.send(pulled.map_err(|e| for_reader(e, restricted)));
                pending = interrupting;
            }
            Command::Check(reply) => {
                let _ = reply.send(Ok(()));
            }
            // Rows of a virtual graph come with leases of their own.
            Command::Hold(_, reply) => {
                let _ = reply.send(Ok(None));
            }
            Command::Commit(reply) => {
                let _ = reply.send(Ok(None));
                return;
            }
            Command::Abort(reply) => {
                let _ = reply.send(Ok(()));
                return;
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

#[cfg(test)]
mod tests {
    use super::super::DbEngine;
    use super::virtual_error;
    use crate::databases::Databases;
    use brainwire_bolt::packstream::PackValue;
    use brainwire_bolt::session::QueryEngine;
    use brainwire_virtual::error::VirtualError;
    use std::sync::Arc;

    /// Bolt failure codes: drivers retry `TransientError`, so a mapping error must not be one.
    #[test]
    fn a_mapping_error_reaches_bolt_as_a_client_error() {
        let mapping = virtual_error(VirtualError::Mapping("bad mapping".into()));
        assert_eq!(mapping.code, "Neo.ClientError.Statement.ArgumentError");
        let source = virtual_error(VirtualError::Source("unreachable".into()));
        assert_eq!(
            source.code,
            "Neo.TransientError.General.DatabaseUnavailable"
        );
    }

    /// H1/M6: a restricted reader never receives source text: values, paths or hosts.
    #[test]
    fn a_restricted_reader_gets_a_fixed_source_error_with_an_id() {
        use super::for_reader;
        let leak = "Out of Range Error: Overflow in multiplication of INT64 (731942 * 4)! \
                    at s3://bucket/path host=db.internal";
        for e in [
            VirtualError::Arithmetic(leak.into()),
            VirtualError::TypeMismatch(leak.into()),
            VirtualError::Source(leak.into()),
            VirtualError::Warehouse(leak.into()),
        ] {
            let open = for_reader(virtual_error(e), false);
            assert!(open.message.contains("731942"));
        }
        let hidden = for_reader(virtual_error(VirtualError::Arithmetic(leak.into())), true);
        assert_eq!(hidden.code, "Neo.ClientError.Statement.ArithmeticError");
        for secret in ["731942", "/", "://", "db.internal"] {
            assert!(!hidden.message.contains(secret), "{}", hidden.message);
        }
        assert!(hidden.message.contains("error id"));
        let syntax = for_reader(virtual_error(VirtualError::Syntax("near x".into())), true);
        assert_eq!(syntax.message, "syntax error: near x");
    }

    /// A `shop` virtual graph of `rows` customers with 64-byte names, under a query pool of
    /// `pool_kib` KiB.
    fn fixture(rows: u32, pool_kib: u64) -> (tempfile::TempDir, Arc<Databases>) {
        fixture_with(rows, pool_kib, |_| {})
    }

    fn fixture_with(
        rows: u32,
        pool_kib: u64,
        tune: impl FnOnce(&mut crate::config::Config),
    ) -> (tempfile::TempDir, Arc<Databases>) {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("shop.duckdb");
        duckdb::Connection::open(&source)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE customers(customer_id BIGINT, name VARCHAR);
                 INSERT INTO customers SELECT i, repeat('x', 64) FROM range({rows}) t(i);"
            ))
            .unwrap();
        let mapping = format!(
            r#"{{"version":"1","source":{{"kind":"duckdb","path":{}}},"governed":false,
 "nodes":[{{"label":"Customer","table":"customers","key":["customer_id"],
   "properties":{{"name":"name"}}}}],"edges":[]}}"#,
            serde_json::to_string(&source.display().to_string()).unwrap()
        );
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config.memory.query = crate::size::ByteSize(pool_kib << 10);
        tune(&mut config);
        brainwire_virtual::catalog::save(
            &config.server.data_dir,
            "shop",
            &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
        )
        .unwrap();
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        assert!(databases.virtual_graph("shop").is_some());
        (dir, databases)
    }

    /// Waits until the test holds the last reference. The engine's query worker owns a
    /// reference and releases it on its own thread after the engine is dropped; closing the
    /// stores there while the test process exits aborts it in RocksDB on Linux.
    fn settle(databases: Arc<Databases>) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while Arc::strong_count(&databases) > 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "a worker kept the stores"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    #[test]
    fn a_passed_query_deadline_is_the_query_timeout_not_the_transaction_one() {
        let past = Some(std::time::Instant::now() - std::time::Duration::from_millis(1));
        let future = Some(std::time::Instant::now() + std::time::Duration::from_secs(60));
        let query = super::expired(past);
        assert_eq!(query.code, "Neo.ClientError.Statement.ExecutionTimedOut");
        assert_eq!(query.message, "query execution deadline exceeded");
        assert_eq!(
            super::expired(future).message,
            "transaction deadline exceeded"
        );
        assert_eq!(
            super::expired(None).message,
            "transaction deadline exceeded"
        );
    }

    #[test]
    fn a_transaction_chooses_the_snapshot_it_reads() {
        let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
            // CI must never turn a missing extension directory into a silent pass.
            assert!(
                std::env::var_os("CI").is_none(),
                "BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR must be set in CI"
            );
            eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
            return;
        };
        let (dir, databases) = fixture_with(3, 4096, |config| {
            config.server.virtual_duckdb_extension_dir = Some(ext.clone().into());
            let root = config.server.data_dir.parent().unwrap().to_path_buf();
            let (meta, data) = (root.join("meta.sqlite"), root.join("lake"));
            std::fs::create_dir_all(&data).unwrap();
            duckdb::Connection::open_in_memory()
                .unwrap()
                .execute_batch(&format!(
                    "SET extension_directory='{ext}'; LOAD ducklake; LOAD sqlite;
                     ATTACH 'ducklake:sqlite:{}' AS lk (DATA_PATH '{}'); USE lk;
                     CREATE TABLE customers(customer_id BIGINT, name VARCHAR);
                     INSERT INTO customers VALUES (1, 'old');
                     UPDATE customers SET name = 'new';",
                    meta.display(),
                    data.display()
                ))
                .unwrap();
            let mapping = format!(
                r#"{{"version":"1","source":{{"kind":"ducklake","catalog":"sqlite:{}",
                "data_path":"{}"}},"nodes":[{{"label":"Customer","table":"customers",
                "key":["customer_id"],"properties":{{"name":"name"}}}}]}}"#,
                meta.display(),
                data.display()
            );
            brainwire_virtual::catalog::save(
                &config.server.data_dir,
                "lake",
                &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
            )
            .unwrap();
        });
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        let mut names = |db: &str, at: Option<PackValue>| -> Result<Vec<Vec<PackValue>>, String> {
            if let Some(at) = at {
                engine.set_snapshot(&at).unwrap();
            }
            engine.begin(Some(db)).map_err(|e| e.message)?;
            let q = "MATCH (c:Customer) RETURN c.name";
            let rows = engine.run(Some(db), q, &PackValue::Map(vec![]));
            engine.abort().unwrap();
            rows.map(|r| r.rows).map_err(|e| e.message)
        };
        let name = |s: &str| Ok(vec![vec![PackValue::String(s.into())]]);
        assert_eq!(names("lake", None), name("new"));
        assert_eq!(names("lake", Some(PackValue::Int(2))), name("old"));
        // One transaction only: the next one reads the latest.
        assert_eq!(names("lake", None), name("new"));
        let refused = |r: Result<Vec<Vec<PackValue>>, String>| r.unwrap_err();
        let date = |s: &str| Some(PackValue::String(s.into()));
        assert!(refused(names("lake", date("2001-01-01"))).contains("no snapshot"));
        assert!(refused(names("lake", date("last week"))).contains("a version number"));
        assert!(refused(names("shop", Some(PackValue::Int(1)))).contains("keeps no snapshots"));
        assert!(refused(names("default", Some(PackValue::Int(1)))).contains("a stored graph"));
        assert_eq!(names("lake", None), name("new"));
        drop(engine);
        settle(databases);
        drop(dir);
    }

    fn reserved(databases: &Databases) -> usize {
        databases.query_pool().usage().reserved_bytes
    }

    #[test]
    fn a_retained_result_stays_reserved_until_it_is_dropped() {
        let (_dir, databases) = fixture(200, 4096);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        let result = engine
            .run(
                Some("shop"),
                "MATCH (c:Customer) RETURN c.name",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 200);
        let retained = reserved(&databases);
        assert!(
            retained > 200 * 64,
            "rows are reserved while held: {retained}"
        );
        // The transaction ending does not free what the session still holds.
        engine.commit().unwrap();
        assert!(reserved(&databases) > 0);
        drop(result);
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    const ALL: &str = "MATCH (c:Customer) RETURN c.name";

    fn int(rows: &[Vec<PackValue>]) -> i64 {
        match rows {
            [row] => match row[..] {
                [PackValue::Int(n)] => n,
                _ => panic!("{rows:?}"),
            },
            _ => panic!("{rows:?}"),
        }
    }

    /// Pulls pages until the result ends, dropping each page's memory as a session would once
    /// written; returns the row count and the most reserved meanwhile.
    fn drain(engine: &mut DbEngine, databases: &Databases) -> (usize, usize) {
        let (mut total, mut peak) = (0, reserved(databases));
        while engine.deferred_rows() > 0 {
            let rows = engine.pull(1000, false).unwrap();
            let memory = engine.take_pull_memory();
            peak = peak.max(reserved(databases));
            total += rows.len();
            drop((rows, memory));
        }
        (total, peak)
    }

    #[test]
    fn a_result_larger_than_the_pool_streams_in_pages() {
        // 20,000 rows reserve about 10 MiB as a whole; the pool holds a few pages of 0.5 MiB.
        let (_dir, databases) = fixture(20_000, 4096);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        let result = engine
            .run(Some("shop"), ALL, &PackValue::Map(vec![]))
            .unwrap();
        assert!(result.rows.is_empty(), "the rows come with PULL");
        assert_eq!(engine.deferred_rows(), super::LAZY_OPEN);
        drop(result);
        let (total, peak) = drain(&mut engine, &databases);
        assert_eq!(total, 20_000);
        assert!(peak < 2 << 20, "at most two pages reserved: {peak}");
        engine.commit().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn an_oversized_page_is_the_memory_error() {
        // One page of 1000 rows needs about 0.5 MiB; the pool has 256 KiB.
        let (_dir, databases) = fixture(5_000, 256);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        let Err(error) = engine.run(Some("shop"), ALL, &PackValue::Map(vec![])) else {
            panic!("an oversized page must be refused");
        };
        assert_eq!(error.code, brainwire_bolt::session::MEMORY_LIMIT);
        engine.abort().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn a_client_that_gives_up_interrupts_the_source() {
        let (_dir, databases) = fixture(5_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        let gone = engine.client_gone().unwrap();
        let client = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            gone.store(true, std::sync::atomic::Ordering::Release);
        });
        let slow = "MATCH (a:Customer), (b:Customer), (c:Customer) RETURN count(*) AS n";
        let started = std::time::Instant::now();
        assert!(engine
            .run(Some("shop"), slow, &PackValue::Map(vec![]))
            .is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        client.join().unwrap();
        engine.abort().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn commit_after_one_page_stops_the_producer() {
        let (_dir, databases) = fixture(50_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        let page = engine.pull(1000, false).unwrap();
        assert_eq!(page.len(), 1000);
        assert_eq!(engine.deferred_rows(), super::LAZY_OPEN);
        let memory = engine.take_pull_memory();
        let started = std::time::Instant::now();
        engine.commit().unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        // Only the page the session still holds is reserved: the producer and its page are gone.
        drop((page, memory));
        assert_eq!(reserved(&databases), 0);
        // The worker is free for the next transaction.
        engine.begin(Some("shop")).unwrap();
        let count = engine
            .run(
                Some("shop"),
                "MATCH (c:Customer) RETURN count(c)",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(int(&count.rows), 50_000);
        engine.commit().unwrap();
        drop(engine);
        settle(databases);
    }

    #[test]
    fn discard_drops_a_page_or_the_rest() {
        let (_dir, databases) = fixture(5_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        // A DISCARD of n drops one page at most; the session asks again for the rest.
        assert!(engine.pull(1500, true).unwrap().is_empty());
        assert_eq!(engine.last_pull_consumed(), Some(1000));
        assert_eq!(engine.deferred_rows(), super::LAZY_OPEN);
        let (rest, _) = drain(&mut engine, &databases);
        assert_eq!(rest, 4_000);
        // DISCARD of everything stops the producer.
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        engine.pull(super::LAZY_OPEN, true).unwrap();
        assert_eq!(engine.deferred_rows(), 0);
        let count = engine
            .run(
                Some("shop"),
                "MATCH (c:Customer) RETURN count(c)",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(int(&count.rows), 5_000);
        drop(count);
        engine.commit().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn a_second_run_discards_the_first_and_sees_the_same_snapshot() {
        let (_dir, databases) = fixture(5_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        let explain = |engine: &mut DbEngine| {
            let explained = engine
                .run(
                    Some("shop"),
                    &format!("EXPLAIN {ALL}"),
                    &PackValue::Map(vec![]),
                )
                .unwrap();
            let plan = explained.summary.iter().find(|(name, _)| name == "plan");
            let sql = plan.and_then(|(_, plan)| plan.get("args")?.get("sql"));
            assert_eq!(sql, Some(&explained.rows[0][3]));
            explained.rows
        };
        let before = explain(&mut engine);
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        assert_eq!(engine.pull(1000, false).unwrap().len(), 1000);
        drop(engine.take_pull_memory());
        // As on a stored graph, the new RUN ends the first result unread.
        let count = engine
            .run(
                Some("shop"),
                "MATCH (c:Customer) RETURN count(c)",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(int(&count.rows), 5_000);
        assert_eq!(engine.deferred_rows(), 0);
        drop(count);
        assert_eq!(explain(&mut engine), before);
        engine.commit().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn a_run_timed_out_before_its_first_row_leaves_the_transaction_usable() {
        let (_dir, databases) = fixture_with(2_000, 64 << 10, |c| c.server.query_timeout_ms = 300);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        // A cross join that computes for minutes before its only row.
        let slow = "MATCH (a:Customer), (b:Customer), (c:Customer) RETURN count(*) AS n";
        let Err(error) = engine.run(Some("shop"), slow, &PackValue::Map(vec![])) else {
            panic!("the RUN must end at its deadline");
        };
        assert_eq!(error.code, "Neo.ClientError.Statement.ExecutionTimedOut");
        let count = engine
            .run(
                Some("shop"),
                "MATCH (c:Customer) RETURN count(c)",
                &PackValue::Map(vec![]),
            )
            .unwrap();
        assert_eq!(int(&count.rows), 2_000);
        drop(count);
        engine.commit().unwrap();
        drop(engine);
        settle(databases);
    }

    #[test]
    fn a_query_deadline_passed_while_the_producer_computes_ends_the_result() {
        // The worker's view of a result whose producer computes while the client is idle: the
        // serve loop wakes at the deadline and calls `expire_if_late`.
        let (_dir, databases) = fixture(2_000, 64 << 10);
        let graph = databases.virtual_graph("shop").unwrap();
        let txn = graph.begin(None).unwrap();
        let limits = brainwire_cypher::ExecutionLimits {
            timeout: Some(std::time::Duration::from_millis(300)),
            ..databases.query_limits()
        };
        let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let budget = brainwire_cypher::ExternalQueryBudget::begin(
            &limits,
            &databases.query_pool(),
            Arc::clone(&cancel),
        )
        .unwrap();
        let started_deadline = budget.deadline();
        let interrupt = txn.interrupt_handle();
        // A cross join that computes for minutes before its only row.
        let slow = "MATCH (a:Customer), (b:Customer), (c:Customer) RETURN count(*) AS n";
        let stream = txn
            .start(slow, &Default::default(), budget, super::LAZY_PAGE)
            .map_err(|(_, e)| e)
            .unwrap();
        let mut results = super::Results {
            gone: Arc::default(),
            txn: None,
            live: Some(super::Live {
                stream,
                interrupt,
                cancel,
                started_deadline,
            }),
            rows: Default::default(),
            timed_out: false,
        };
        results.expire_if_late();
        assert!(results.live.is_some(), "not yet late");
        std::thread::sleep(std::time::Duration::from_millis(400));
        let started = std::time::Instant::now();
        results.expire_if_late();
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(results.live.is_none() && results.txn.is_some());
        let (_tx, receiver) = std::sync::mpsc::channel();
        let (pulled, _) = results.pull(1000, false, &receiver, None);
        assert_eq!(
            pulled.unwrap_err().code,
            "Neo.ClientError.Statement.ExecutionTimedOut"
        );
        // The transaction still works.
        let mut budget = brainwire_cypher::ExternalQueryBudget::begin(
            &databases.query_limits(),
            &databases.query_pool(),
            Default::default(),
        )
        .unwrap();
        let count = results
            .txn
            .as_mut()
            .unwrap()
            .run(
                "MATCH (c:Customer) RETURN count(c)",
                &Default::default(),
                &mut budget,
            )
            .unwrap();
        assert_eq!(count.rows.len(), 1);
        drop((results, graph));
        settle(databases);
    }

    #[test]
    fn a_client_gone_mid_stream_leaves_no_worker() {
        let (_dir, databases) = fixture(50_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        assert_eq!(engine.pull(1000, false).unwrap().len(), 1000);
        drop(engine.take_pull_memory());
        drop(engine);
        // The worker and its producer release the stores and every page.
        let pool = databases.query_pool();
        settle(databases);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn a_deadline_between_pulls_is_a_timeout() {
        let (_dir, databases) = fixture(5_000, 64 << 10);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        let timeout = std::time::Duration::from_millis(300);
        engine
            .begin_with_timeout(Some("shop"), true, None, None, Some(timeout))
            .unwrap();
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        assert_eq!(engine.pull(1000, false).unwrap().len(), 1000);
        drop(engine.take_pull_memory());
        std::thread::sleep(timeout * 2);
        let error = engine.pull(1000, false).unwrap_err();
        assert_eq!(error.code, "Neo.ClientError.Statement.ExecutionTimedOut");
        engine.abort().unwrap();
        assert_eq!(reserved(&databases), 0);
        drop(engine);
        settle(databases);
    }

    #[test]
    fn waiting_for_the_client_does_not_count_toward_the_query_timeout() {
        // Three pages, each read well within the timeout; the waits add up to twice it.
        let (_dir, databases) =
            fixture_with(3_000, 64 << 10, |c| c.server.query_timeout_ms = 1_000);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into());
        engine.begin(Some("shop")).unwrap();
        drop(
            engine
                .run(Some("shop"), ALL, &PackValue::Map(vec![]))
                .unwrap(),
        );
        let mut total = 0;
        while engine.deferred_rows() > 0 {
            std::thread::sleep(std::time::Duration::from_millis(700));
            total += engine.pull(1000, false).unwrap().len();
            drop(engine.take_pull_memory());
        }
        assert_eq!(total, 3_000);
        engine.commit().unwrap();
        drop(engine);
        settle(databases);
    }

    #[test]
    fn a_deadline_that_passes_while_duckdb_prepares_still_ends_the_run() {
        // DuckDB clears its interrupt flag when it prepares and starts a query, so an interrupt
        // sent during that window is lost unless the watcher sends it again.
        let (_dir, databases) = fixture_with(2000, 1 << 20, |c| c.server.query_timeout_ms = 5);
        // Hundreds of branches take DuckDB longer to prepare than the deadline; each branch is
        // a cross join that would run for minutes.
        let branch = "MATCH (a:Customer), (b:Customer), (c:Customer) RETURN count(*) AS n";
        let query = vec![branch; 300].join(" UNION ALL ");
        let (done, finished) = std::sync::mpsc::channel();
        let started = std::time::Instant::now();
        let shared = Arc::clone(&databases);
        let runner = std::thread::spawn(move || {
            let mut engine = DbEngine::new(shared, "default".into());
            engine.begin(Some("shop")).unwrap();
            let result = engine.run(Some("shop"), &query, &PackValue::Map(vec![]));
            let _ = done.send(result.err().map(|e| e.code));
        });
        let code = finished
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the RUN must end at its deadline");
        eprintln!("ended after {:?} with {code:?}", started.elapsed());
        // The thread owns the stores: let it close them before the test (and the process) ends.
        runner.join().unwrap();
        settle(databases);
        assert_eq!(
            code.as_deref(),
            Some("Neo.ClientError.Statement.ExecutionTimedOut")
        );
    }

    #[test]
    fn an_unauthenticated_engine_is_refused() {
        let (_dir, databases) = fixture(1, 4096);
        let mut engine = DbEngine::new_protected(Arc::clone(&databases), "default".into());
        let error = engine.begin(Some("shop")).unwrap_err();
        assert_eq!(error.code, "Neo.ClientError.Security.Forbidden");
        drop(engine);
        settle(databases);
    }
}
