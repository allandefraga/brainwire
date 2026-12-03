//! One Bolt transaction on a read-only virtual graph.
//!
//! The worker owns the transaction like it owns a stored one, but the query runs on a scoped
//! thread so this thread can watch the deadline and the command channel and interrupt DuckDB.
//! Results are materialised per RUN within the query budget; the Bolt session pages them.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use brainwire_bolt::auth::AccessContext;
use brainwire_bolt::session::{EngineError, OutputMemory, QueryResult};
use brainwire_core::acl::ReadVisibility;
use brainwire_cypher::{ExternalQueryBudget, QueryAccess};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};

use super::{
    error, execution_error, expired_transaction, forbidden, output_to_bolt, params_from_pack,
    timeout_error, Command,
};
use crate::databases::Databases;
use crate::memory_pressure::PressureGuard;

/// How often the worker looks for a deadline or a command while a query runs.
const WATCH_SLICE: Duration = Duration::from_millis(10);

fn virtual_error(e: VirtualError) -> EngineError {
    match e {
        VirtualError::Memory(e) | VirtualError::Procedure(e) => execution_error(e),
        e => error(e.code(), e.to_string()),
    }
}

/// Runs one query and returns its result. A command that arrives meanwhile (the session is
/// gone, reset or discarding) or a passed deadline interrupts DuckDB; the command is handed back.
fn run_watched(
    txn: &mut VirtualTxn,
    receiver: &mpsc::Receiver<Command>,
    databases: &Databases,
    deadline: Option<Instant>,
    query: &str,
    params: &std::collections::BTreeMap<String, brainwire_core::value::Value>,
) -> (Result<QueryResult, EngineError>, Option<Command>) {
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
    let mut budget =
        match ExternalQueryBudget::begin(&limits, &databases.query_pool(), Arc::clone(&cancel)) {
            Ok(budget) => budget,
            Err(e) => return (Err(execution_error(e)), None),
        };
    // The executor tells a timeout from a cancellation by this very instant.
    let run_deadline = budget.deadline();
    let interrupt = txn.interrupt_handle();
    let mut pending = None;
    let output = std::thread::scope(|scope| {
        let (done, finished) = mpsc::channel();
        scope.spawn(move || {
            let result = txn.run(query, params, &mut budget).and_then(|output| {
                // The rows stay reserved from the pool until the session has consumed them.
                let lease = budget
                    .retain_output(&output)
                    .map_err(VirtualError::Memory)?;
                Ok((output, lease))
            });
            let _ = done.send(result);
        });
        let mut interrupted = false;
        loop {
            match finished.recv_timeout(WATCH_SLICE) {
                Ok(output) => break output,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break Err(VirtualError::Cancelled),
            }
            if !interrupted {
                if run_deadline.is_some_and(|d| Instant::now() >= d) {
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
                // Sent on every slice until the result arrives: DuckDB clears the flag when it
                // prepares and when it starts a query, so one interrupt sent just before either
                // is lost. Interrupting an interrupted query is harmless.
                interrupt.interrupt();
            }
        }
    });
    let result = output.map_err(virtual_error).and_then(|(output, lease)| {
        let mut result = output_to_bolt(output)?;
        result.memory = Some(OutputMemory::new(lease));
        Ok(result)
    });
    (result, pending)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn serve(
    receiver: &mpsc::Receiver<Command>,
    databases: &Databases,
    graph: &VirtualGraph,
    query_access: QueryAccess,
    visibility: Option<ReadVisibility>,
    deadline: Option<Instant>,
    name: &str,
    access: &mut AccessContext,
    pressure: &PressureGuard,
    reply: mpsc::Sender<Result<(), EngineError>>,
) {
    if deadline.is_some_and(|d| Instant::now() >= d) {
        let _ = reply.send(Err(timeout_error()));
        return;
    }
    let mut txn = match graph.begin(visibility.as_ref()) {
        Ok(txn) => txn.with_access(query_access),
        Err(e) => {
            let _ = reply.send(Err(virtual_error(e)));
            return;
        }
    };
    let _ = reply.send(Ok(()));
    let mut pending: Option<Command> = None;
    loop {
        let command = match pending.take() {
            Some(command) => command,
            None => match deadline {
                Some(deadline) => {
                    match receiver.recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    {
                        Ok(command) => command,
                        Err(RecvTimeoutError::Timeout) => {
                            drop(txn);
                            expired_transaction(receiver, access, None, ());
                            return;
                        }
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
                None => match receiver.recv() {
                    Ok(command) => command,
                    Err(_) => return,
                },
            },
        };
        if deadline.is_some_and(|d| Instant::now() >= d) {
            drop(txn);
            expired_transaction(receiver, access, Some(command), ());
            return;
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
                let params = match pressure.refusal() {
                    Some(refusal) => Err(refusal),
                    None => params_from_pack(&params),
                };
                let (result, interrupting) = match params {
                    Err(e) => (Err(e), None),
                    Ok(params) => {
                        run_watched(&mut txn, receiver, databases, deadline, &query, &params)
                    }
                };
                let result = result.and_then(|output| {
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        Err(timeout_error())
                    } else {
                        Ok((output, 0))
                    }
                });
                let _ = reply.send(result);
                pending = interrupting;
            }
            Command::Pull(_, _, reply) => {
                let _ = reply.send(Err(error(
                    "Neo.ClientError.Request.Invalid",
                    "no deferred rows to pull",
                )));
            }
            Command::Check(reply) => {
                let _ = reply.send(Ok(()));
            }
            Command::Commit(reply) => {
                let _ = reply.send(Ok(None));
                return;
            }
            Command::Abort(reply) => {
                let _ = reply.send(Ok(()));
                return;
            }
            Command::Begin(_, _, _, _, _, _, reply) => {
                let _ = reply.send(Err(error(
                    "Neo.ClientError.Transaction.TransactionStartFailed",
                    "transaction already active",
                )));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::DbEngine;
    use crate::databases::Databases;
    use brainwire_bolt::packstream::PackValue;
    use brainwire_bolt::session::QueryEngine;
    use std::sync::Arc;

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

    fn reserved(databases: &Databases) -> usize {
        databases.query_pool().usage().reserved_bytes
    }

    #[test]
    fn a_retained_result_stays_reserved_until_it_is_dropped() {
        let (_dir, databases) = fixture(200, 4096);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into()).unwrap();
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

    #[test]
    fn a_result_larger_than_the_pool_is_refused_with_the_memory_error() {
        let (_dir, databases) = fixture(20_000, 256);
        let mut engine = DbEngine::new(Arc::clone(&databases), "default".into()).unwrap();
        engine.begin(Some("shop")).unwrap();
        let Err(error) = engine.run(
            Some("shop"),
            "MATCH (c:Customer) RETURN c.name",
            &PackValue::Map(vec![]),
        ) else {
            panic!("an oversized result must be refused");
        };
        assert_eq!(error.code, brainwire_bolt::session::MEMORY_REFUSED);
        assert_eq!(reserved(&databases), 0);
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
            let mut engine = DbEngine::new(shared, "default".into()).unwrap();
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
        let mut engine = DbEngine::new_protected(Arc::clone(&databases), "default".into()).unwrap();
        let error = engine.begin(Some("shop")).unwrap_err();
        assert_eq!(error.code, "Neo.ClientError.Security.Forbidden");
        drop(engine);
        settle(databases);
    }
}
