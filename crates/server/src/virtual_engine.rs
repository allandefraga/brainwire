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
use brainwire_bolt::session::{EngineError, QueryResult};
use brainwire_core::acl::ReadVisibility;
use brainwire_cypher::ExternalQueryBudget;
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
        VirtualError::Memory(e) => execution_error(e),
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
            let _ = done.send(txn.run(query, params, &mut budget));
        });
        let mut interrupted = false;
        loop {
            match finished.recv_timeout(WATCH_SLICE) {
                Ok(output) => break output,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break Err(VirtualError::Cancelled),
            }
            if interrupted {
                continue;
            }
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
            if interrupted {
                cancel.store(true, Ordering::Release);
                interrupt.interrupt();
            }
        }
    });
    (
        output.map_err(virtual_error).and_then(output_to_bolt),
        pending,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn serve(
    receiver: &mpsc::Receiver<Command>,
    databases: &Databases,
    graph: &VirtualGraph,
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
        Ok(txn) => txn,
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
