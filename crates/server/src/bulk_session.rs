//! `db.bulk.*`: online bulk load sessions. A client opens a session on the Bolt database of
//! the call for labels and relationship types that hold nothing yet, streams rows in batches,
//! and publishes them with the store's SST bulk loader instead of transactional writes.
//!
//! The loader owns its catalog and scratch files and borrows nothing, so a session is just a
//! `BulkLoader` behind a `Mutex` (calls serialize, a batch never interleaves with another).
//! Edge calls take the database from the registry for the length of the call only: a session
//! never keeps the database open, which is what lets a publish take it exclusively.
//!
//! Publish drains the database: it leaves the registry (new work on it fails with a transient
//! error), waits for every other owner to let go (bounded by
//! `housekeeping.bulk_publish_drain_timeout_secs`), publishes through `&mut Database`, and
//! puts it back. The engine ends the calling transaction first (see `engine.rs`), because the
//! call's own transaction is one of those owners.
//!
//! Publish refuses (and the load is lost) if anything else wrote a relationship to the
//! database, of any type, or a node of a loaded label, while the session was open: the store
//! checks its id counters at publish. Stream into a database nothing else writes to.
//! The session mutex is never held while draining: a session being published answers
//! `nodes`, `edges` and `abort` with an immediate error.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use brainwire_bolt::packstream::PackValue;
use brainwire_core::acl::NodeAcl;
use brainwire_core::value::Value;
use brainwire_store::bulk::{BulkError, BulkLoader, PreparedLoad, DEFAULT_BUDGET};

use crate::databases::Databases;

/// Most bytes of memory one load may ask for (16 GiB); the default is 1 GiB.
const MAX_BUDGET: i64 = 16 << 30;

pub(crate) const PROCEDURES: [(&str, &[&str]); 6] = [
    ("db.bulk.begin", &["session"]),
    ("db.bulk.nodes", &["accepted"]),
    ("db.bulk.edges", &["accepted", "missing", "missingIndex"]),
    ("db.bulk.publish", &["nodes", "edges", "millis"]),
    ("db.bulk.abort", &["session"]),
    (
        "db.bulk.status",
        &[
            "session",
            "database",
            "labels",
            "rels",
            "rows",
            "heldBytes",
            "idleSeconds",
        ],
    ),
];

/// Why a procedure call failed; the engine maps each to a Bolt status code.
pub(crate) enum Refusal {
    Failed(String),
    Argument(String),
    /// Retry later: the database is being published.
    Transient(String),
}

use Refusal::{Argument, Failed};

fn bulk_failed(e: BulkError) -> Refusal {
    // The store's text keeps the `bulk load not possible:` prefix the client matches.
    Failed(e.to_string())
}

enum State {
    Open(Box<BulkLoader>),
    /// Finished, waiting for a publish that could not drain; the client may retry or abort.
    Prepared(Box<PreparedLoad>),
    /// A publish is draining the database or ingesting; the loader is out of the mutex.
    Publishing,
    Done,
}

struct Session {
    id: String,
    database: String,
    labels: Vec<String>,
    rels: Vec<String>,
    opened: Instant,
    state: Mutex<State>,
    nodes: AtomicU64,
    edges: AtomicU64,
    held: AtomicU64,
    /// Milliseconds after `opened` of the last call.
    last_used: AtomicU64,
}

impl Session {
    fn touch(&self) {
        self.last_used
            .store(self.opened.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    fn idle(&self) -> Duration {
        self.opened.elapsed().saturating_sub(Duration::from_millis(
            self.last_used.load(Ordering::Relaxed),
        ))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// The server's bulk sessions: at most one open per database.
pub(crate) struct Sessions {
    sessions: Mutex<BTreeMap<String, Arc<Session>>>,
    idle_timeout: Duration,
    drain_timeout: Duration,
}

impl Sessions {
    pub(crate) fn new(idle_timeout: Duration, drain_timeout: Duration) -> Self {
        Self {
            sessions: Mutex::default(),
            idle_timeout,
            drain_timeout,
        }
    }

    fn map(&self) -> MutexGuard<'_, BTreeMap<String, Arc<Session>>> {
        self.sessions.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn find(&self, id: &str, graph: &str) -> Result<Arc<Session>, Refusal> {
        let session = self
            .map()
            .get(id)
            .cloned()
            .ok_or_else(|| Failed(format!("no bulk session {id:?} (ended or expired)")))?;
        if session.database != graph {
            return Err(Failed(format!(
                "bulk session {id:?} belongs to database {:?}, not {graph:?}",
                session.database
            )));
        }
        session.touch();
        Ok(session)
    }

    /// Aborts every session unused for `timeout` (and not mid-call). Returns how many.
    pub(crate) fn expire(&self, timeout: Duration) -> usize {
        let stale: Vec<Arc<Session>> = self
            .map()
            .values()
            .filter(|s| s.idle() >= timeout)
            .cloned()
            .collect();
        let mut ended = 0;
        for session in stale {
            // A busy session is in use, whatever its clock says.
            let mut state = match session.state.try_lock() {
                Ok(state) => state,
                Err(TryLockError::Poisoned(p)) => p.into_inner(),
                Err(TryLockError::WouldBlock) => continue,
            };
            if matches!(*state, State::Publishing) {
                continue;
            }
            *state = State::Done;
            self.map().remove(&session.id);
            ended += 1;
        }
        ended
    }

    /// The housekeeping tick: abandoned sessions free their memory and scratch files.
    pub(crate) fn sweep(&self) {
        let ended = self.expire(self.idle_timeout);
        if ended > 0 {
            eprintln!("bulk load: aborted {ended} idle session(s)");
        }
    }
}

fn text(v: &Value, what: &str) -> Result<String, Refusal> {
    match v {
        Value::Str(s) if !s.is_empty() => Ok(s.clone()),
        _ => Err(Argument(format!("{what} must be a non-empty string"))),
    }
}

fn names(v: &Value, what: &str) -> Result<Vec<String>, Refusal> {
    match v {
        Value::Null => Ok(vec![]),
        Value::List(items) => items.iter().map(|i| text(i, what)).collect(),
        _ => Err(Argument(format!("{what} must be a list of strings"))),
    }
}

fn arity(
    name: &str,
    args: &[Value],
    range: std::ops::RangeInclusive<usize>,
) -> Result<(), Refusal> {
    if range.contains(&args.len()) {
        Ok(())
    } else {
        Err(Argument(format!(
            "{name} takes {} to {} argument(s), got {}",
            range.start(),
            range.end(),
            args.len()
        )))
    }
}

fn int(v: u64) -> PackValue {
    PackValue::Int(i64::try_from(v).unwrap_or(i64::MAX))
}

fn strings(v: &[String]) -> PackValue {
    PackValue::List(v.iter().cloned().map(PackValue::String).collect())
}

/// The map of one row, with only `allowed` keys.
fn row<'a>(
    v: &'a Value,
    what: &str,
    allowed: &[&str],
) -> Result<&'a BTreeMap<String, Value>, Refusal> {
    let Value::Map(m) = v else {
        return Err(Argument(format!("{what} rows must be maps")));
    };
    if let Some(k) = m.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(Argument(format!(
            "unknown {what} row key {k:?}; the keys are {}",
            allowed.join(", ")
        )));
    }
    Ok(m)
}

fn props(m: &BTreeMap<String, Value>) -> Result<BTreeMap<String, Value>, Refusal> {
    match m.get("props") {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Map(p)) => Ok(p.clone()),
        Some(_) => Err(Argument("props must be a map".into())),
    }
}

fn repeated(m: &BTreeMap<String, Value>) -> Result<bool, Refusal> {
    match m.get("repeated") {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(Argument("repeated must be a boolean".into())),
    }
}

/// `acl` spelled as `db.setNodeAcls` spells it (`allow`, `deny`, `connectorIds`, `sources`,
/// `sourceTable`).
fn acl(m: &BTreeMap<String, Value>) -> Result<Option<NodeAcl>, Refusal> {
    let map = match m.get("acl") {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Map(map)) => map,
        Some(_) => return Err(Argument("acl must be a map or null".into())),
    };
    if let Some(k) = map.keys().find(|k| {
        !["allow", "deny", "connectorIds", "sourceTable", "sources"].contains(&k.as_str())
    }) {
        return Err(Argument(format!("unknown acl key {k:?}")));
    }
    let list = |name: &str| match map.get(name) {
        None => Ok(vec![]),
        Some(v) => names(v, name),
    };
    let acl = NodeAcl {
        allow: list("allow")?,
        deny: list("deny")?,
        connector_ids: list("connectorIds")?,
        source_table: match map.get("sourceTable") {
            None | Some(Value::Null) => None,
            Some(v) => Some(text(v, "sourceTable")?),
        },
        sources: list("sources")?,
    };
    acl.validate().map_err(|e| Argument(e.to_string()))?;
    Ok(Some(acl))
}

/// Runs `db.bulk.<name>` for the session's database `graph`. The caller checked that the
/// caller is an admin and evaluated the arguments.
pub(crate) fn procedure(
    name: &str,
    args: &[Value],
    databases: &Databases,
    graph: &str,
) -> Result<Vec<Vec<PackValue>>, Refusal> {
    let sessions = databases.bulk();
    match name {
        "db.bulk.begin" => {
            arity(name, args, 2..=3)?;
            let labels = names(&args[0], "labels")?;
            let rels = names(&args[1], "rels")?;
            let budget = match args.get(2) {
                None | Some(Value::Null) => DEFAULT_BUDGET,
                Some(Value::Int(n)) if *n <= 0 => DEFAULT_BUDGET,
                Some(Value::Int(n)) if *n > MAX_BUDGET => {
                    return Err(Argument(format!("budgetBytes may be at most {MAX_BUDGET}")))
                }
                Some(Value::Int(n)) => usize::try_from(*n).unwrap_or(usize::MAX),
                Some(_) => return Err(Argument("budgetBytes must be an integer".into())),
            };
            sessions.expire(sessions.idle_timeout);
            // ponytail: the map lock spans the loader's start, which can walk a label's nodes;
            // only other bulk calls wait on it. Reserve the database first if that ever hurts.
            let mut map = sessions.map();
            if let Some(open) = map.values().find(|s| s.database == graph) {
                return Err(Failed(format!(
                    "database {graph:?} already has bulk session {:?}; publish or abort it first",
                    open.id
                )));
            }
            let db = databases
                .get(graph)
                .ok_or_else(|| Failed(format!("database {graph:?} not found")))?;
            let catalog = db
                .catalog()
                .map_err(|e| Failed(e.to_string()))?
                .ok_or_else(|| {
                    Failed("bulk load not possible: the database has no schema".into())
                })?;
            let (l, r): (Vec<&str>, Vec<&str>) = (
                labels.iter().map(String::as_str).collect(),
                rels.iter().map(String::as_str).collect(),
            );
            let loader = db
                .bulk_loader(&catalog, &l, &r, budget)
                .map_err(bulk_failed)?;
            let id = uuid::Uuid::new_v4().to_string();
            map.insert(
                id.clone(),
                Arc::new(Session {
                    id: id.clone(),
                    database: graph.to_owned(),
                    labels,
                    rels,
                    opened: Instant::now(),
                    state: Mutex::new(State::Open(Box::new(loader))),
                    nodes: AtomicU64::new(0),
                    edges: AtomicU64::new(0),
                    held: AtomicU64::new(0),
                    last_used: AtomicU64::new(0),
                }),
            );
            Ok(vec![vec![PackValue::String(id)]])
        }
        "db.bulk.nodes" => {
            arity(name, args, 3..=3)?;
            let session = sessions.find(&text(&args[0], "session")?, graph)?;
            let label = text(&args[1], "label")?;
            let Value::List(rows) = &args[2] else {
                return Err(Argument("rows must be a list of maps".into()));
            };
            let mut state = session.lock();
            let State::Open(loader) = &mut *state else {
                return Err(Failed(
                    "the session is not open for rows (it is publishing, or finished and waiting for a publish retry)".into(),
                ));
            };
            let mut accepted = 0u64;
            let result = rows.iter().try_for_each(|r| {
                let m = row(r, "node", &["key", "props", "acl", "repeated"])?;
                let key = text(m.get("key").unwrap_or(&Value::Null), "key")?;
                loader
                    .node(&label, &key, &props(m)?, acl(m)?.as_ref(), repeated(m)?)
                    .map_err(bulk_failed)?;
                accepted += 1;
                Ok::<_, Refusal>(())
            });
            session.nodes.fetch_add(accepted, Ordering::Relaxed);
            session
                .held
                .store(loader.held_bytes() as u64, Ordering::Relaxed);
            session.touch();
            result.map_err(|e| match e {
                Refusal::Failed(m) => Failed(format!(
                    "{m} (at row {accepted} of this call, counting from 0; the rows before it are kept)"
                )),
                other => other,
            })?;
            Ok(vec![vec![int(accepted)]])
        }
        "db.bulk.edges" => {
            arity(name, args, 5..=5)?;
            let session = sessions.find(&text(&args[0], "session")?, graph)?;
            let rel = text(&args[1], "rel")?;
            let src_label = text(&args[2], "srcLabel")?;
            let dst_label = text(&args[3], "dstLabel")?;
            let Value::List(rows) = &args[4] else {
                return Err(Argument("rows must be a list of maps".into()));
            };
            let mut state = session.lock();
            let State::Open(loader) = &mut *state else {
                return Err(Failed(
                    "the session is not open for rows (it is publishing, or finished and waiting for a publish retry)".into(),
                ));
            };
            // Held for this call only, and taken after the state check: an idle or refused
            // session must not keep the database open.
            let db = databases
                .get(graph)
                .ok_or_else(|| Failed(format!("database {graph:?} is unavailable")))?;
            let (mut accepted, mut missing) = (0u64, vec![]);
            let result = rows.iter().enumerate().try_for_each(|(i, r)| {
                let m = row(r, "edge", &["src", "dst", "props", "repeated"])?;
                let src = text(m.get("src").unwrap_or(&Value::Null), "src")?;
                let dst = text(m.get("dst").unwrap_or(&Value::Null), "dst")?;
                match loader.edge(
                    &db,
                    &rel,
                    (&src_label, &src),
                    (&dst_label, &dst),
                    &props(m)?,
                    repeated(m)?,
                ) {
                    Ok(()) => accepted += 1,
                    // Skipped, as the transactional path skips an edge whose end is absent.
                    Err(BulkError::MissingEndpoint { .. }) => missing.push(i as u64),
                    Err(e) => return Err(bulk_failed(e)),
                }
                Ok(())
            });
            session.edges.fetch_add(accepted, Ordering::Relaxed);
            session
                .held
                .store(loader.held_bytes() as u64, Ordering::Relaxed);
            session.touch();
            result.map_err(|e| match e {
                Refusal::Failed(m) => Failed(format!(
                    "{m} ({accepted} edges of this call before it are kept)"
                )),
                other => other,
            })?;
            Ok(vec![vec![
                int(accepted),
                int(missing.len() as u64),
                PackValue::List(missing.into_iter().map(int).collect()),
            ]])
        }
        "db.bulk.publish" => {
            arity(name, args, 1..=1)?;
            let session = sessions.find(&text(&args[0], "session")?, graph)?;
            publish(databases, &session)
        }
        "db.bulk.abort" => {
            arity(name, args, 1..=1)?;
            let id = text(&args[0], "session")?;
            let session = sessions.find(&id, graph)?;
            let mut state = match session.state.try_lock() {
                Ok(state) => state,
                Err(TryLockError::Poisoned(p)) => p.into_inner(),
                Err(TryLockError::WouldBlock) => {
                    return Err(Failed("the session is busy; try again".into()))
                }
            };
            if matches!(*state, State::Publishing) {
                return Err(Failed(
                    "the session is publishing; it cannot be aborted".into(),
                ));
            }
            *state = State::Done;
            drop(state);
            sessions.map().remove(&id);
            Ok(vec![vec![PackValue::String(id)]])
        }
        _ => {
            arity(name, args, 0..=0)?;
            Ok(sessions
                .map()
                .values()
                .map(|s| {
                    vec![
                        PackValue::String(s.id.clone()),
                        PackValue::String(s.database.clone()),
                        strings(&s.labels),
                        strings(&s.rels),
                        int(s.nodes.load(Ordering::Relaxed) + s.edges.load(Ordering::Relaxed)),
                        int(s.held.load(Ordering::Relaxed)),
                        int(s.idle().as_secs()),
                    ]
                })
                .collect())
        }
    }
}

fn publish(databases: &Databases, session: &Session) -> Result<Vec<Vec<PackValue>>, Refusal> {
    let sessions = databases.bulk();
    let name = session.database.as_str();
    let load = {
        let mut state = session.lock();
        if matches!(*state, State::Open(_)) {
            let State::Open(loader) = std::mem::replace(&mut *state, State::Done) else {
                unreachable!("checked above")
            };
            match (*loader).finish() {
                Ok(prepared) => *state = State::Prepared(Box::new(prepared)),
                Err(e) => {
                    sessions.map().remove(&session.id);
                    return Err(bulk_failed(e));
                }
            }
        }
        match std::mem::replace(&mut *state, State::Publishing) {
            State::Prepared(load) => load,
            other @ (State::Publishing | State::Done) => {
                let why = if matches!(other, State::Publishing) {
                    "the session is already publishing"
                } else {
                    "the session has ended"
                };
                *state = other;
                return Err(Failed(why.into()));
            }
            State::Open(_) => unreachable!("finished above"),
        }
        // The mutex is released here: the drain below must not block other calls on it.
    };
    let started = Instant::now();
    // Out of service: new work on the database fails, retryably, until it is put back.
    let mut arc = match databases.take_for_bulk(name) {
        Ok(arc) => arc,
        Err(e) => {
            *session.lock() = State::Prepared(load);
            return Err(if e.contains("already running") {
                Refusal::Transient(e)
            } else {
                Failed(e)
            });
        }
    };
    let deadline = started + sessions.drain_timeout;
    let mut db = loop {
        match Arc::try_unwrap(arc) {
            Ok(db) => break db,
            Err(back) => {
                arc = back;
                if Instant::now() >= deadline {
                    // The same handle, its index worker still running: no new one.
                    databases.restore_after_bulk(name, arc, false);
                    *session.lock() = State::Prepared(load);
                    return Err(Failed(format!(
                        "bulk publish waited {} s for running queries and transactions on {name:?} \
                         to end; nothing was written and the session is kept: retry \
                         db.bulk.publish or call db.bulk.abort",
                        sessions.drain_timeout.as_secs()
                    )));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };
    // A panic in the store leaves the handle uncertain, like an error past the point of no return.
    let published =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.publish_bulk(*load)));
    let result = match published {
        Ok(Ok(_)) => {
            databases.restore_after_bulk(name, Arc::new(db), true);
            Ok(())
        }
        // Refused before anything was written: the handle is sound.
        Ok(Err(e @ BulkError::Refused(_))) => {
            databases.restore_after_bulk(name, Arc::new(db), true);
            Err(bulk_failed(e))
        }
        // Past the point of no return the handle is uncertain: reopen runs the recovery.
        other => {
            drop(db);
            let e = match other {
                Ok(Err(e)) => e.to_string(),
                _ => "the publish panicked".to_string(),
            };
            Err(match databases.reopen_after_bulk(name) {
                Ok(()) => Failed(format!(
                    "{e}; the database was reopened and recovered, nothing was published"
                )),
                Err(why) => Failed(format!("{e}; {why}; restart the server to recover")),
            })
        }
    };
    *session.lock() = State::Done;
    sessions.map().remove(&session.id);
    result?;
    Ok(vec![vec![
        int(session.nodes.load(Ordering::Relaxed)),
        int(session.edges.load(Ordering::Relaxed)),
        int(started.elapsed().as_millis() as u64),
    ]])
}

#[cfg(test)]
#[path = "bulk_session_tests.rs"]
mod tests;
