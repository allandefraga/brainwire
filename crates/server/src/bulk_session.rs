//! `db.bulk.*`: online bulk load sessions. A client opens a session on the Bolt database of
//! the call for labels and relationship types that hold nothing yet, streams rows in batches,
//! and publishes them with the store's SST bulk loader instead of transactional writes.
//!
//! The loader owns its catalog and scratch files and borrows nothing, so a session is just a
//! `BulkLoader` behind a `Mutex`. Calls check, resolve and encode their rows outside of it, so
//! several connections can feed one session; adding a batch is what takes turns, and a batch
//! never interleaves with another.
//! Edge calls take the database from the registry while they resolve end nodes only: a session
//! never keeps the database open, which is what lets a publish take it exclusively.
//!
//! Publish drains the database: it leaves the registry (new work on it fails with a transient
//! error), waits for every other owner to let go (bounded by
//! `housekeeping.bulk_publish_drain_timeout_secs`), publishes through `&mut Database`, and
//! puts it back. The engine ends the calling transaction first (see `engine.rs`), because the
//! call's own transaction is one of those owners.
//!
//! Publish refuses (and the load is lost) if anything else wrote a relationship of a loaded
//! type or a node of a loaded label while the session was open: the store watches the commits
//! and checks its id counters at publish. Stream into a database nothing else writes to.
//! The session mutex is held neither while merging nor while draining: a session being published answers
//! `nodes`, `edges` and `abort` with an immediate error.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

use brainwire_bolt::packstream::PackValue;
use brainwire_core::acl::NodeAcl;
use brainwire_core::value::Value;
use brainwire_store::bulk::{
    BulkError, BulkLoader, BulkReader, EdgeRow, NodeRow, PreparedLoad, DEFAULT_BUDGET,
};

use crate::databases::Databases;

/// Most bytes of memory one load may ask for (16 GiB); the default is 1 GiB.
const MAX_BUDGET: i64 = 16 << 30;

pub(crate) const PROCEDURES: [(&str, &[&str]); 6] = [
    // `boundedMemory` tells a client that a session holds nothing per key: any size fits.
    ("db.bulk.begin", &["session", "boundedMemory"]),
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
            "scratchBytes",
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

/// Bytes the open sessions hold in memory and how many are open, read without the map's lock: a
/// session that starts may keep that lock for long, and the memory guard must not wait for it.
#[derive(Default)]
struct Total {
    bytes: AtomicU64,
    open: AtomicUsize,
}

/// One session's part of [`Total`], until it is dropped.
struct Held {
    bytes: AtomicU64,
    total: Arc<Total>,
}

impl Held {
    fn new(total: &Arc<Total>) -> Self {
        total.open.fetch_add(1, Ordering::Relaxed);
        Self {
            bytes: AtomicU64::new(0),
            total: Arc::clone(total),
        }
    }

    fn get(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    fn set(&self, bytes: u64) {
        self.total.bytes.fetch_add(bytes, Ordering::Relaxed);
        let before = self.bytes.swap(bytes, Ordering::Relaxed);
        self.total.bytes.fetch_sub(before, Ordering::Relaxed);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.set(0);
        self.total.open.fetch_sub(1, Ordering::Relaxed);
    }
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
    held: Held,
    scratch: AtomicU64,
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

    /// Keeps a load whose publish could not run, for a retry: what it waited for was use.
    fn keep(&self, load: Box<PreparedLoad>) {
        let mut state = self.lock();
        self.touch();
        *state = State::Prepared(load);
    }

    fn reader(&self) -> Result<BulkReader, Refusal> {
        match &*self.lock() {
            State::Open(loader) => Ok(loader.reader()),
            _ => Err(not_open()),
        }
    }

    /// Hands a prepared batch to the loader: `rows` counts what `add` says it took.
    fn add(
        &self,
        rows: &AtomicU64,
        add: impl FnOnce(&mut BulkLoader) -> (u64, Result<(), BulkError>),
    ) -> Result<(u64, Result<(), BulkError>), Refusal> {
        let mut state = self.lock();
        let State::Open(loader) = &mut *state else {
            return Err(not_open());
        };
        let (added, result) = add(loader);
        rows.fetch_add(added, Ordering::Relaxed);
        self.held.set(loader.held_bytes() as u64);
        self.scratch
            .store(loader.scratch_bytes(), Ordering::Relaxed);
        self.touch();
        Ok((added, result))
    }
}

fn not_open() -> Refusal {
    Failed(
        "the session is not open for rows (it is publishing, or finished and waiting for a publish retry)".into(),
    )
}

/// Row buffers worth writing to disk early when memory is short: less frees little, and makes
/// many small runs to merge.
const WORTH_FLUSHING: u64 = 8 << 20;

/// The budget of a session that asks for none: a third of `memory.limit`, and 1 GiB at most.
fn default_budget(limit: Option<u64>) -> usize {
    limit
        .and_then(|limit| usize::try_from(limit / 3).ok())
        .map_or(DEFAULT_BUDGET, |third| third.min(DEFAULT_BUDGET))
}

/// The server's bulk sessions: at most one open per database.
pub(crate) struct Sessions {
    sessions: Mutex<BTreeMap<String, Arc<Session>>>,
    idle_timeout: Duration,
    drain_timeout: Duration,
    total: Arc<Total>,
    /// A thread is writing row buffers to disk to give memory back.
    relieving: AtomicBool,
    /// Times it did.
    pub(crate) early_flushes: AtomicU64,
    /// Test hook of the next publish: 1 panics while the load finishes, 2 is a store that asks
    /// to be opened again after it.
    #[cfg(test)]
    fail: std::sync::atomic::AtomicU8,
}

struct Relieving(Arc<Sessions>);

impl Drop for Relieving {
    fn drop(&mut self) {
        self.0.relieving.store(false, Ordering::Release);
    }
}

impl Sessions {
    pub(crate) fn new(idle_timeout: Duration, drain_timeout: Duration) -> Self {
        Self {
            sessions: Mutex::default(),
            idle_timeout,
            drain_timeout,
            total: Arc::default(),
            relieving: AtomicBool::new(false),
            early_flushes: AtomicU64::new(0),
            #[cfg(test)]
            fail: Default::default(),
        }
    }

    #[cfg(test)]
    fn told(&self, point: u8) -> bool {
        let (seq, fail) = (Ordering::SeqCst, &self.fail);
        fail.compare_exchange(point, 0, seq, seq).is_ok()
    }

    #[cfg(not(test))]
    fn told(&self, _point: u8) -> bool {
        false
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
            // It may have been used since it was found idle.
            if matches!(*state, State::Publishing) || session.idle() < timeout {
                continue;
            }
            *state = State::Done;
            self.map().remove(&session.id);
            ended += 1;
        }
        ended
    }

    /// Aborts the session of a database that is being dropped, once a call at work on it ends.
    /// False, and nothing is ended, while its publish is running.
    pub(crate) fn end_of(&self, database: &str) -> bool {
        let open = self
            .map()
            .values()
            .find(|s| s.database == database)
            .cloned();
        let Some(session) = open else {
            return true;
        };
        let mut state = session.lock();
        if matches!(*state, State::Publishing) {
            return false;
        }
        *state = State::Done;
        drop(state);
        self.map().remove(&session.id);
        true
    }

    /// Bytes the open sessions hold in memory, and how many are open.
    pub(crate) fn held(&self) -> (u64, usize) {
        let total = &self.total;
        (
            total.bytes.load(Ordering::Relaxed),
            total.open.load(Ordering::Relaxed),
        )
    }

    /// The process is short of memory: writes the row buffers of the sessions to disk. Near the
    /// limit no call is admitted, so a session would keep its rows, and the server stay shut,
    /// until it expires. On a thread of its own, one at a time: the caller watches the memory.
    pub(crate) fn relieve(self: &Arc<Self>) {
        if self.held().0 < WORTH_FLUSHING || self.relieving.swap(true, Ordering::AcqRel) {
            return;
        }
        // Dropped however the thread ends, and when it cannot start.
        let relieving = Relieving(Arc::clone(self));
        let _ = std::thread::Builder::new()
            .name("brainwire-bulk-relief".into())
            .spawn(move || relieving.0.flush());
    }

    fn flush(&self) {
        let open: Vec<_> = self.map().values().cloned().collect();
        for session in open {
            // One at work flushes by its budget, and is asked again in a second.
            let Ok(mut state) = session.state.try_lock() else {
                continue;
            };
            let State::Open(loader) = &mut *state else {
                continue;
            };
            let before = loader.held_bytes() as u64;
            if before < WORTH_FLUSHING {
                continue;
            }
            // An error ends the load, and the next call says why.
            let _ = loader.flush();
            let held = loader.held_bytes() as u64;
            session.held.set(held);
            session
                .scratch
                .store(loader.scratch_bytes(), Ordering::Relaxed);
            if held < before {
                self.early_flushes.fetch_add(1, Ordering::Relaxed);
                eprintln!(
                    "bulk load: memory is short; wrote {} MiB of rows to disk early",
                    (before - held) >> 20
                );
            }
        }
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
    args: &[Cow<Value>],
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

/// A key of one row.
fn key<'a>(m: &'a BTreeMap<String, Value>, what: &str) -> Result<&'a str, Refusal> {
    match m.get(what) {
        Some(Value::Str(s)) if !s.is_empty() => Ok(s),
        _ => Err(Argument(format!("{what} must be a non-empty string"))),
    }
}

/// The rows of a call up to the first that does not read, and why that one does not.
fn parsed<'a, T>(
    rows: &'a [Value],
    parse: impl Fn(&'a Value) -> Result<T, Refusal>,
) -> (Vec<T>, Option<Refusal>) {
    let mut ready = Vec::with_capacity(rows.len());
    for row in rows {
        match parse(row) {
            Ok(row) => ready.push(row),
            Err(e) => return (ready, Some(e)),
        }
    }
    (ready, None)
}

fn props(m: &BTreeMap<String, Value>) -> Result<&BTreeMap<String, Value>, Refusal> {
    static NONE: BTreeMap<String, Value> = BTreeMap::new();
    match m.get("props") {
        None | Some(Value::Null) => Ok(&NONE),
        Some(Value::Map(p)) => Ok(p),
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
    args: &[Cow<Value>],
    databases: &Databases,
    graph: &str,
) -> Result<Vec<Vec<PackValue>>, Refusal> {
    let sessions = databases.bulk();
    match name {
        "db.bulk.begin" => {
            arity(name, args, 2..=3)?;
            let labels = names(&args[0], "labels")?;
            let rels = names(&args[1], "rels")?;
            let default =
                || default_budget(crate::process_memory::installed().map(|memory| memory.limit()));
            let budget = match args.get(2).map(|v| &**v) {
                None | Some(Value::Null) => default(),
                Some(Value::Int(n)) if *n <= 0 => default(),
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
                    held: Held::new(&sessions.total),
                    scratch: AtomicU64::new(0),
                    last_used: AtomicU64::new(0),
                }),
            );
            Ok(vec![vec![PackValue::String(id), PackValue::Bool(true)]])
        }
        "db.bulk.nodes" => {
            arity(name, args, 3..=3)?;
            let session = sessions.find(&text(&args[0], "session")?, graph)?;
            let label = text(&args[1], "label")?;
            let Value::List(rows) = &*args[2] else {
                return Err(Argument("rows must be a list of maps".into()));
            };
            let reader = session.reader()?;
            let (rows, unread) = parsed(rows, |r| {
                let m = row(r, "node", &["key", "props", "acl", "repeated"])?;
                Ok(NodeRow {
                    key: key(m, "key")?,
                    props: props(m)?,
                    acl: acl(m)?,
                    repeated: repeated(m)?,
                })
            });
            let batch = reader.nodes(&label, rows);
            let (accepted, result) = session.add(&session.nodes, |l| l.add_nodes(batch))?;
            result.map_err(|e| {
                Failed(format!(
                    "{e} (at row {accepted} of this call, counting from 0; the rows before it are kept)"
                ))
            })?;
            match unread {
                Some(e) => Err(e),
                None => Ok(vec![vec![int(accepted)]]),
            }
        }
        "db.bulk.edges" => {
            arity(name, args, 5..=5)?;
            let session = sessions.find(&text(&args[0], "session")?, graph)?;
            let rel = text(&args[1], "rel")?;
            let src_label = text(&args[2], "srcLabel")?;
            let dst_label = text(&args[3], "dstLabel")?;
            let Value::List(rows) = &*args[4] else {
                return Err(Argument("rows must be a list of maps".into()));
            };
            let reader = session.reader()?;
            let (rows, unread) = parsed(rows, |r| {
                let m = row(r, "edge", &["src", "dst", "props", "repeated"])?;
                Ok(EdgeRow {
                    src: key(m, "src")?,
                    dst: key(m, "dst")?,
                    props: props(m)?,
                    repeated: repeated(m)?,
                })
            });
            let mut batch = {
                // Held to resolve the end nodes only, and taken after the state check: an idle
                // or refused session must not keep the database open.
                let db = databases
                    .get(graph)
                    .ok_or_else(|| Failed(format!("database {graph:?} is unavailable")))?;
                reader.edges(&db, &rel, (&src_label, &dst_label), &rows)
            };
            // Skipped, as the transactional path skips an edge whose end is absent.
            let missing = std::mem::take(&mut batch.missing);
            let (accepted, result) = session.add(&session.edges, |l| l.add_edges(batch))?;
            result.map_err(|e| {
                Failed(format!(
                    "{e} ({accepted} edges of this call before it are kept)"
                ))
            })?;
            match unread {
                Some(e) => Err(e),
                None => Ok(vec![vec![
                    int(accepted),
                    int(missing.len() as u64),
                    PackValue::List(missing.into_iter().map(|i| int(i as u64)).collect()),
                ]]),
            }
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
                .filter(|s| s.database == graph)
                .map(|s| {
                    vec![
                        PackValue::String(s.id.clone()),
                        PackValue::String(s.database.clone()),
                        strings(&s.labels),
                        strings(&s.rels),
                        int(s.nodes.load(Ordering::Relaxed) + s.edges.load(Ordering::Relaxed)),
                        int(s.held.get()),
                        int(s.idle().as_secs()),
                        int(s.scratch.load(Ordering::Relaxed)),
                    ]
                })
                .collect())
        }
    }
}

fn publish(databases: &Databases, session: &Session) -> Result<Vec<Vec<PackValue>>, Refusal> {
    let sessions = databases.bulk();
    let name = session.database.as_str();
    // The mutex is held to change the state only: neither the merge nor the drain below may
    // block other calls on it.
    let taken = {
        let mut state = session.lock();
        match std::mem::replace(&mut *state, State::Publishing) {
            State::Publishing => return Err(Failed("the session is already publishing".into())),
            State::Done => {
                *state = State::Done;
                return Err(Failed("the session has ended".into()));
            }
            taken => taken,
        }
    };
    let load = match taken {
        // The database stays in service while the loader merges its files.
        State::Open(loader) => {
            // A panic must not leave the session publishing for ever.
            let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                assert!(!sessions.told(1), "injected panic");
                (*loader).finish()
            }));
            match finished {
                Ok(Ok(prepared)) => Box::new(prepared),
                failed => {
                    *session.lock() = State::Done;
                    sessions.map().remove(&session.id);
                    return Err(match failed {
                        Ok(Err(e)) => bulk_failed(e),
                        _ => Failed("the publish panicked; nothing was written".into()),
                    });
                }
            }
        }
        State::Prepared(load) => load,
        State::Publishing | State::Done => unreachable!("returned above"),
    };
    let started = Instant::now();
    // Out of service: new work on the database fails, retryably, until it is put back.
    let mut arc = match databases.take_for_bulk(name) {
        Ok(arc) => arc,
        Err(e) => {
            session.keep(load);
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
                    session.keep(load);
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
        // The rows are there, but the store would refuse every write until it is opened again.
        Ok(Ok(_)) if db.needs_reopen() || sessions.told(2) => {
            drop(db);
            databases.reopen_after_bulk(name).map_err(|why| {
                Failed(format!(
                    "the rows were published, but {why}; restart the server to use the database"
                ))
            })
        }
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
