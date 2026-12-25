//! What the Bolt listener counted since the process started. Numbers only: no query text, no
//! name of a graph or a user.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// Upper bounds of the histogram of statement times, in milliseconds.
pub const BUCKETS_MS: [u64; 12] = [
    1, 5, 10, 25, 50, 100, 250, 500, 1_000, 5_000, 10_000, 30_000,
];

#[derive(Default)]
struct Counters {
    connections_open: AtomicU64,
    connections_refused: AtomicU64,
    logins_refused: AtomicU64,
    statement_micros: AtomicU64,
    /// One place per bound and one for what is slower than all of them.
    statements: [AtomicU64; BUCKETS_MS.len() + 1],
    client_errors: AtomicU64,
    transient_errors: AtomicU64,
    database_errors: AtomicU64,
}

static COUNTERS: std::sync::LazyLock<Counters> = std::sync::LazyLock::new(Counters::default);

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub connections_open: u64,
    pub connections_refused: u64,
    pub logins_refused: u64,
    /// Time the server worked on the statements it finished.
    pub statement_time: Duration,
    /// Statements finished, by the bucket of their time (not cumulative).
    pub statements: [u64; BUCKETS_MS.len() + 1],
    /// Failures by the class of their Neo4j status code.
    pub client_errors: u64,
    pub transient_errors: u64,
    pub database_errors: u64,
}

pub fn snapshot() -> Snapshot {
    let c = &*COUNTERS;
    Snapshot {
        connections_open: c.connections_open.load(Relaxed),
        connections_refused: c.connections_refused.load(Relaxed),
        logins_refused: c.logins_refused.load(Relaxed),
        statement_time: Duration::from_micros(c.statement_micros.load(Relaxed)),
        statements: std::array::from_fn(|i| c.statements[i].load(Relaxed)),
        client_errors: c.client_errors.load(Relaxed),
        transient_errors: c.transient_errors.load(Relaxed),
        database_errors: c.database_errors.load(Relaxed),
    }
}

/// Counts an admitted connection for as long as it is held.
pub(crate) struct Open(());

impl Open {
    pub(crate) fn new() -> Self {
        COUNTERS.connections_open.fetch_add(1, Relaxed);
        Self(())
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        COUNTERS.connections_open.fetch_sub(1, Relaxed);
    }
}

pub(crate) fn refused() {
    COUNTERS.connections_refused.fetch_add(1, Relaxed);
}

pub(crate) fn login_refused() {
    COUNTERS.logins_refused.fetch_add(1, Relaxed);
}

pub(crate) fn finished(took: Duration) {
    let c = &*COUNTERS;
    let bucket = BUCKETS_MS.partition_point(|&ms| Duration::from_millis(ms) < took);
    c.statements[bucket].fetch_add(1, Relaxed);
    let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
    c.statement_micros.fetch_add(micros, Relaxed);
}

pub(crate) fn failed(code: &str) {
    let c = &*COUNTERS;
    match code.split('.').nth(1) {
        Some("ClientError") => &c.client_errors,
        Some("TransientError") => &c.transient_errors,
        _ => &c.database_errors,
    }
    .fetch_add(1, Relaxed);
}
