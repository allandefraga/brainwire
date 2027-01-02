//! What the Bolt listener counted since the process started. Numbers only: no query text, no
//! name of a graph or a user.
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Upper bounds of the histogram of statement times, in milliseconds.
pub const BUCKETS_MS: [u64; 12] = [
    1, 5, 10, 25, 50, 100, 250, 500, 1_000, 5_000, 10_000, 30_000,
];

#[derive(Default)]
struct Counters {
    connections_open: AtomicU64,
    connections_refused: AtomicU64,
    connections_closed: [AtomicU64; Closed::ALL.len()],
    logins_refused: AtomicU64,
    statement_micros: AtomicU64,
    /// One place per bound and one for what is slower than all of them.
    statements: [AtomicU64; BUCKETS_MS.len() + 1],
    client_errors: AtomicU64,
    transient_errors: AtomicU64,
    database_errors: AtomicU64,
    /// Refusals for want of memory, by [`REASONS`], and those of no known reason.
    memory_refused: [AtomicU64; REASONS.len() + 1],
    message_bytes: AtomicU64,
    messages_waiting: AtomicU64,
}

/// Why memory was refused, as the error tells its client.
pub const REASONS: [&str; 6] = [
    "statement_limit",
    "query_pool",
    "process_limit",
    "process_monitor",
    "cgroup",
    "ingress",
];

static COUNTERS: std::sync::LazyLock<Counters> = std::sync::LazyLock::new(Counters::default);

#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    pub connections_open: u64,
    pub connections_refused: u64,
    /// In the order of [`Closed::ALL`].
    pub connections_closed: [u64; Closed::ALL.len()],
    pub logins_refused: u64,
    /// Time the server worked on the statements it finished.
    pub statement_time: Duration,
    /// Statements finished, by the bucket of their time (not cumulative).
    pub statements: [u64; BUCKETS_MS.len() + 1],
    /// Failures by the class of their Neo4j status code.
    pub client_errors: u64,
    pub transient_errors: u64,
    pub database_errors: u64,
    /// Refusals for want of memory, by [`REASONS`], and last those of no known reason.
    pub memory_refused: [u64; REASONS.len() + 1],
    /// Memory that messages of clients hold while they are read and run.
    pub message_bytes: u64,
    /// Messages that wait for such memory.
    pub messages_waiting: u64,
}

pub fn snapshot() -> Snapshot {
    let c = &*COUNTERS;
    Snapshot {
        connections_open: c.connections_open.load(Relaxed),
        connections_refused: c.connections_refused.load(Relaxed),
        connections_closed: std::array::from_fn(|i| c.connections_closed[i].load(Relaxed)),
        logins_refused: c.logins_refused.load(Relaxed),
        statement_time: Duration::from_micros(c.statement_micros.load(Relaxed)),
        statements: std::array::from_fn(|i| c.statements[i].load(Relaxed)),
        client_errors: c.client_errors.load(Relaxed),
        transient_errors: c.transient_errors.load(Relaxed),
        database_errors: c.database_errors.load(Relaxed),
        memory_refused: std::array::from_fn(|i| c.memory_refused[i].load(Relaxed)),
        message_bytes: c.message_bytes.load(Relaxed),
        messages_waiting: c.messages_waiting.load(Relaxed),
    }
}

/// Why the server and an admitted client parted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closed {
    Client,
    HandshakeFailed,
    HandshakeTimeout,
    TlsFailed,
    TlsTimeout,
    LoginFailed,
    LoginTimeout,
    IoTimeout,
    Protocol,
    ProxyHeader,
    PeerLimit,
    Evicted,
    Shutdown,
    Error,
}

impl Closed {
    /// Each with its label in the metrics.
    pub const ALL: [(Self, &'static str); 14] = [
        (Self::Client, "client"),
        (Self::HandshakeFailed, "handshake_failed"),
        (Self::HandshakeTimeout, "handshake_timeout"),
        (Self::TlsFailed, "tls_failed"),
        (Self::TlsTimeout, "tls_timeout"),
        (Self::LoginFailed, "login_failed"),
        (Self::LoginTimeout, "login_timeout"),
        (Self::IoTimeout, "io_timeout"),
        (Self::Protocol, "protocol"),
        (Self::ProxyHeader, "proxy_header"),
        (Self::PeerLimit, "peer_limit"),
        (Self::Evicted, "evicted"),
        (Self::Shutdown, "shutdown"),
        (Self::Error, "error"),
    ];

    /// What an IO error says about it: errors of this server carry their reason.
    pub(crate) fn of(error: &std::io::Error) -> Self {
        use std::io::ErrorKind::*;
        let own = error.get_ref().and_then(|own| own.downcast_ref::<Self>());
        match error.kind() {
            _ if own.is_some() => own.copied().unwrap_or(Self::Error),
            UnexpectedEof | ConnectionReset | ConnectionAborted | BrokenPipe | NotConnected => {
                Self::Client
            }
            TimedOut => Self::IoTimeout,
            _ => Self::Error,
        }
    }

    /// The error of a connection whose time is up.
    pub(crate) fn timed_out(self) -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::TimedOut, self)
    }
}

impl std::fmt::Display for Closed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Client => "the client closed it",
            Self::HandshakeFailed => "it did not speak Bolt, or no version this server knows",
            Self::HandshakeTimeout => "no Bolt handshake in time",
            Self::TlsFailed => "the TLS handshake failed",
            Self::TlsTimeout => "no TLS handshake in time",
            Self::LoginFailed => "the login was refused",
            Self::LoginTimeout => "no login in time",
            Self::IoTimeout => "nothing came, or nothing was read, for server.io_timeout_ms",
            Self::Protocol => "a message broke the protocol or was too large",
            Self::ProxyHeader => "a proxy it trusts sent no valid PROXY protocol v2 header",
            Self::PeerLimit => "its address has server.max_connections_per_peer connections",
            Self::Evicted => "it had not logged on and another client needed the place",
            Self::Shutdown => "the server stops",
            Self::Error => "the server failed",
        })
    }
}
impl std::error::Error for Closed {}

/// At most one log line a minute for what a client can cause as often as it likes.
#[derive(Default)]
pub struct Throttle(Mutex<(Option<Instant>, u64)>);

impl Throttle {
    pub const fn new() -> Self {
        Self(Mutex::new((None, 0)))
    }

    /// The words to end the line with, if it is time for one: they count those left out.
    pub fn pass(&self) -> Option<String> {
        let mut last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if (last.0).is_some_and(|at| at.elapsed() < Duration::from_secs(60)) {
            last.1 += 1;
            return None;
        }
        let left_out = std::mem::take(&mut last.1);
        last.0 = Some(Instant::now());
        Some(match left_out {
            0 => String::new(),
            n => format!(" ({n} more since the last such line)"),
        })
    }
}

static CLOSED_LINES: [Throttle; Closed::ALL.len()] = [const { Throttle::new() }; Closed::ALL.len()];

/// Counts an admitted connection for as long as it is held, and then why it ended.
pub(crate) struct Open(Closed);

impl Open {
    pub(crate) fn new() -> Self {
        COUNTERS.connections_open.fetch_add(1, Relaxed);
        // What stays if its task panics.
        Self(Closed::Error)
    }

    pub(crate) fn ended(&mut self, reason: Closed, client: IpAddr) {
        self.0 = reason;
        // These are no news: clients come and go, and a shutdown has its own lines.
        if matches!(reason, Closed::Client | Closed::Shutdown) {
            return;
        }
        if let Some(more) = CLOSED_LINES[reason as usize].pass() {
            eprintln!("brainwire: closed a connection from {client}: {reason}{more}");
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        COUNTERS.connections_open.fetch_sub(1, Relaxed);
        COUNTERS.connections_closed[self.0 as usize].fetch_add(1, Relaxed);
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

pub(crate) fn memory_refused(reason: &str) {
    let known = REASONS.iter().position(|r| *r == reason);
    COUNTERS.memory_refused[known.unwrap_or(REASONS.len())].fetch_add(1, Relaxed);
}

pub(crate) fn message_bytes(taken: usize, given_back: usize) {
    COUNTERS.message_bytes.fetch_add(taken as u64, Relaxed);
    COUNTERS.message_bytes.fetch_sub(given_back as u64, Relaxed);
}

pub(crate) fn messages_waiting(more: u64, fewer: u64) {
    COUNTERS.messages_waiting.fetch_add(more, Relaxed);
    COUNTERS.messages_waiting.fetch_sub(fewer, Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_have_their_place_and_errors_carry_them() {
        for (i, (reason, label)) in Closed::ALL.iter().enumerate() {
            assert_eq!(*reason as usize, i, "{label}");
            assert_eq!(Closed::of(&reason.timed_out()), *reason);
        }
        let of = |kind: std::io::ErrorKind| Closed::of(&kind.into());
        assert_eq!(of(std::io::ErrorKind::UnexpectedEof), Closed::Client);
        assert_eq!(of(std::io::ErrorKind::TimedOut), Closed::IoTimeout);
        assert_eq!(of(std::io::ErrorKind::Other), Closed::Error);
    }

    #[test]
    fn a_line_passes_once_a_minute_and_counts_the_rest() {
        let lines = Throttle::new();
        assert_eq!(lines.pass().as_deref(), Some(""));
        assert_eq!((lines.pass(), lines.pass()), (None, None));
        lines.0.lock().unwrap().0 = Instant::now().checked_sub(Duration::from_secs(61));
        assert!(lines.pass().unwrap().contains("2 more"));
    }
}
