//! The audit and slow-statement log (docs/audit-log.md): one JSON object per line in a file
//! only its owner may read. Sessions put lines in a bounded queue and never wait; one thread
//! writes them. A line that finds the queue full, or that the disk refuses, is lost and counted.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use serde::Serialize;
use sha2::{Digest as _, Sha256};

/// Lines waiting for the writer. Each holds a few KiB at most.
const QUEUE: usize = 4096;
/// What the writer gives the disk at once.
const BATCH: usize = 64 << 10;
/// Longest shape, text or name in a line.
const MAX_TEXT: usize = 4096;
/// Tokens and their hashes are this many hex digits; no name needs as many.
const SECRET_DIGITS: usize = 64;
/// How long [`Log::stop`] waits for the disk.
const STOP: Duration = Duration::from_secs(2);

/// Which statements get a line. The others do too when they are slow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// Slow statements only: no logins either.
    Off,
    /// Logins, refusals, and changes of schema, permissions and databases.
    Admin,
    /// And writes.
    Write,
    /// And reads.
    All,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub file: PathBuf,
    pub level: Level,
    /// Statements that take this long get a line at every level.
    pub slow: Option<Duration>,
    /// Keep the text of reads and writes, with the literals in it.
    pub statement_text: bool,
    /// The size a file is rotated at, and how many rotated ones are kept.
    pub max_bytes: u64,
    pub keep: u64,
    /// The graph of a session that names none.
    pub default_graph: String,
}

#[derive(Default)]
struct Counters {
    written: AtomicU64,
    queue_full: AtomicU64,
    disk: AtomicU64,
}

/// Lines since the start of the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub written: u64,
    pub lost_queue: u64,
    pub lost_disk: u64,
}

pub struct Log {
    options: Options,
    queue: SyncSender<Message>,
    counters: Arc<Counters>,
    connections: AtomicU64,
}

enum Message {
    Line(Box<Line>),
    Stop(Sender<()>),
}

#[derive(Serialize)]
struct Line {
    #[serde(skip)]
    at: SystemTime,
    time: String,
    event: &'static str,
    outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    connection: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tx: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    login: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    graph: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kind: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    slow: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    fingerprint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    shape: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lines: Option<u64>,
}

impl Line {
    fn new(event: &'static str, outcome: &str) -> Self {
        Line {
            at: SystemTime::now(),
            time: String::new(),
            event,
            outcome: outcome.into(),
            reason: None,
            connection: None,
            tx: None,
            login: None,
            client: None,
            graph: None,
            kind: None,
            ms: None,
            rows: None,
            slow: false,
            fingerprint: None,
            shape: None,
            text: None,
            lines: None,
        }
    }
}

impl Log {
    /// Opens the file and starts the writer. An error is a path this process cannot append to
    /// or rotate.
    pub fn start(options: Options) -> Result<Self, String> {
        let sink = Sink::open(&options.file, options.max_bytes, options.keep)
            .map_err(|e| format!("cannot write audit.file {}: {e}", options.file.display()))?;
        let (queue, lines) = sync_channel(QUEUE);
        let counters = Arc::<Counters>::default();
        let seen = Arc::clone(&counters);
        std::thread::Builder::new()
            .name("audit-log".into())
            .spawn(move || write(lines, sink, &seen))
            .map_err(|e| format!("cannot start the audit log writer: {e}"))?;
        let log = Log {
            options,
            queue,
            counters,
            connections: AtomicU64::new(0),
        };
        log.put(Line::new("server", "started"));
        Ok(log)
    }

    /// The last line, after every one before it. Waits a moment for the disk, not for ever.
    pub fn stop(&self) {
        self.put(Line::new("server", "stopped"));
        let end = Instant::now() + STOP;
        let (done, written) = channel();
        let mut message = Message::Stop(done);
        while let Err(TrySendError::Full(back)) = self.queue.try_send(message) {
            if Instant::now() >= end {
                return;
            }
            message = back;
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = written.recv_timeout(STOP);
    }

    pub fn counts(&self) -> Counts {
        Counts {
            written: self.counters.written.load(Relaxed),
            lost_queue: self.counters.queue_full.load(Relaxed),
            lost_disk: self.counters.disk.load(Relaxed),
        }
    }

    /// Something the server did by itself.
    pub fn event(&self, event: &'static str, outcome: &str) {
        if self.options.level > Level::Off {
            self.put(Line::new(event, outcome));
        }
    }

    fn put(&self, line: Line) {
        if self.queue.try_send(Message::Line(Box::new(line))).is_err() {
            self.counters.queue_full.fetch_add(1, Relaxed);
        }
    }

    fn wants(&self, kind: &str, outcome: &str) -> bool {
        match self.options.level {
            Level::Off => false,
            Level::Admin => !matches!(kind, "read" | "write") || denied(outcome),
            Level::Write => kind != "read" || denied(outcome),
            Level::All => true,
        }
    }
}

fn denied(code: &str) -> bool {
    code.starts_with("Neo.ClientError.Security.")
}

/// A statement from its RUN to the end of its result.
pub(crate) struct Statement {
    kind: &'static str,
    shape: Option<String>,
    text: Option<String>,
    /// Rows sent to the client.
    pub(crate) rows: u64,
    /// Time worked on it in earlier requests.
    work: Duration,
}

/// What one session tells the log.
pub(crate) struct Audit {
    log: Arc<Log>,
    connection: u64,
    client: String,
    login: Option<String>,
    /// Transactions of this connection so far.
    tx: u64,
    graph: Option<String>,
    /// The transaction was begun by BEGIN, and has lines its end matters to.
    explicit: bool,
    changed: bool,
    /// When the request in hand arrived.
    request: Instant,
    /// The statement of the request in hand, unless its result is open.
    pub(crate) running: Option<Statement>,
}

impl Audit {
    pub(crate) fn new(log: Arc<Log>, client: std::net::SocketAddr) -> Self {
        Audit {
            connection: log.connections.fetch_add(1, Relaxed) + 1,
            log,
            client: client.to_string(),
            login: None,
            tx: 0,
            graph: None,
            explicit: false,
            changed: false,
            request: Instant::now(),
            running: None,
        }
    }

    pub(crate) fn request(&mut self) {
        self.request = Instant::now();
    }

    pub(crate) fn begin(&mut self, graph: Option<String>, explicit: bool) {
        self.tx += 1;
        self.graph = graph;
        self.explicit = explicit;
        self.changed = false;
    }

    /// `described` is what the engine says of `query`, see `QueryEngine::describe`.
    pub(crate) fn run(&mut self, query: &str, described: Option<(&'static str, String)>) {
        let (kind, shape) = match described {
            Some((kind, shape)) => (kind, Some(shape)),
            None => ("unknown", None),
        };
        // Administrative statements carry credentials, and one that was not understood may.
        let text = self.log.options.statement_text && matches!(kind, "read" | "write");
        self.running = Some(Statement {
            kind,
            shape,
            // Not all of it: a statement may be as large as a message.
            text: text.then(|| clean(query)),
            rows: 0,
            work: Duration::ZERO,
        });
    }

    /// The RUN answered: its statement, for the open result. `engine_kind` is the `type` of
    /// the summary, which has the last word on what only looked like a read.
    pub(crate) fn ran(&mut self, engine_kind: Option<&str>) -> Option<Statement> {
        let mut statement = self.running.take()?;
        if statement.kind == "read" {
            match engine_kind {
                Some("w" | "rw") => statement.kind = "write",
                Some("s") => statement.kind = "schema",
                _ => {}
            }
        }
        self.paused(&mut statement);
        Some(statement)
    }

    /// The request in hand ends and the result of `statement` stays open.
    pub(crate) fn paused(&self, statement: &mut Statement) {
        statement.work += self.request.elapsed();
    }

    /// Ends the running statement.
    pub(crate) fn finish(&mut self, outcome: &str) {
        if let Some(mut statement) = self.running.take() {
            self.paused(&mut statement);
            self.put(statement, outcome);
        }
    }

    /// A statement whose result the client did not read to its end.
    pub(crate) fn abandoned(&mut self, statement: Statement) {
        self.put(statement, "abandoned");
    }

    fn put(&mut self, statement: Statement, outcome: &str) {
        let work = statement.work;
        let slow = self.log.options.slow.is_some_and(|limit| work >= limit);
        if !slow && !self.log.wants(statement.kind, outcome) {
            return;
        }
        self.changed |= statement.kind != "read";
        let mut line = self.line("statement", outcome);
        line.kind = Some(statement.kind);
        line.ms = Some((work.as_micros() as f64) / 1e3);
        line.rows = Some(statement.rows);
        line.slow = slow;
        if let Some(shape) = statement.shape {
            let digest = Sha256::digest(shape.as_bytes());
            line.fingerprint = Some(digest[..8].iter().map(|b| format!("{b:02x}")).collect());
            line.shape = Some(clean(&shape));
        }
        line.text = statement.text;
        self.log.put(line);
    }

    /// The transaction ended by COMMIT or was rolled back.
    pub(crate) fn ended(&mut self, event: &'static str, outcome: &str) {
        if std::mem::take(&mut self.changed) && self.explicit {
            self.log.put(self.line(event, outcome));
        }
    }

    /// A request without a statement failed.
    pub(crate) fn refused(&mut self, graph: Option<&str>, code: &str) {
        if denied(code) && self.log.options.level > Level::Off {
            let mut line = self.line("access", code);
            line.tx = None;
            line.graph = Some(self.named(graph));
            self.log.put(line);
        }
    }

    pub(crate) fn login(
        &mut self,
        login: Option<String>,
        outcome: &str,
        reason: Option<&'static str>,
    ) {
        self.login = login;
        if self.log.options.level > Level::Off {
            let mut line = self.line("login", outcome);
            (line.tx, line.graph, line.reason) = (None, None, reason);
            self.log.put(line);
        }
    }

    pub(crate) fn logged_off(&mut self) {
        self.login = None;
    }

    fn named(&self, graph: Option<&str>) -> String {
        clean(graph.unwrap_or(&self.log.options.default_graph))
    }

    fn line(&self, event: &'static str, outcome: &str) -> Line {
        Line {
            connection: Some(self.connection),
            tx: Some(self.tx),
            login: self.login.clone(),
            client: Some(self.client.clone()),
            graph: Some(self.named(self.graph.as_deref())),
            ..Line::new(event, outcome)
        }
    }
}

/// `text` as a line may hold it: a length limit, nothing shaped like a token, and no character
/// that a terminal obeys or a reader takes for the end of a line. JSON escapes the rest.
fn clean(text: &str) -> String {
    let mut out = String::with_capacity(text.len().min(MAX_TEXT) + 4);
    let mut digits = 0;
    for c in text.chars() {
        digits = if c.is_ascii_hexdigit() { digits + 1 } else { 0 };
        if digits >= SECRET_DIGITS {
            if digits == SECRET_DIGITS {
                out.truncate(out.len() - (SECRET_DIGITS - 1));
                out.push('?');
            }
            continue;
        }
        if out.len() >= MAX_TEXT {
            // Not the beginning of what would have been hidden.
            out.truncate(out.len() - digits.saturating_sub(1));
            out.push('…');
            break;
        }
        out.push(match c {
            '\n' | '\r' | '\t' => c,
            '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}' => '\u{fffd}',
            c if c.is_control() => '\u{fffd}',
            c => c,
        });
    }
    out
}

/// `2026-12-25T10:20:30.123456Z`.
fn utc(at: SystemTime) -> String {
    let since = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    let (days, seconds) = (since.as_secs() / 86_400, since.as_secs() % 86_400);
    let (year, month, day) = brainwire_core::temporal::civil(days as i64);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:06}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        since.subsec_micros()
    )
}

/// The writer thread, until the log is dropped or stopped.
fn write(messages: Receiver<Message>, mut sink: Sink, counters: &Counters) {
    let mut batch = Vec::new();
    // Lost lines already told of in the file, and when the server's own log last was.
    let mut told = 0;
    let mut warned: Option<Instant> = None;
    while let Ok(first) = messages.recv() {
        let (mut next, mut lines, mut stop) = (Some(first), 0, None);
        let mut add = |mut line: Line| {
            line.time = utc(line.at);
            // Only strings and numbers: it cannot fail.
            if serde_json::to_writer(&mut batch, &line).is_ok() {
                batch.push(b'\n');
            }
            batch.len()
        };
        let lost = counters.queue_full.load(Relaxed) + counters.disk.load(Relaxed);
        if lost > told {
            add(Line {
                lines: Some(lost - told),
                ..Line::new("lost", "lost")
            });
        }
        while let Some(message) = next {
            match message {
                Message::Line(line) => {
                    lines += 1;
                    next = if add(*line) < BATCH {
                        messages.try_recv().ok()
                    } else {
                        None
                    };
                }
                Message::Stop(done) => {
                    stop = Some(done);
                    next = None;
                }
            }
        }
        let cause = match sink.append(&batch) {
            Ok(()) => {
                counters.written.fetch_add(lines, Relaxed);
                let news = lost > told;
                told = lost;
                news.then(|| "the queue was full or the file could not be written".to_owned())
            }
            Err(e) => {
                counters.disk.fetch_add(lines, Relaxed);
                Some(format!("cannot write {}: {e}", sink.path.display()))
            }
        };
        batch.clear();
        if let Some(cause) = cause {
            if warned.is_none_or(|at| at.elapsed() >= Duration::from_secs(60)) {
                warned = Some(Instant::now());
                let lost = counters.queue_full.load(Relaxed) + counters.disk.load(Relaxed);
                eprintln!("warning: audit log: {lost} line(s) lost since the start; {cause}");
            }
        }
        if let Some(done) = stop {
            let _ = done.send(());
            return;
        }
    }
}

/// The file, and the rotated ones beside it: `<path>.1` is the newest.
struct Sink {
    path: PathBuf,
    file: File,
    size: u64,
    max: u64,
    keep: u64,
    /// The last write failed, maybe in the middle of a line.
    torn: bool,
}

fn rotated(path: &Path, n: u64) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".{n}"));
    name.into()
}

fn open(path: &Path) -> std::io::Result<File> {
    let file = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("not a regular file"));
    }
    // It may have been there with other permissions.
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

impl Sink {
    fn open(path: &Path, max: u64, keep: u64) -> std::io::Result<Self> {
        let file = open(path)?;
        // Rotation needs the directory: better told now than when the file is full.
        let probe = rotated(path, 0);
        match File::create(&probe).and_then(|_| fs::remove_file(&probe)) {
            Err(e) if e.kind() != ErrorKind::StorageFull => {
                return Err(std::io::Error::new(
                    e.kind(),
                    format!("its directory must be writable too, to rotate it: {e}"),
                ))
            }
            _ => {}
        }
        // What a larger `audit.keep` left.
        let mut n = keep + 1;
        while fs::remove_file(rotated(path, n)).is_ok() {
            n += 1;
        }
        Ok(Sink {
            path: path.into(),
            size: file.metadata()?.len(),
            file,
            max,
            keep,
            torn: false,
        })
    }

    fn append(&mut self, lines: &[u8]) -> std::io::Result<()> {
        if self.size > 0 && self.size + lines.len() as u64 > self.max {
            // A file that cannot be rotated does not grow either.
            self.rotate()?;
        }
        if self.torn {
            self.file.write_all(b"\n")?;
            self.size += 1;
        }
        self.torn = true;
        self.file.write_all(lines)?;
        self.torn = false;
        self.size += lines.len() as u64;
        Ok(())
    }

    fn rotate(&mut self) -> std::io::Result<()> {
        // Gone when an earlier try got this far and could not open the new one.
        if self.path.exists() {
            for n in (1..self.keep).rev() {
                match fs::rename(rotated(&self.path, n), rotated(&self.path, n + 1)) {
                    Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
            }
            if self.keep == 0 {
                fs::remove_file(&self.path)?;
            } else {
                fs::rename(&self.path, rotated(&self.path, 1))?;
            }
        }
        self.file = open(&self.path)?;
        (self.size, self.torn) = (0, false);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn options(file: PathBuf) -> Options {
        Options {
            file,
            level: Level::All,
            slow: None,
            statement_text: false,
            max_bytes: 1 << 20,
            keep: 2,
            default_graph: "main".into(),
        }
    }

    fn session(log: &Arc<Log>) -> Audit {
        Audit::new(Arc::clone(log), "192.0.2.7:4711".parse().unwrap())
    }

    fn lines(path: &Path) -> Vec<Value> {
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}")))
            .collect()
    }

    #[test]
    fn a_line_is_one_json_object_whatever_a_client_sends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.log");
        let mut options = options(path.clone());
        options.statement_text = true;
        let log = Arc::new(Log::start(options).unwrap());
        let mut audit = session(&log);
        audit.login(Some("writer".into()), "ok", None);
        audit.begin(
            Some("a\"\n{\"event\":\"login\"}\u{1b}[2J\u{2028}".into()),
            false,
        );
        audit.run(
            "MERGE (n)\r\n// x",
            Some(("write", "MERGE (`\n\u{9b}`)".into())),
        );
        audit.finish("ok");
        // Only reads and writes keep their text: an administrative one carries credentials.
        audit.run(
            "CALL dbms.x('hunter2')",
            Some(("admin", "CALL dbms.x(?)".into())),
        );
        audit.finish("ok");
        audit.run("SELECT 'hunter2", None);
        audit.finish("Neo.ClientError.Statement.SyntaxError");
        log.stop();

        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let raw = fs::read_to_string(&path).unwrap();
        assert!(!raw.contains("hunter2"));
        assert!(raw.chars().all(|c| c == '\n' || !c.is_control()), "{raw}");
        let lines = lines(&path);
        let events: Vec<_> = lines.iter().map(|l| l["event"].as_str().unwrap()).collect();
        let statement = "statement";
        assert_eq!(
            events,
            ["server", "login", statement, statement, statement, "server"]
        );
        let write = &lines[2];
        assert_eq!(write["login"], "writer");
        assert_eq!(write["client"], "192.0.2.7:4711");
        assert_eq!((&write["connection"], &write["tx"]), (&1.into(), &1.into()));
        assert_eq!(
            write["graph"],
            "a\"\n{\"event\":\"login\"}\u{fffd}[2J\u{fffd}"
        );
        assert_eq!(write["shape"], "MERGE (`\n\u{fffd}`)");
        assert_eq!(write["text"], "MERGE (n)\r\n// x");
        assert_eq!(write["fingerprint"].as_str().unwrap().len(), 16);
        assert!(write["ms"].as_f64().unwrap() >= 0.0);
        let time = write["time"].as_str().unwrap();
        assert!(time.len() == 27 && time.ends_with('Z'), "{time}");
        assert_eq!(lines[4]["kind"], "unknown");
        assert_eq!(lines[4].get("shape"), None);
        assert_eq!(
            log.counts(),
            Counts {
                written: 6,
                lost_queue: 0,
                lost_disk: 0
            }
        );
    }

    #[test]
    fn what_looks_like_a_token_is_hidden_and_long_text_is_cut() {
        let token = "0123456789abcdef".repeat(4);
        assert_eq!(clean(&format!("CREATE (:{token})")), "CREATE (:?)");
        assert_eq!(clean(&format!("{token}ff, {token}")), "?, ?");
        assert_eq!(clean(&token[1..]), token[1..]);
        let long = clean(&"é".repeat(MAX_TEXT));
        assert!(long.len() <= MAX_TEXT + '…'.len_utf8() && long.ends_with('…'));
        // A token across the limit does not leave its beginning.
        let across = clean(&format!("{}{token}", "x".repeat(MAX_TEXT - 40)));
        assert!(!across.contains("0123"), "{across}");
        assert_eq!(utc(SystemTime::UNIX_EPOCH), "1970-01-01T00:00:00.000000Z");
        let leap = SystemTime::UNIX_EPOCH + Duration::from_micros(1_709_210_096_000_007);
        assert_eq!(utc(leap), "2024-02-29T12:34:56.000007Z");
    }

    #[test]
    fn a_level_keeps_its_kinds_and_a_slow_or_denied_statement_is_kept_besides() {
        const DENIED: &str = "Neo.ClientError.Security.Forbidden";
        let logged = |level, slow, kind: &'static str, outcome: &str| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("audit.log");
            let options = Options {
                level,
                slow,
                ..options(path.clone())
            };
            let log = Arc::new(Log::start(options).unwrap());
            let mut audit = session(&log);
            audit.run("", Some((kind, String::new())));
            audit.finish(outcome);
            log.stop();
            let line = lines(&path).into_iter().find(|l| l["event"] == "statement");
            line.is_some_and(|l| (l["slow"] == true) == slow.is_some())
        };
        for (level, kinds) in [
            (Level::Off, &[][..]),
            (
                Level::Admin,
                &["schema", "database", "acl", "admin", "unknown"],
            ),
            (
                Level::Write,
                &["schema", "database", "acl", "admin", "unknown", "write"],
            ),
        ] {
            for kind in [
                "schema", "database", "acl", "admin", "unknown", "write", "read",
            ] {
                assert_eq!(
                    logged(level, None, kind, "ok"),
                    kinds.contains(&kind),
                    "{kind}"
                );
                assert_eq!(logged(level, None, kind, DENIED), level > Level::Off);
                assert!(logged(level, Some(Duration::ZERO), kind, "ok"));
            }
        }
        assert!(logged(Level::All, None, "read", "ok"));
    }

    #[test]
    fn files_rotate_at_their_size_and_only_so_many_stay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.log");
        fs::write(&path, "").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        fs::write(rotated(&path, 3), "of a larger audit.keep").unwrap();
        let mut sink = Sink::open(&path, 100, 2).unwrap();
        for n in 0..10 {
            sink.append(format!("{n}{}\n", "-".repeat(48)).as_bytes())
                .unwrap();
        }
        let first = |n| match n {
            0 => fs::read_to_string(&path),
            n => fs::read_to_string(rotated(&path, n)),
        };
        for (n, line) in [(0, '8'), (1, '6'), (2, '4')] {
            let text = first(n).unwrap();
            assert!(text.len() == 100 && text.starts_with(line), "{n}: {text}");
        }
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);
        for file in fs::read_dir(dir.path()).unwrap() {
            let mode = file.unwrap().metadata().unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // Reopened, it goes on where it was.
        let mut none = Sink::open(&path, 100, 0).unwrap();
        none.append(b"x\n").unwrap();
        assert_eq!(first(0).unwrap(), "x\n");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_path_that_cannot_be_written_or_rotated_is_an_error_at_the_start() {
        let dir = tempfile::tempdir().unwrap();
        for path in [dir.path().join("no/audit.log"), dir.path().into()] {
            let error = Log::start(options(path)).err().unwrap();
            assert!(error.starts_with("cannot write audit.file"), "{error}");
        }
    }

    #[test]
    fn lines_the_disk_refuses_are_counted_and_the_file_says_how_many() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.log");
        let mut sink = Sink::open(&path, 1 << 20, 1).unwrap();
        // The disk fails every write to a handle that is only open for reading.
        sink.file = File::open(&path).unwrap();
        let counters = Arc::<Counters>::default();
        let (queue, messages) = sync_channel(8);
        let put = |queue: &SyncSender<Message>| {
            let line = Box::new(Line::new("login", "ok"));
            queue.send(Message::Line(line)).unwrap();
        };
        let seen = Arc::clone(&counters);
        put(&queue);
        put(&queue);
        drop(queue);
        write(messages, sink, &seen);
        assert_eq!(counters.disk.load(Relaxed), 2);
        assert_eq!(counters.written.load(Relaxed), 0);

        // It works again: half a line is ended first, and the gap is told.
        fs::write(&path, "{\"time\":\"2026").unwrap();
        let mut sink = Sink::open(&path, 1 << 20, 1).unwrap();
        sink.torn = true;
        let (queue, messages) = sync_channel(8);
        put(&queue);
        drop(queue);
        write(messages, sink, &counters);
        let text = fs::read_to_string(&path).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        let lost: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(
            (&lost["event"], &lost["lines"]),
            (&"lost".into(), &2.into())
        );
        assert_eq!(counters.written.load(Relaxed), 1);
    }

    #[test]
    fn a_full_queue_loses_lines_and_never_waits() {
        let (queue, _writer_that_hangs) = sync_channel(4);
        let log = Log {
            options: options(PathBuf::new()),
            queue,
            counters: Default::default(),
            connections: AtomicU64::new(0),
        };
        for _ in 0..10 {
            log.event("policy", "reloaded");
        }
        assert_eq!(log.counts().lost_queue, 6);
        let started = Instant::now();
        log.stop();
        assert!(started.elapsed() < STOP * 2);
    }
}
