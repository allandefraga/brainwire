//! Redshift over the PostgreSQL protocol: simple query only (text results, no extended protocol,
//! no `COPY`, no binary format), TLS unless the host is loopback, one session per Brainwire
//! transaction holding its snapshot. Connections are pooled per (host, port, database, user): a
//! transaction takes an idle one, and returns it after its `ROLLBACK` unless it errored.
use super::{literal, src, wh_err, wrapped, Rows, Stop};
use crate::error::VirtualError;
use crate::mapping::{is_loopback, SourceSpec};
use crate::pushdown::{Pred, Scan};
use crate::sql::quote_ident;
use postgres::{Client, NoTls, SimpleQueryMessage};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Values per pushed `IN` list (one statement each); literals keep it far below Redshift's
/// 16 MB statement limit.
pub(crate) const IN_CHUNK: usize = 10_000;

/// Snapshot from the first SELECT on: Redshift maps every level to its serializable or snapshot
/// isolation; PostgreSQL needs REPEATABLE READ for the same.
const BEGIN: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// The text forms the decoding relies on, set on every connection: floats round-trip exactly
/// (Redshift's default `extra_float_digits = 0` sends 15 digits, 6 for REAL), dates are ISO and
/// timestamps with a zone are UTC.
const SESSION: &str =
    "SET extra_float_digits TO 2; SET datestyle TO 'ISO, MDY'; SET timezone TO 'UTC';";

/// `server.virtual_warehouse_pool_idle_secs`: how long an unused connection stays open.
static POOL_IDLE_SECS: AtomicU64 = AtomicU64::new(60);
/// `server.virtual_warehouse_pool_size`: the most idle connections kept (0: no pool).
static POOL_SIZE: AtomicUsize = AtomicUsize::new(8);

pub fn set_pool(idle_secs: u64, size: usize) {
    POOL_IDLE_SECS.store(idle_secs, Ordering::Relaxed);
    POOL_SIZE.store(size, Ordering::Relaxed);
}

/// Host, port, database, user, and a fingerprint of an online password (`None`: the
/// environment's): a connection is only reused under the credentials that opened it.
type Key = (String, u16, String, String, Option<u64>);

/// A connection between transactions: no transaction open, session settings applied.
struct Idle {
    client: Client,
    tls: Option<MakeRustlsConnect>,
    since: Instant,
    /// When the connection was opened: it is closed past `MAX_LIFETIME`, however busy.
    opened: Instant,
}

/// A connection older than this is closed when it comes back or is taken, so a rotated password,
/// a removed credential or a changed DNS answer reaches a busy pool too.
const MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);
/// The most a pooled connection's `BEGIN` or a transaction's closing `ROLLBACK` may take.
const ROUND_TRIP_LIMIT: Duration = Duration::from_secs(5);
/// How long a statement already cancelled (deadline, reset, limit) may still take to answer
/// before the connection is abandoned: a stalled server never answers a cancel.
const CANCEL_GRACE: Duration = Duration::from_secs(1);

static POOL: LazyLock<Mutex<HashMap<Key, Vec<Idle>>>> = LazyLock::new(Default::default);
static REAPER: std::sync::Once = std::sync::Once::new();

fn idle_for() -> Duration {
    Duration::from_secs(POOL_IDLE_SECS.load(Ordering::Relaxed))
}

/// Closes the idle connections past the idle time or the lifetime (all when `force`), off any
/// runtime.
fn sweep(force: bool) {
    let limit = idle_for();
    let dead: Vec<Idle> = {
        let mut pool = POOL.lock().unwrap_or_else(|p| p.into_inner());
        let mut dead = vec![];
        for list in pool.values_mut() {
            let (old, keep) = std::mem::take(list).into_iter().partition(|i| {
                force || i.since.elapsed() >= limit || i.opened.elapsed() >= MAX_LIFETIME
            });
            *list = keep;
            dead.extend(old);
        }
        pool.retain(|_, l| !l.is_empty());
        dead
    };
    if !dead.is_empty() {
        off_runtime(move || drop(dead));
    }
}

/// Closes every idle connection (tests).
pub fn close_idle() {
    sweep(true);
}

/// Idle connections held now.
pub fn idle_connections() -> usize {
    let pool = POOL.lock().unwrap_or_else(|p| p.into_inner());
    pool.values().map(Vec::len).sum()
}

fn take_idle(key: &Key) -> Option<Idle> {
    sweep(false);
    let mut pool = POOL.lock().unwrap_or_else(|p| p.into_inner());
    // Most recently used first: the others age out.
    pool.get_mut(key)?.pop()
}

fn put_idle(key: Key, idle: Idle) {
    REAPER.call_once(|| {
        // ponytail: one thread for the process, sweeping twice a second; a per-entry timer if
        // idle times in the tens of milliseconds ever matter.
        let _ = std::thread::Builder::new()
            .name("bw-wh-pool".into())
            .spawn(|| loop {
                std::thread::sleep(Duration::from_millis(500));
                sweep(false);
            });
    });
    let rejected = {
        let mut pool = POOL.lock().unwrap_or_else(|p| p.into_inner());
        let held: usize = pool.values().map(Vec::len).sum();
        if held >= POOL_SIZE.load(Ordering::Relaxed) {
            Some(idle)
        } else {
            pool.entry(key).or_default().push(idle);
            None
        }
    };
    if let Some(i) = rejected {
        off_runtime(move || drop(i));
    }
}

pub(crate) struct Redshift {
    host: String,
    port: u16,
    database: String,
    user: String,
    /// Set online (`dbms.vgraph.setCredentials`); otherwise PGPASSWORD or ~/.pgpass.
    password: Option<String>,
}

/// `~/.pgpass` (or `PGPASSFILE`): `host:port:database:user:password`, an unescaped `*` matches
/// anything, `\` escapes, and the password ends at the next unescaped `:`, as libpq reads it.
/// Read only when not readable by group or others.
fn pgpass(host: &str, port: u16, database: &str, user: &str) -> Option<String> {
    let path = std::env::var_os("PGPASSFILE")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".pgpass")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::metadata(&path).ok()?.permissions().mode() & 0o077 != 0 {
            return None;
        }
    }
    let text = std::fs::read_to_string(path).ok()?;
    let port = port.to_string();
    let want = [host, port.as_str(), database, user];
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .find_map(|line| {
            // Each field's text, and whether it was a bare `*` (an escaped one is literal).
            let mut fields = vec![(String::new(), false)];
            let mut chars = line.chars();
            while let Some(c) = chars.next() {
                if c == ':' {
                    if fields.len() == 5 {
                        break;
                    }
                    fields.push((String::new(), false));
                    continue;
                }
                let f = fields.last_mut()?;
                match c {
                    '\\' => f.0.extend(chars.next()),
                    '*' if f.0.is_empty() => {
                        f.0.push('*');
                        f.1 = true;
                    }
                    c => {
                        f.0.push(c);
                        f.1 = false;
                    }
                }
            }
            let ok = fields.len() == 5
                && fields
                    .iter()
                    .zip(want)
                    .all(|((f, star), w)| (*star && f == "*") || f == w);
            ok.then(|| fields.pop().map(|f| f.0)).flatten()
        })
}

fn tls() -> Result<MakeRustlsConnect, VirtualError> {
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(src)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

/// A connection error as the client sees it: the server's message (never the password).
fn pg(e: postgres::Error) -> VirtualError {
    match e.as_db_error() {
        Some(db) if db.code().code().starts_with("28") => wh_err(format!(
            "redshift rejected the login ({}); check the mapping's user and PGPASSWORD or ~/.pgpass",
            db.message()
        )),
        Some(db) => src(format!("redshift: {} ({})", db.message(), db.code().code())),
        None => src(format!("redshift: {e}")),
    }
}

impl Redshift {
    pub(crate) fn new(
        spec: &SourceSpec,
        credentials: Option<&crate::credentials::Credentials>,
    ) -> Result<Self, VirtualError> {
        let SourceSpec::Redshift {
            host,
            port,
            database,
            user,
            ..
        } = spec
        else {
            unreachable!("a redshift spec")
        };
        let (user, password) = match credentials {
            Some(crate::credentials::Credentials::Redshift { user, password }) => {
                (user.clone(), Some(password.clone()))
            }
            Some(_) => return Err(wh_err("these credentials are not for a redshift source")),
            None => (user.clone(), None),
        };
        Ok(Self {
            host: host.clone(),
            port: *port,
            database: database.clone(),
            user,
            password,
        })
    }

    /// The `postgres` crate drives its own runtime, which panics inside another one (the
    /// server opens graphs and may run queries on runtime threads): every call goes through
    /// a plain thread.
    fn connect(&self) -> Result<Client, VirtualError> {
        // PGPASSWORD goes only to the host PGHOST names: a mapping cannot send it elsewhere.
        // A ~/.pgpass line is already bound to its host.
        // PGPASSWORD is used only for the host PGHOST names; otherwise ~/.pgpass decides.
        let for_host = std::env::var("PGHOST").is_ok_and(|h| h.eq_ignore_ascii_case(&self.host));
        let env = std::env::var("PGPASSWORD")
            .ok()
            .filter(|p| !p.is_empty() && for_host);
        let password = self
            .password
            .clone()
            .or(env)
            .or_else(|| pgpass(&self.host, self.port, &self.database, &self.user))
            .ok_or_else(|| {
                wh_err(format!(
                    "no password for redshift user \"{}\" on {h}: set PGHOST={h} and \
                     PGPASSWORD in the server's environment (PGPASSWORD goes only to the host \
                     PGHOST names), or add a ~/.pgpass line for it (mode 0600)",
                    self.user,
                    h = self.host
                ))
            })?;
        let mut c = postgres::Config::new();
        c.host(&self.host)
            .port(self.port)
            .dbname(&self.database)
            .user(&self.user)
            .password(password)
            .application_name("brainwire")
            // Linux: an unacknowledged write (a dead peer) fails in 30 s, and an idle dead peer is
            // found in about a minute. A peer that acknowledges but never answers is bounded by
            // `bounded` instead.
            .tcp_user_timeout(Duration::from_secs(30))
            .keepalives_idle(Duration::from_secs(30))
            .keepalives_interval(Duration::from_secs(10))
            .keepalives_retries(3)
            .connect_timeout(Duration::from_secs(15));
        if is_loopback(&self.host) {
            off_runtime(|| c.connect(NoTls)).map_err(pg)
        } else {
            c.ssl_mode(postgres::config::SslMode::Require);
            let tls = tls()?;
            off_runtime(|| c.connect(tls)).map_err(pg)
        }
    }

    /// Rows of one statement on a connection of its own (closed off any runtime, too).
    fn rows_of(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, VirtualError> {
        let client = self.connect()?;
        off_runtime(move || {
            let mut client = client;
            client
                .simple_query(&format!("{SESSION} {sql}"))
                .and_then(text_rows)
        })
        .map_err(pg)
    }

    /// Column name, DuckDB type and whether it is text, from `information_schema.columns`.
    pub(crate) fn describe(
        &self,
        remote: &str,
    ) -> Result<Vec<(String, String, bool, bool)>, VirtualError> {
        let parts: Vec<&str> = remote.split('.').collect();
        let (schema, table) = match parts.as_slice() {
            [t] => ("current_schema()".to_string(), *t),
            [s, t] | [_, s, t] => (
                literal(&brainwire_core::value::Value::Str((*s).into())).unwrap_or_default(),
                *t,
            ),
            _ => return Err(src(format!("bad table name {remote}"))),
        };
        let table = literal(&brainwire_core::value::Value::Str(table.into())).unwrap_or_default();
        let sql = format!(
            "SELECT column_name, data_type, numeric_precision, numeric_scale \
             FROM information_schema.columns WHERE table_schema = {schema} AND table_name = {table} \
             ORDER BY ordinal_position"
        );
        let rows = self.rows_of(&sql)?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
                let (name, ty) = (get(0), get(1).to_ascii_lowercase());
                let (p, s) = (get(2).parse::<u32>().ok(), get(3).parse::<u32>().ok());
                let (duck, text) = duck_type(&ty, p, s);
                // Character types compare like DuckDB or wider; SUPER, json and uuid do not.
                let pushable = !text
                    || matches!(
                        ty.as_str(),
                        "character varying" | "character" | "text" | "bpchar"
                    );
                (name, duck, text, pushable)
            })
            .collect())
    }

    pub(crate) fn count(&self, sql: &str) -> Result<u64, VirtualError> {
        let rows = self.rows_of(sql)?;
        rows.first()
            .and_then(|r| r.first().cloned().flatten())
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| src("redshift: count returned no row"))
    }

    fn key(&self) -> Key {
        use std::hash::{Hash, Hasher};
        let fingerprint = self.password.as_ref().map(|p| {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            p.hash(&mut h);
            h.finish()
        });
        (
            self.host.clone(),
            self.port,
            self.database.clone(),
            self.user.clone(),
            fingerprint,
        )
    }

    /// A session with its snapshot transaction open: an idle pooled connection, or a new one
    /// (whose credentials are read now). A pooled connection that fails or does not answer its
    /// `BEGIN` within `ROUND_TRIP_LIMIT` is closed and the next is tried; `stop` ends the wait.
    pub(crate) fn begin(&self, stop: &Stop) -> Result<Session, VirtualError> {
        let key = self.key();
        while let Some(idle) = take_idle(&key) {
            let (tls, opened) = (idle.tls.clone(), idle.opened);
            match bounded(idle.client, &tls, stop, ROUND_TRIP_LIMIT, |c| {
                c.batch_execute(BEGIN)
            }) {
                Ok((client, Ok(()))) => return Ok(Session::new(key, client, tls, opened)),
                Ok((client, Err(_))) => off_runtime(move || drop(client)),
                // The query's own stop wins; a slow connection only costs this one.
                Err(e) if stop.now().is_some() => return Err(e),
                Err(_) => {}
            }
        }
        let tls = if is_loopback(&self.host) {
            None
        } else {
            Some(tls()?)
        };
        let client = self.connect()?;
        // Two statements: whether the snapshot transaction exists must not depend on how a
        // server treats the implicit block around a multi-statement string.
        let (client, r) = bounded(client, &tls, stop, Duration::from_secs(15), |c| {
            c.batch_execute(SESSION)?;
            c.batch_execute(BEGIN)
        })?;
        match r {
            Ok(()) => Ok(Session::new(key, client, tls, Instant::now())),
            Err(e) => {
                off_runtime(move || drop(client));
                Err(pg(e))
            }
        }
    }
}

/// Runs `f` on `client` on a plain thread and waits for it. `stop` firing cancels the statement
/// on the server; `limit` elapsing does the same with a timeout error. A call still not back
/// `CANCEL_GRACE` after that is abandoned: its thread keeps the client and closes it when the
/// call ends, so the caller never waits on a stalled server. On any error the client is gone.
fn bounded<T: Send + 'static>(
    client: Client,
    tls: &Option<MakeRustlsConnect>,
    stop: &Stop,
    limit: Duration,
    f: impl FnOnce(&mut Client) -> T + Send + 'static,
) -> Result<(Client, T), VirtualError> {
    let token = client.cancel_token();
    let (tx, rx) = mpsc::channel();
    brainwire_core::threads::spawn("bw-redshift", move || {
        let mut client = client;
        let r = f(&mut client);
        // The caller gave up: close the client here, on a plain thread.
        let _ = tx.send((client, r));
    })
    .map_err(|refused| VirtualError::Procedure(refused.into()))?;
    let started = Instant::now();
    let mut fired: Option<(VirtualError, Instant)> = None;
    loop {
        match rx.recv_timeout(Duration::from_millis(10)) {
            Ok((client, r)) => {
                return match fired {
                    None => Ok((client, r)),
                    Some((e, _)) => {
                        off_runtime(move || drop(client));
                        Err(e)
                    }
                };
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(src("redshift: the connection thread ended unexpectedly"));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
        match fired {
            None => {
                let why = stop.now().or_else(|| {
                    (started.elapsed() >= limit).then(|| {
                        wh_err(format!(
                            "redshift did not answer within {} s",
                            limit.as_secs()
                        ))
                    })
                });
                if let Some(e) = why {
                    fired = Some((e, Instant::now()));
                    let tls = tls.clone();
                    let token = token.clone();
                    // A stalled server does not answer a cancel either: not on this thread.
                    let _ = brainwire_core::threads::spawn("bw-redshift", move || {
                        let _ = match tls {
                            Some(t) => token.cancel_query(t),
                            None => token.cancel_query(NoTls),
                        };
                    });
                }
            }
            Some((_, at)) if at.elapsed() >= CANCEL_GRACE => {
                return Err(fired.take().expect("matched").0);
            }
            Some(_) => {}
        }
    }
}

/// The DuckDB type of a PostgreSQL / Redshift `information_schema` type, and whether the remote
/// value is text.
fn duck_type(ty: &str, precision: Option<u32>, scale: Option<u32>) -> (String, bool) {
    let t = match ty {
        "smallint" | "integer" | "bigint" => "BIGINT",
        // REAL stays single precision, as a FLOAT column of a DuckDB file reads.
        "real" => "FLOAT",
        "double precision" => "DOUBLE",
        "boolean" => "BOOLEAN",
        "date" => "DATE",
        "timestamp without time zone" => "TIMESTAMP",
        "timestamp with time zone" => "TIMESTAMPTZ",
        "numeric" | "decimal" => {
            // An unconstrained numeric has no scale to read: refused, never rounded.
            let (Some(p), Some(s)) = (precision, scale) else {
                return (
                    "VARCHAR /* numeric without a declared scale */".into(),
                    false,
                );
            };
            let p = p.clamp(1, 38);
            return (format!("DECIMAL({p},{})", s.min(p)), false);
        }
        "character varying" | "character" | "text" | "\"char\"" | "name" | "super" | "json"
        | "jsonb" | "uuid" | "bpchar" => return ("VARCHAR".into(), true),
        other => return (super::unmapped_type(other), false),
    };
    (t.into(), false)
}

fn qualified(remote: &str) -> String {
    remote
        .split('.')
        .map(quote_ident)
        .collect::<Vec<_>>()
        .join(".")
}

// A quoted token is an entire array element only in this restricted JSON
// grammar. No escapes, nested values, or quoted delimiters can occur.
pub(super) const CANONICAL_LIST: &str =
    r#"^ *[[] *("[A-Za-z0-9_:@.-]+" *(, *"[A-Za-z0-9_:@.-]+" *)*)?[]] *$"#;

pub(super) fn check_list(table: &str, column: &str) -> String {
    let c = quote_ident(column);
    format!(
        "SELECT 1 FROM {} WHERE {c} IS NOT NULL AND {c} !~ '{CANONICAL_LIST}' LIMIT 1",
        qualified(table)
    )
}

pub(super) fn simple_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_:@.-".contains(&b))
}

/// The scan's statement; `explain` writes `$n` placeholders for values. The second value counts
/// the predicates dropped (values that cannot be written safely).
pub(crate) fn select(
    remote: &str,
    scan: &Scan,
    preds: &[Pred],
    limit: u64,
    explain: bool,
    widen: &[String],
) -> (String, usize) {
    let mut n = 0;
    let mut lit = |v: &brainwire_core::value::Value| {
        if explain {
            n += 1;
            Some(format!("${n}"))
        } else {
            literal(v)
        }
    };
    let qc = |c: &str| super::column_ref(c, &quote_ident);
    let (from, mut conds) =
        super::from_clause(scan, qualified(remote), &|r, _| qualified(r), &quote_ident);
    let mut dropped = 0;
    for p in preds {
        let c = match p {
            Pred::Cmp(c, op, v) => lit(v).map(|l| format!("{} {} {l}", qc(c), op.sql())),
            Pred::In(c, vs) => vs
                .iter()
                .map(&mut lit)
                .collect::<Option<Vec<_>>>()
                .map(|l| format!("{} IN ({})", qc(c), l.join(", "))),
            Pred::InNorm(c, f, vs) => vs
                .iter()
                .map(&mut lit)
                .collect::<Option<Vec<_>>>()
                .map(|l| format!("{} IN ({})", wrapped(f, &qc(c)), l.join(", "))),
            Pred::Null(c, not) => Some(format!(
                "{} IS {}NULL",
                qc(c),
                if *not { "NOT " } else { "" }
            )),
            // PostgreSQL's NaN equals itself (and only itself).
            Pred::NotNan(c) => Some(format!("{} <> 'NaN'::float8", qc(c))),
            // The session has checked the grammar at this same snapshot.
            // POSIX ~ is case sensitive. A literal dot is the only permitted
            // regex metacharacter outside a character class.
            Pred::AclExact {
                column,
                principals,
                grants: None,
            } if !principals.is_empty() && principals.iter().all(|p| simple_token(p)) => principals
                .iter()
                .map(|p| {
                    let token = super::json_needle(&p.replace('.', "[.]"));
                    lit(&brainwire_core::value::Value::Str(token))
                        .map(|l| format!("{} ~ {l}", qc(column)))
                })
                .collect::<Option<Vec<_>>>()
                .map(|terms| format!("({})", terms.join(" OR "))),
            Pred::AclExact { .. } => None,
            // JSON text only (Redshift has no string array a scan reads).
            Pred::AclAny(terms) => terms
                .iter()
                .flat_map(|t| t.needles.iter().map(move |n| (t, n)))
                .map(|(t, n)| {
                    let n = brainwire_core::value::Value::Str(super::json_needle(n));
                    (!t.array)
                        .then(|| lit(&n))
                        .flatten()
                        .map(|l| format!("POSITION({l} IN {}) > 0", quote_ident(&t.column)))
                })
                .collect::<Option<Vec<_>>>()
                .map(|l| format!("({})", l.join(" OR "))),
        };
        match c {
            Some(c) => conds.push(c),
            None => dropped += 1,
        }
    }
    // A REAL is read as FLOAT8: a float4 needs 9 digits to round-trip, and Redshift prints 8
    // whatever `extra_float_digits` says; the widening is exact.
    let col = |c: &str| match widen.iter().any(|w| w == c) {
        true => format!("CAST({} AS FLOAT8)", qc(c)),
        false => qc(c),
    };
    let (cols, group) = super::items(scan, &col, &quote_ident);
    let mut sql = format!("SELECT {} FROM {from}", cols.join(", "));
    if !conds.is_empty() {
        sql += &format!(" WHERE {}", conds.join(" AND "));
    }
    sql += &format!("{group} LIMIT {limit}");
    (sql, dropped)
}

pub(crate) type TextRows = Vec<Vec<Option<String>>>;

fn text_rows(messages: Vec<SimpleQueryMessage>) -> Result<TextRows, postgres::Error> {
    messages
        .into_iter()
        .filter_map(|m| match m {
            // `try_get`: a value that is not UTF-8 is an error, not a panic.
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.try_get(i).map(|v| v.map(str::to_string)))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// Runs `f` on a plain thread: a runtime the `postgres` crate starts (or drops) inside another
/// runtime's thread panics.
/// If the system gives none, `f` runs here: queries come on plain threads too.
fn off_runtime<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    let once = std::sync::Mutex::new(Some(f));
    let run = || {
        let f = once.lock().ok().and_then(|mut f| f.take());
        f.expect("runs once")()
    };
    std::thread::scope(|s| match brainwire_core::threads::spawn_scoped(s, &run) {
        Ok(thread) => thread
            .join()
            .unwrap_or_else(|p| std::panic::resume_unwind(p)),
        Err(_) => run(),
    })
}

/// Rows per `FETCH`: the most a single-node cluster takes (a larger count is an error there, and
/// an error ends the transaction and its snapshot). A page is therefore several `FETCH`es sent
/// as one message, not one larger `FETCH`.
const FETCH_ROWS: usize = 1000;
/// The most `FETCH`es in one page (64,000 rows).
const MAX_FETCHES: usize = 64;

/// The `FETCH`es of the next page, after a page of `fetches` that held `bytes`: as many as fit in
/// `target` bytes at that page's row width, at most four times as many (a few narrow rows do not
/// predict the next ones), and always one.
fn next_fetches(fetches: usize, bytes: u64, target: u64) -> usize {
    let fit = target.saturating_mul(fetches as u64) / bytes.max(1);
    (fit.min(MAX_FETCHES as u64) as usize).clamp(1, fetches * 4)
}

pub(crate) struct Session {
    /// `None` only while dropping.
    client: Option<Client>,
    tls: Option<MakeRustlsConnect>,
    key: Key,
    opened: Instant,
    /// A statement failed or was cancelled: the connection's state is unknown, so it is closed
    /// at the end of the transaction, never pooled.
    dirty: bool,
}

impl Drop for Session {
    /// The end of the Bolt transaction: a clean connection rolls back its read-only transaction
    /// (nothing to commit, and the snapshot must not outlive it) and goes back to the pool;
    /// anything else is closed. Off any runtime thread, as closing drops the client's runtime.
    fn drop(&mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        let (tls, key, opened) = (self.tls.take(), self.key.clone(), self.opened);
        let reuse = !self.dirty
            && POOL_SIZE.load(Ordering::Relaxed) > 0
            && opened.elapsed() < MAX_LIFETIME
            && !client.is_closed();
        if !reuse {
            return off_runtime(move || drop(client));
        }
        // Bounded: a server that stalls costs `ROUND_TRIP_LIMIT` and the connection.
        let stop = Stop {
            deadline: None,
            cancel: None,
        };
        let rolled = bounded(client, &tls, &stop, ROUND_TRIP_LIMIT, |c| {
            c.batch_execute("ROLLBACK")
        });
        match rolled {
            Ok((client, Ok(()))) => put_idle(
                key,
                Idle {
                    client,
                    tls,
                    since: Instant::now(),
                    opened,
                },
            ),
            Ok((client, Err(_))) => off_runtime(move || drop(client)),
            Err(_) => {}
        }
    }
}

impl Session {
    fn new(key: Key, client: Client, tls: Option<MakeRustlsConnect>, opened: Instant) -> Self {
        Self {
            client: Some(client),
            tls,
            key,
            opened,
            dirty: false,
        }
    }

    /// Streams `sql` through a cursor of the transaction (its snapshot), handing each page to
    /// `each`: the client holds one page, the leader node the result. A page is one round trip of
    /// several `FETCH`es of [`FETCH_ROWS`] each, as many as [`next_fetches`] expects to fit in
    /// `target` bytes. Returns the rows read.
    pub(crate) fn pages(
        &mut self,
        sql: &str,
        target: u64,
        stop: &Stop,
        each: &mut dyn FnMut(TextRows) -> Result<(), VirtualError>,
    ) -> Result<u64, VirtualError> {
        self.query(&format!("DECLARE bw_copy CURSOR FOR {sql}"), stop)?;
        let mut n = 0;
        let mut fetches = 1;
        loop {
            let fetch = format!("FETCH FORWARD {FETCH_ROWS} FROM bw_copy;").repeat(fetches);
            let Rows::Text(rows) = self.query(&fetch, stop)? else {
                unreachable!("a Redshift query returns text rows")
            };
            let len = rows.len();
            let page = fetches * FETCH_ROWS;
            fetches = next_fetches(fetches, super::text_bytes(&rows), target);
            n += len as u64;
            if len > 0 {
                if let Err(e) = each(rows) {
                    self.query("CLOSE bw_copy", stop)?;
                    return Err(e);
                }
            }
            if len < page {
                break;
            }
        }
        self.query("CLOSE bw_copy", stop)?;
        Ok(n)
    }

    /// Runs `sql` in the transaction; a deadline or cancellation cancels it on the server, and a
    /// server that does not answer the cancel is abandoned (its connection with it).
    pub(crate) fn query(&mut self, sql: &str, stop: &Stop) -> Result<Rows, VirtualError> {
        // Dirty until it returns normally: a panic or an abandoned call must not leave a pooled
        // connection with a cancel in flight.
        let was = std::mem::replace(&mut self.dirty, true);
        let client = self.client.take().expect("open until dropped");
        let sql = sql.to_string();
        let (client, result) = bounded(client, &self.tls, stop, Duration::MAX, move |c| {
            c.simple_query(&sql)
        })?;
        self.client = Some(client);
        let rows = result.map_err(pg).and_then(|r| text_rows(r).map_err(pg))?;
        self.dirty = was;
        Ok(Rows::Text(rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::Op;
    use brainwire_core::value::Value;

    #[test]
    fn fetch_pages_grow_to_the_byte_target_and_shrink_for_wide_rows() {
        const TARGET: u64 = 4 << 20;
        // 100-byte rows: 190,000 of them take 8 round trips, not 190.
        let (mut fetches, mut rows, mut trips) = (1, 0, 0);
        while rows < 190_000 {
            rows += fetches * FETCH_ROWS;
            trips += 1;
            fetches = next_fetches(fetches, (fetches * FETCH_ROWS * 100) as u64, TARGET);
        }
        assert_eq!((trips, fetches), (8, 41));
        assert_eq!(next_fetches(40, 40_000, TARGET), MAX_FETCHES);
        // 10 KB rows: one FETCH is over the target already; a wide page shrinks the next.
        assert_eq!(next_fetches(1, 10_000_000, TARGET), 1);
        assert_eq!(next_fetches(64, 64_000_000, TARGET), 4);
        // An empty page and a zero target stay in range.
        assert_eq!(next_fetches(1, 0, TARGET), 4);
        assert_eq!(next_fetches(4, 10, 0), 1);
    }

    #[test]
    fn exact_json_acl_matches_only_whole_unescaped_strings() {
        let c = duckdb::Connection::open_in_memory().unwrap();
        let scan = Scan {
            table: "t".into(),
            temp: "bw_scan_0".into(),
            columns: vec!["id".into()],
            preds: vec![],
            limit: None,
            joins: vec![],
            aggregate: None,
            join: None,
            probe: None,
            visible: None,
        };
        let pred = Pred::AclExact {
            column: "acl".into(),
            principals: vec!["user:a".into(), "user:a.b".into()],
            grants: None,
        };
        let (sql, dropped) = select("t", &scan, &[pred], 5, false, &[]);
        assert_eq!(dropped, 0);
        let patterns: Vec<_> = sql
            .split(" ~ '")
            .skip(1)
            .map(|s| s.split_once('\'').unwrap().0)
            .collect();
        assert_eq!(patterns, [r#""user:a""#, r#""user:a[.]b""#]);
        for (raw, canonical, visible) in [
            (r#"["user:a.b"]"#, true, true),
            (r#"["user:axb"]"#, true, false),
            (r#"["user:a","team:ops"]"#, true, true),
            (r#" [ "user:ab", "user:A" ] "#, true, false),
            ("[]", true, false),
            (r#"["user:":"a"]"#, false, false),
            (r#"["user:\u0061"]"#, false, false),
            (r#"["x\"user:a\""]"#, false, false),
            (r#"[["user:a"]]"#, false, false),
            (r#"[null,"user:a"]"#, false, false),
        ] {
            let ok: bool = c
                .query_row("SELECT regexp_matches(?, ?)", [raw, CANONICAL_LIST], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(ok, canonical, "{raw}");
            if ok {
                let found: bool = c
                    .query_row(
                        "SELECT regexp_matches(?, ?) OR regexp_matches(?, ?)",
                        [raw, patterns[0], raw, patterns[1]],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(found, visible, "{raw}");
                let list: Vec<String> = serde_json::from_str(raw).unwrap();
                assert_eq!(found, list.iter().any(|x| x == "user:a" || x == "user:a.b"));
            }
        }
    }

    #[test]
    fn an_acl_prefilter_searches_the_json_text_for_each_needle() {
        let scan = Scan {
            table: "t".into(),
            temp: "bw_scan_0".into(),
            columns: vec!["id".into()],
            preds: vec![],
            limit: None,
            joins: vec![],
            aggregate: None,
            join: None,
            probe: None,
            visible: None,
        };
        let term = |c: &str, n: &[&str], array| crate::pushdown::AclTerm {
            column: c.into(),
            needles: n.iter().map(|s| s.to_string()).collect(),
            array,
        };
        let p = Pred::AclAny(vec![
            term("allow", &["user:i:a", "group:i:g"], false),
            term("cids", &["c1"], false),
        ]);
        let (sql, dropped) = select("t", &scan, std::slice::from_ref(&p), 5, false, &[]);
        assert_eq!(dropped, 0);
        assert!(
            sql.contains(r#"(POSITION('"user:i:a"' IN "allow") > 0 OR POSITION('"group:i:g"' IN "allow") > 0 OR POSITION('"c1"' IN "cids") > 0)"#),
            "{sql}"
        );
        // EXPLAIN shows placeholders, never the reader's principals.
        let (sql, _) = select("t", &scan, std::slice::from_ref(&p), 5, true, &[]);
        assert!(!sql.contains("user:i:a"), "{sql}");
        // An array column is never sent to Redshift.
        let a = Pred::AclAny(vec![term("allow", &["user:i:a"], true)]);
        assert_eq!(select("t", &scan, &[a], 5, false, &[]).1, 1);
    }

    #[test]
    fn a_scan_is_plain_sql_with_inlined_literals_and_a_limit() {
        let scan = Scan {
            table: "t".into(),
            temp: "bw_scan_0".into(),
            columns: vec!["id".into(), "name".into()],
            preds: vec![],
            limit: None,
            joins: vec![],
            aggregate: None,
            join: None,
            probe: None,
            visible: None,
        };
        let preds = vec![
            Pred::Cmp("name".into(), Op::Eq, Value::Str("o'k".into())),
            Pred::In("id".into(), vec![Value::Int(1), Value::Int(2)]),
            Pred::Cmp("name".into(), Op::Eq, Value::Str("a\\b".into())),
            Pred::Null("id".into(), true),
        ];
        let (sql, dropped) = select("sales.t", &scan, &preds, 11, false, &[]);
        assert_eq!(
            sql,
            "SELECT \"id\", \"name\" FROM \"sales\".\"t\" WHERE \"name\" = 'o''k' AND \
             \"id\" IN (1, 2) AND \"id\" IS NOT NULL LIMIT 11"
        );
        assert_eq!(dropped, 1);
        let (widened, _) = select("t", &scan, &[], 5, false, &["name".to_string()]);
        // A REAL is read as FLOAT8: a float4 needs 9 digits, Redshift prints 8 (I2-R).
        assert_eq!(
            widened,
            "SELECT \"id\", CAST(\"name\" AS FLOAT8) AS \"name\" FROM \"t\" LIMIT 5"
        );
        let (explain, _) = select("t", &scan, &preds[..1], 5, true, &[]);
        assert!(explain.contains("\"name\" = $1"), "{explain}");
    }

    #[test]
    fn types_follow_the_existing_rules() {
        assert_eq!(duck_type("integer", None, None), ("BIGINT".into(), false));
        assert_eq!(
            duck_type("numeric", Some(12), Some(2)),
            ("DECIMAL(12,2)".into(), false)
        );
        assert_eq!(duck_type("super", None, None), ("VARCHAR".into(), true));
        assert!(duck_type("time without time zone", None, None)
            .0
            .starts_with("VARCHAR /*"));
        // A type name cannot close the comment that carries it.
        let t = duck_type("a**//b", None, None).0;
        assert_eq!(t, "VARCHAR /* ab */");
        // An unknown scale is refused, not rounded to an integer (review M2).
        assert!(duck_type("numeric", None, None).0.starts_with("VARCHAR /*"));
        // REAL keeps its single precision, as the DuckDB-file path reads FLOAT (review I2).
        assert_eq!(duck_type("real", None, None), ("FLOAT".into(), false));
    }

    #[test]
    fn pgpass_lines_match_with_wildcards_and_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("pgpass");
        std::fs::write(
            &file,
            "# c\nother:5439:*:u:no\n\\*:*:db:u:star\nh:*:db:u:p\\:w\nh2:*:db:u:pa:ss\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        // This test is the only one reading PGPASSFILE.
        std::env::set_var("PGPASSFILE", &file);
        assert_eq!(pgpass("h", 5439, "db", "u").as_deref(), Some("p:w"));
        assert_eq!(pgpass("h", 5439, "other", "u"), None);
        // As libpq: an escaped `*` is a literal, and the password ends at an unescaped `:`.
        assert_eq!(pgpass("*", 5439, "db", "u").as_deref(), Some("star"));
        assert_eq!(pgpass("h2", 5439, "db", "u").as_deref(), Some("pa"));
        std::env::remove_var("PGPASSFILE");
    }
}
