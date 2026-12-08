//! Redshift over the PostgreSQL protocol: simple query only (text results, no extended protocol,
//! no `COPY`, no binary format), TLS unless the host is loopback, one session per Brainwire
//! transaction holding its snapshot. Connections are pooled per (host, port, database, user): a
//! transaction takes an idle one, and returns it after its `ROLLBACK` unless it errored.
use super::{literal, src, wh_err, Rows, Stop};
use crate::error::VirtualError;
use crate::mapping::{is_loopback, SourceSpec};
use crate::pushdown::{Pred, Scan};
use crate::sql::quote_ident;
use postgres::{Client, NoTls, SimpleQueryMessage};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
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

type Key = (String, u16, String, String);

/// A connection between transactions: no transaction open, session settings applied.
struct Idle {
    client: Client,
    tls: Option<MakeRustlsConnect>,
    since: Instant,
}

static POOL: LazyLock<Mutex<HashMap<Key, Vec<Idle>>>> = LazyLock::new(Default::default);
static REAPER: std::sync::Once = std::sync::Once::new();

fn idle_for() -> Duration {
    Duration::from_secs(POOL_IDLE_SECS.load(Ordering::Relaxed))
}

/// Closes the idle connections past the idle time (all of them when `force`), off any runtime.
fn sweep(force: bool) {
    let limit = idle_for();
    let dead: Vec<Idle> = {
        let mut pool = POOL.lock().unwrap_or_else(|p| p.into_inner());
        let mut dead = vec![];
        for list in pool.values_mut() {
            let (old, keep) = std::mem::take(list)
                .into_iter()
                .partition(|i| force || i.since.elapsed() >= limit);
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

/// Closes every idle connection (tests, shutdown).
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
    pub(crate) fn new(spec: &SourceSpec) -> Result<Self, VirtualError> {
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
        Ok(Self {
            host: host.clone(),
            port: *port,
            database: database.clone(),
            user: user.clone(),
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
        let password = env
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
            .keepalives_idle(Duration::from_secs(30))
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
        (
            self.host.clone(),
            self.port,
            self.database.clone(),
            self.user.clone(),
        )
    }

    /// A session with its snapshot transaction open: an idle pooled connection, or a new one
    /// (whose credentials are read now). A pooled connection the server closed fails its `BEGIN`
    /// and is dropped for the next.
    pub(crate) fn begin(&self) -> Result<Session, VirtualError> {
        let key = self.key();
        while let Some(mut idle) = take_idle(&key) {
            if off_runtime(|| idle.client.batch_execute(BEGIN)).is_ok() {
                return Ok(Session::new(key, idle.client, idle.tls));
            }
            off_runtime(move || drop(idle));
        }
        let tls = if is_loopback(&self.host) {
            None
        } else {
            Some(tls()?)
        };
        let mut client = self.connect()?;
        // Two statements: whether the snapshot transaction exists must not depend on how a
        // server treats the implicit block around a multi-statement string.
        off_runtime(|| {
            client.batch_execute(SESSION)?;
            client.batch_execute(BEGIN)
        })
        .map_err(pg)?;
        Ok(Session::new(key, client, tls))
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
        other => return (format!("VARCHAR /* {} */", other.replace("*/", "")), false),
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
    let mut conds = vec![];
    let mut dropped = 0;
    for p in preds {
        let c = match p {
            Pred::Cmp(c, op, v) => lit(v).map(|l| format!("{} {} {l}", quote_ident(c), op.sql())),
            Pred::In(c, vs) => vs
                .iter()
                .map(&mut lit)
                .collect::<Option<Vec<_>>>()
                .map(|l| format!("{} IN ({})", quote_ident(c), l.join(", "))),
            Pred::Null(c, not) => Some(format!(
                "{} IS {}NULL",
                quote_ident(c),
                if *not { "NOT " } else { "" }
            )),
        };
        match c {
            Some(c) => conds.push(c),
            None => dropped += 1,
        }
    }
    // A REAL is read as FLOAT8: a float4 needs 9 digits to round-trip, and Redshift prints 8
    // whatever `extra_float_digits` says; the widening is exact.
    let cols: Vec<String> = scan
        .columns
        .iter()
        .map(|c| match widen.contains(c) {
            true => format!("CAST({q} AS FLOAT8) AS {q}", q = quote_ident(c)),
            false => quote_ident(c),
        })
        .collect();
    let mut sql = format!("SELECT {} FROM {}", cols.join(", "), qualified(remote));
    if !conds.is_empty() {
        sql += &format!(" WHERE {}", conds.join(" AND "));
    }
    sql += &format!(" LIMIT {limit}");
    (sql, dropped)
}

type TextRows = Vec<Vec<Option<String>>>;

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
fn off_runtime<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|s| {
        s.spawn(f)
            .join()
            .unwrap_or_else(|p| std::panic::resume_unwind(p))
    })
}

pub(crate) struct Session {
    /// `None` only while dropping.
    client: Option<Client>,
    tls: Option<MakeRustlsConnect>,
    key: Key,
    /// A statement failed or was cancelled: the connection's state is unknown, so it is closed
    /// at the end of the transaction, never pooled.
    dirty: bool,
}

impl Drop for Session {
    /// The end of the Bolt transaction: a clean connection rolls back its read-only transaction
    /// (nothing to commit, and the snapshot must not outlive it) and goes back to the pool;
    /// anything else is closed. Off any runtime thread, as closing drops the client's runtime.
    fn drop(&mut self) {
        let Some(mut client) = self.client.take() else {
            return;
        };
        let (tls, key, clean) = (self.tls.take(), self.key.clone(), !self.dirty);
        off_runtime(move || {
            let reuse = clean
                && POOL_SIZE.load(Ordering::Relaxed) > 0
                && !client.is_closed()
                && client.batch_execute("ROLLBACK").is_ok();
            if reuse {
                put_idle(
                    key,
                    Idle {
                        client,
                        tls,
                        since: Instant::now(),
                    },
                );
            }
        });
    }
}

impl Session {
    fn new(key: Key, client: Client, tls: Option<MakeRustlsConnect>) -> Self {
        Self {
            client: Some(client),
            tls,
            key,
            dirty: false,
        }
    }

    /// Runs `sql` in the transaction; a deadline or cancellation cancels it on the server.
    pub(crate) fn query(&mut self, sql: &str, stop: &Stop) -> Result<Rows, VirtualError> {
        let r = self.run(sql, stop);
        self.dirty |= r.is_err();
        r
    }

    fn run(&mut self, sql: &str, stop: &Stop) -> Result<Rows, VirtualError> {
        let client = self.client.as_mut().expect("open until dropped");
        let token = client.cancel_token();
        let tls = self.tls.clone();
        let done = std::sync::atomic::AtomicBool::new(false);
        let (result, fired) = std::thread::scope(|scope| {
            let watcher = scope.spawn(|| loop {
                if done.load(std::sync::atomic::Ordering::Acquire) {
                    return None;
                }
                if let Some(e) = stop.now() {
                    let _ = match &tls {
                        Some(t) => token.cancel_query(t.clone()),
                        None => token.cancel_query(NoTls),
                    };
                    return Some(e);
                }
                std::thread::sleep(Duration::from_millis(10));
            });
            let r = scope.spawn(|| client.simple_query(sql)).join();
            done.store(true, std::sync::atomic::Ordering::Release);
            (r, watcher.join().ok().flatten())
        });
        let result = result.unwrap_or_else(|p| std::panic::resume_unwind(p));
        if let Some(e) = fired {
            return Err(e);
        }
        Ok(Rows::Text(text_rows(result.map_err(pg)?).map_err(pg)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::Op;
    use brainwire_core::value::Value;

    #[test]
    fn a_scan_is_plain_sql_with_inlined_literals_and_a_limit() {
        let scan = Scan {
            table: "t".into(),
            temp: "bw_scan_0".into(),
            columns: vec!["id".into(), "name".into()],
            preds: vec![],
            limit: None,
            joins: vec![],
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
