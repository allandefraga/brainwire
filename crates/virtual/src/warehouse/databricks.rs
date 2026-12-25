//! Databricks over the SQL Statement Execution API: `ARROW_STREAM` + `EXTERNAL_LINKS`, polling,
//! cancel on deadline or reset, every value a named parameter, each table pinned to its Delta
//! version on first use in a transaction.
use super::{src, wh_err, Rows, Stop};
use crate::credentials::Credentials;
use crate::error::VirtualError;
use crate::mapping::{is_loopback, SourceSpec};
use crate::pushdown::{Pred, Scan};
use brainwire_core::value::Value;
use duckdb::arrow::record_batch::RecordBatch;
use serde_json::{json, Value as J};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// A reader that counts the bytes read through it.
struct Counted<R> {
    inner: R,
    n: Arc<AtomicU64>,
}

impl<R: std::io::Read> std::io::Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let k = self.inner.read(buf)?;
        self.n.fetch_add(k as u64, Ordering::Relaxed);
        Ok(k)
    }
}

/// `send`, and once more if it failed in transport (no HTTP response arrived).
fn once_more<T>(send: impl Fn() -> Result<T, ureq::Error>) -> Result<T, ureq::Error> {
    match send() {
        Err(ureq::Error::Io(_)) => send(),
        r => r,
    }
}

/// Values per statement. A list of at most [`PARAMS_IN`] values is `IN (:p0, ...)`, one named
/// parameter each (data skipping applies); a longer one is one JSON array parameter,
/// `array_contains(from_json(:p0, 'array<..>'), col)`, so a bind-join batch of 65,536 keys is
/// 7 statements, not 256.
pub(crate) const IN_CHUNK: usize = 10_000;
const PARAMS_IN: usize = 256;

pub(crate) fn quote(ident: &str) -> String {
    format!("`{}`", ident.replace('`', "``"))
}

pub(crate) fn qualified(remote: &str) -> String {
    remote.split('.').map(quote).collect::<Vec<_>>().join(".")
}

enum Auth {
    Token(String),
    /// OAuth M2M: client id and secret, and the last access token with its expiry.
    Client {
        id: String,
        secret: String,
        /// Until when, in wall-clock time: a monotonic clock stops while the host sleeps.
        token: Mutex<Option<(String, SystemTime)>>,
    },
}

pub(crate) struct Databricks {
    base: String,
    warehouse_id: String,
    catalog: Option<String>,
    schema: Option<String>,
    agent: ureq::Agent,
    auth: Auth,
}

/// A statement's state as the API reports it.
struct Statement {
    id: String,
    body: J,
}

fn state(body: &J) -> &str {
    body["status"]["state"].as_str().unwrap_or("")
}

/// A short, quoted piece of a response body: enough to diagnose, never a credential (the token
/// is only ever in our request headers).
fn excerpt(body: &str) -> String {
    let message = serde_json::from_str::<J>(body)
        .ok()
        .and_then(|j| {
            j["message"]
                .as_str()
                .or(j["status"]["error"]["message"].as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| body.to_string());
    message.chars().take(300).collect()
}

/// A value as a named parameter's type and text.
fn typed(v: &Value) -> (&'static str, String) {
    match v {
        Value::Int(i) => ("BIGINT", i.to_string()),
        Value::Float(f) => ("DOUBLE", format!("{f:?}")),
        Value::Bool(b) => ("BOOLEAN", b.to_string()),
        Value::Str(s) => ("STRING", s.clone()),
        _ => ("STRING", String::new()),
    }
}

/// A long IN list as one parameter: a JSON array, its element type for `from_json`.
fn json_list(vs: &[Value]) -> (&'static str, String) {
    let ty = if vs.iter().all(|v| matches!(v, Value::Int(_))) {
        "bigint"
    } else if vs
        .iter()
        .all(|v| matches!(v, Value::Int(_) | Value::Float(_)))
    {
        "double"
    } else if vs.iter().all(|v| matches!(v, Value::Bool(_))) {
        "boolean"
    } else {
        "string"
    };
    let list: Vec<J> = vs
        .iter()
        .map(|v| match v {
            Value::Int(i) => json!(i),
            Value::Float(f) => json!(f),
            Value::Bool(b) => json!(b),
            Value::Str(s) => json!(s),
            _ => J::Null,
        })
        .collect();
    (ty, J::Array(list).to_string())
}

/// The scan's statement and its parameters; `explain` leaves the parameters out.
pub(crate) fn select(
    remote: &str,
    version: Option<u64>,
    scan: &Scan,
    preds: &[Pred],
    limit: u64,
    _explain: bool,
) -> (String, Vec<J>) {
    let mut params: Vec<J> = vec![];
    let mut add = |(ty, text): (&str, String)| {
        let name = format!("p{}", params.len());
        params.push(json!({"name": name, "value": text, "type": ty}));
        format!(":{name}")
    };
    let qc = |c: &str| super::column_ref(c, &quote);
    let at = |r: &str, v: Option<u64>| match v {
        Some(v) => format!("{} VERSION AS OF {v}", qualified(r)),
        None => qualified(r),
    };
    let (from, mut conds) = super::from_clause(scan, at(remote, version), &at, &quote);
    // The compared column: through a link's normalizer (`lower(trim(c))`) for a normalized IN.
    let key = |p: &Pred, c: &str| match p {
        Pred::InNorm(_, f, _) => super::wrapped(f, &qc(c)),
        _ => qc(c),
    };
    for x in preds {
        conds.push(match x {
            // Only scalar values; the pushdown pass never produces others.
            Pred::Cmp(_, _, Value::List(_) | Value::Map(_) | Value::Null) => continue,
            Pred::Cmp(c, op, v) => format!("{} {} {}", qc(c), op.sql(), add(typed(v))),
            Pred::In(c, vs) | Pred::InNorm(c, _, vs) if vs.len() > PARAMS_IN => {
                let (ty, list) = json_list(vs);
                let p = add(("STRING", list));
                format!(
                    "array_contains(from_json({p}, 'array<{ty}>'), {})",
                    key(x, c)
                )
            }
            Pred::In(c, vs) | Pred::InNorm(c, _, vs) => {
                let items: Vec<String> = vs.iter().map(|v| add(typed(v))).collect();
                format!("{} IN ({})", key(x, c), items.join(", "))
            }
            Pred::Null(c, not) => {
                format!("{} IS {}NULL", qc(c), if *not { "NOT " } else { "" })
            }
            Pred::NotNan(c) => format!("NOT isnan({})", qc(c)),
            Pred::AclAny(terms) => {
                let mut any = vec![];
                for t in terms {
                    for n in &t.needles {
                        any.push(if t.array {
                            let p = add(("STRING", n.clone()));
                            format!("array_contains({}, {p})", quote(&t.column))
                        } else {
                            let p = add(("STRING", super::json_needle(n)));
                            format!("instr({}, {p}) > 0", quote(&t.column))
                        });
                    }
                }
                format!("({})", any.join(" OR "))
            }
            Pred::AclExact {
                column,
                principals,
                grants,
            } => {
                let c = qc(column);
                let mut holds = |needles: &[String]| {
                    let any: Vec<String> = needles
                        .iter()
                        .map(|n| format!("array_contains({c}, {})", add(("STRING", n.clone()))))
                        .collect();
                    if any.is_empty() {
                        "FALSE".to_string()
                    } else {
                        format!("({})", any.join(" OR "))
                    }
                };
                let row = holds(principals);
                match grants {
                    None => row,
                    // A document row (a `knowledge-doc:` token in `allow`) is the grants'.
                    Some(g) => {
                        let docs = holds(g);
                        let prefix = add(("STRING", "knowledge-doc:".into()));
                        format!(
                            "(CASE WHEN exists({c}, bw_e -> startswith(bw_e, {prefix})) \
                             THEN {docs} ELSE {row} END)"
                        )
                    }
                }
            }
        });
    }
    let (cols, group) = super::items(scan, &qc, &quote);
    let mut sql = format!("SELECT {} FROM {from}", cols.join(", "));
    if !conds.is_empty() {
        sql += &format!(" WHERE {}", conds.join(" AND "));
    }
    sql += &format!("{group} LIMIT {limit}");
    (sql, params)
}

/// The DuckDB type of a column the API describes, and whether its value is text.
fn duck_type(c: &J) -> (String, bool) {
    let name = c["type_name"].as_str().unwrap_or("").to_ascii_uppercase();
    let text = c["type_text"].as_str().unwrap_or("").to_ascii_uppercase();
    let t = match name.as_str() {
        "BYTE" | "SHORT" | "INT" | "LONG" => "BIGINT",
        // FLOAT stays single precision, as a FLOAT column of a DuckDB file reads.
        "FLOAT" => "FLOAT",
        "DOUBLE" => "DOUBLE",
        "BOOLEAN" => "BOOLEAN",
        "DATE" => "DATE",
        "TIMESTAMP" => "TIMESTAMPTZ",
        "TIMESTAMP_NTZ" => "TIMESTAMP",
        "DECIMAL" => {
            let n = |k: &str| c[k].as_u64().or_else(|| c[k].as_str()?.parse().ok());
            // No scale in the manifest: refused, never rounded to an integer.
            let (Some(p), Some(s)) = (n("type_precision"), n("type_scale")) else {
                return ("VARCHAR /* DECIMAL without a scale */".into(), false);
            };
            let p = p.clamp(1, 38);
            return (format!("DECIMAL({p},{})", s.min(p)), false);
        }
        "STRING" | "CHAR" | "VARCHAR" => return ("VARCHAR".into(), true),
        "ARRAY" if text == "ARRAY<STRING>" => "VARCHAR[]",
        _ => return (super::unmapped_type(&text), false),
    };
    (t.into(), false)
}

/// Error classes of `DESCRIBE HISTORY` on something without Delta history. From the Databricks
/// error class reference; not verified against a workspace.
const NO_HISTORY: [&str; 4] = [
    "EXPECT_TABLE_NOT_VIEW",
    "DELTA_ONLY_OPERATION",
    "DELTA_TABLE_ONLY_OPERATION",
    "is not a Delta table",
];

impl Databricks {
    pub(crate) fn new(
        spec: &SourceSpec,
        credentials: Option<&Credentials>,
    ) -> Result<Self, VirtualError> {
        let SourceSpec::Databricks {
            host,
            warehouse_id,
            catalog,
            schema,
            ..
        } = spec
        else {
            unreachable!("a databricks spec")
        };
        // Plain HTTP only for a loopback address (a local test double); TLS everywhere else.
        let scheme = if is_loopback(host) { "http" } else { "https" };
        let mut client = Self::api(scheme, host, credentials)?;
        client.warehouse_id = warehouse_id.clone();
        client.catalog = catalog.clone();
        client.schema = schema.clone();
        Ok(client)
    }

    /// A client of the workspace REST API (`scheme://host`), without a SQL warehouse: what Unity
    /// Catalog credential vending calls. Online credentials are this graph's own, bound to its
    /// host; without them the environment's are used, and only for the host DATABRICKS_HOST
    /// names, so a mapping cannot send them elsewhere.
    pub(crate) fn api(
        scheme: &str,
        host: &str,
        credentials: Option<&Credentials>,
    ) -> Result<Self, VirtualError> {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let auth = match credentials {
            Some(Credentials::DatabricksToken(t)) => Auth::Token(t.clone()),
            Some(Credentials::DatabricksClient { id, secret }) => Auth::Client {
                id: id.clone(),
                secret: secret.clone(),
                token: Mutex::new(None),
            },
            Some(_) => return Err(wh_err("these credentials are not for a databricks source")),
            None => {
                let auth = match (
                    env("DATABRICKS_TOKEN"),
                    env("DATABRICKS_CLIENT_ID"),
                    env("DATABRICKS_CLIENT_SECRET"),
                ) {
                    (Some(t), ..) => Auth::Token(t),
                    (None, Some(id), Some(secret)) => Auth::Client {
                        id,
                        secret,
                        token: Mutex::new(None),
                    },
                    _ => return Err(wh_err(
                        "no Databricks credentials: set them with dbms.vgraph.setCredentials, or \
                         DATABRICKS_TOKEN, or DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET \
                         (OAuth M2M), in the server's environment",
                    )),
                };
                let named = env("DATABRICKS_HOST").map(|h| {
                    let h = h.trim_end_matches('/');
                    h.strip_prefix("https://")
                        .or_else(|| h.strip_prefix("http://"))
                        .unwrap_or(h)
                        .to_ascii_lowercase()
                });
                if named.as_deref() != Some(host.to_ascii_lowercase().as_str()) {
                    return Err(wh_err(format!(
                        "Databricks credentials are sent only to the workspace DATABRICKS_HOST \
                         names; set DATABRICKS_HOST=https://{host} in the server's environment, \
                         or set this graph's own with dbms.vgraph.setCredentials"
                    )));
                }
                auth
            }
        };
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(120)))
            .build()
            .into();
        Ok(Self {
            base: format!("{scheme}://{host}"),
            warehouse_id: String::new(),
            catalog: None,
            schema: None,
            agent,
            auth,
        })
    }

    fn bearer(&self) -> Result<String, VirtualError> {
        let (id, secret, cached) = match &self.auth {
            Auth::Token(t) => return Ok(format!("Bearer {t}")),
            Auth::Client { id, secret, token } => (id, secret, token),
        };
        let mut cached = cached.lock().map_err(src)?;
        if let Some((t, until)) = cached.as_ref() {
            if SystemTime::now() < *until {
                return Ok(format!("Bearer {t}"));
            }
        }
        use base64::Engine;
        let basic = base64::engine::general_purpose::STANDARD.encode(format!("{id}:{secret}"));
        let send = || {
            self.agent
                .post(format!("{}/oidc/v1/token", self.base))
                .header("Authorization", format!("Basic {basic}"))
                .content_type("application/x-www-form-urlencoded")
                .send("grant_type=client_credentials&scope=all-apis")
        };
        // Once more after a transport error (a reused connection the server closed): a token
        // request has no side effect. An HTTP status is never retried.
        let mut resp =
            once_more(send).map_err(|e| src(format!("databricks token request failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        if status != 200 {
            return Err(wh_err(format!(
                "databricks rejected the OAuth client (HTTP {status}); check DATABRICKS_CLIENT_ID \
                 and DATABRICKS_CLIENT_SECRET"
            )));
        }
        let j: J = serde_json::from_str(&body).map_err(src)?;
        let token = j["access_token"]
            .as_str()
            .ok_or_else(|| src("databricks token response has no access_token"))?
            .to_string();
        let ttl = j["expires_in"].as_u64().unwrap_or(300).saturating_sub(60);
        *cached = Some((token.clone(), SystemTime::now() + Duration::from_secs(ttl)));
        Ok(format!("Bearer {token}"))
    }

    pub(crate) fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<J>,
    ) -> Result<J, VirtualError> {
        match self.call_once(method, path, body.clone()) {
            // An OAuth token refused before its time (revoked, or the host slept past it): a
            // new one, once. A refused request did not run.
            Err(VirtualError::Warehouse(m))
                if m.contains("rejected the credentials") && self.forget_token() =>
            {
                self.call_once(method, path, body)
            }
            other => other,
        }
    }

    /// Drops a cached OAuth token; `false` for a personal access token (nothing to renew).
    fn forget_token(&self) -> bool {
        match &self.auth {
            Auth::Client { token, .. } => {
                *token.lock().unwrap_or_else(|p| p.into_inner()) = None;
                true
            }
            Auth::Token(_) => false,
        }
    }

    fn call_once(&self, method: &str, path: &str, body: Option<J>) -> Result<J, VirtualError> {
        let url = format!("{}{path}", self.base);
        let auth = self.bearer()?;
        let send = || match &body {
            Some(b) => self
                .agent
                .post(&url)
                .header("Authorization", &auth)
                .content_type("application/json")
                .send(b.to_string()),
            None if method == "GET" => self.agent.get(&url).header("Authorization", &auth).call(),
            None => self
                .agent
                .post(&url)
                .header("Authorization", &auth)
                .send_empty(),
        };
        // A reused connection the server closed fails once in transport; every request is sent
        // once more. That is safe because every statement this client submits is read-only
        // (SELECT, DESCRIBE HISTORY): if the first submit did arrive, it runs with no reader,
        // and only the second statement's id is polled and downloaded. A write statement must
        // never come through here. An HTTP status is never retried.
        let mut resp =
            once_more(send).map_err(|e| src(format!("databricks request failed: {e}")))?;
        let status = resp.status().as_u16();
        let text = resp.body_mut().read_to_string().unwrap_or_default();
        match status {
            200 => serde_json::from_str(&text).map_err(src),
            401 | 403 => Err(wh_err(format!(
                "databricks rejected the credentials (HTTP {status}): {}; check DATABRICKS_TOKEN \
                 (or the OAuth client) and its CAN USE grant on the warehouse",
                excerpt(&text)
            ))),
            _ => Err(src(format!("databricks HTTP {status}: {}", excerpt(&text)))),
        }
    }

    /// Submits `sql` and waits for it, cancelling on `stop`. Returns the finished statement.
    fn run(
        &self,
        sql: &str,
        params: Vec<J>,
        format: &str,
        disposition: &str,
        stop: &Stop,
    ) -> Result<Statement, VirtualError> {
        let mut req = json!({
            "warehouse_id": self.warehouse_id,
            "statement": sql,
            "parameters": params,
            "format": format,
            "disposition": disposition,
            // Answered at once; polling sees the deadline and a reset (a 10 s wait would not).
            "wait_timeout": "0s",
            "on_wait_timeout": "CONTINUE",
        });
        if let Some(c) = &self.catalog {
            req["catalog"] = json!(c);
        }
        if let Some(s) = &self.schema {
            req["schema"] = json!(s);
        }
        let mut body = self.call("POST", "/api/2.0/sql/statements", Some(req))?;
        let id = body["statement_id"]
            .as_str()
            .ok_or_else(|| src("databricks response has no statement_id"))?
            .to_string();
        let mut wait = Duration::from_millis(50);
        while matches!(state(&body), "PENDING" | "RUNNING") {
            if let Some(e) = stop.now() {
                let _ = self.call(
                    "POST",
                    &format!("/api/2.0/sql/statements/{id}/cancel"),
                    None,
                );
                return Err(e);
            }
            std::thread::sleep(wait);
            wait = (wait * 2).min(Duration::from_secs(1));
            body = match self.call("GET", &format!("/api/2.0/sql/statements/{id}"), None) {
                Ok(b) => b,
                Err(e) => {
                    // Best effort: do not leave the statement running.
                    let _ = self.call(
                        "POST",
                        &format!("/api/2.0/sql/statements/{id}/cancel"),
                        None,
                    );
                    return Err(e);
                }
            };
        }
        match state(&body) {
            "SUCCEEDED" => Ok(Statement { id, body }),
            s => Err(src(format!(
                "databricks statement {s}: {}",
                body["status"]["error"]["message"]
                    .as_str()
                    .unwrap_or("no message")
                    .chars()
                    .take(300)
                    .collect::<String>()
            ))),
        }
    }

    /// A small JSON result (`DESCRIBE HISTORY`, `count(*)`, a `LIMIT 0` describe).
    fn inline(&self, sql: &str, stop: &Stop) -> Result<Statement, VirtualError> {
        self.run(sql, vec![], "JSON_ARRAY", "INLINE", stop)
    }

    pub(crate) fn describe(
        &self,
        remote: &str,
    ) -> Result<Vec<(String, String, bool, bool)>, VirtualError> {
        let stop = Stop {
            deadline: None,
            cancel: None,
        };
        let s = self.inline(
            &format!("SELECT * FROM {} LIMIT 0", qualified(remote)),
            &stop,
        )?;
        let cols = s.body["manifest"]["schema"]["columns"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        Ok(cols
            .iter()
            .map(|c| {
                let (duck, text) = duck_type(c);
                (
                    c["name"].as_str().unwrap_or("").to_string(),
                    duck,
                    text,
                    true,
                )
            })
            .collect())
    }

    pub(crate) fn count(&self, sql: &str) -> Result<u64, VirtualError> {
        let stop = Stop {
            deadline: None,
            cancel: None,
        };
        let s = self.inline(sql, &stop)?;
        let cell = &s.body["result"]["data_array"][0][0];
        cell.as_u64()
            .or_else(|| cell.as_str()?.parse().ok())
            .ok_or_else(|| src("databricks: count returned no row"))
    }

    /// The table's latest Delta version, or `None` when it has no history (a view).
    pub(crate) fn version(&self, remote: &str, stop: &Stop) -> Result<Option<u64>, VirtualError> {
        Ok(self
            .history(remote, Some(1), stop)?
            .and_then(|h| h.first().map(|c| c.0)))
    }

    /// The table's Delta history, newest first: `(version, timestamp, operation)`, at most
    /// `limit` commits; `None` when it has no history (a view, a table of another format).
    pub(crate) fn history(
        &self,
        remote: &str,
        limit: Option<u64>,
        stop: &Stop,
    ) -> Result<Option<crate::warehouse::History>, VirtualError> {
        let limit = limit.map_or(String::new(), |n| format!(" LIMIT {n}"));
        let s = match self.inline(
            &format!("DESCRIBE HISTORY {}{limit}", qualified(remote)),
            stop,
        ) {
            Ok(s) => s,
            // Only "this has no Delta history" (a view, a table of another format) reads the
            // latest state; any other failure (a privilege, a transient error) fails the read
            // rather than silently giving up the snapshot.
            Err(VirtualError::Source(m))
                if m.starts_with("databricks statement FAILED")
                    && NO_HISTORY.iter().any(|code| m.contains(code)) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(e),
        };
        let cols = s.body["manifest"]["schema"]["columns"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let at = |name: &str| cols.iter().position(|c| c["name"] == name);
        let (v, t, o) = (at("version"), at("timestamp"), at("operation"));
        let text = |row: &J, i: Option<usize>| -> String {
            i.map(|i| &row[i])
                .map(|c| c.as_str().map_or_else(|| c.to_string(), str::to_string))
                .unwrap_or_default()
        };
        let rows = s.body["result"]["data_array"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        Ok(Some(
            rows.iter()
                .filter_map(|row| {
                    let c = &row[v?];
                    let version = c.as_u64().or_else(|| c.as_str()?.parse().ok())?;
                    Some((version, text(row, t), text(row, o)))
                })
                .collect(),
        ))
    }

    /// Runs a scan and reads every chunk of its Arrow result, at most `max_bytes` of batches
    /// (over it: cancelled, and an error starting with `bytes:`).
    pub(crate) fn fetch(
        &self,
        sql: &str,
        params: Vec<J>,
        stop: &Stop,
        max_bytes: u64,
    ) -> Result<Rows, VirtualError> {
        let mut batches = vec![];
        let downloaded = self.fetch_each(sql, params, stop, (max_bytes, false), &mut |b| {
            batches.extend(b);
            Ok(())
        })?;
        Ok(Rows::Arrow(batches, downloaded))
    }

    /// Runs a statement and hands its Arrow result to `each`, one chunk at a time, so a caller
    /// that writes each chunk away holds one chunk. At most `max_bytes` are downloaded, in all or
    /// per chunk when `per_chunk` (over it: cancelled, and an error starting with `bytes:`).
    /// Returns the bytes downloaded.
    pub(crate) fn fetch_each(
        &self,
        sql: &str,
        params: Vec<J>,
        stop: &Stop,
        (max_bytes, per_chunk): (u64, bool),
        each: &mut dyn FnMut(Vec<RecordBatch>) -> Result<(), VirtualError>,
    ) -> Result<u64, VirtualError> {
        let downloaded = Arc::new(AtomicU64::new(0));
        let s = self.run(sql, params, "ARROW_STREAM", "EXTERNAL_LINKS", stop)?;
        let chunks = s.body["manifest"]["total_chunk_count"]
            .as_u64()
            .unwrap_or(0);
        for i in 0..chunks {
            let mut batches = vec![];
            let start = if per_chunk {
                downloaded.load(Ordering::Relaxed)
            } else {
                0
            };
            if let Some(e) = stop.now() {
                let _ = self.call(
                    "POST",
                    &format!("/api/2.0/sql/statements/{}/cancel", s.id),
                    None,
                );
                return Err(e);
            }
            let links = if i == 0 && s.body["result"]["external_links"].is_array() {
                s.body["result"]["external_links"].clone()
            } else {
                self.call(
                    "GET",
                    &format!("/api/2.0/sql/statements/{}/result/chunks/{i}", s.id),
                    None,
                )?["external_links"]
                    .clone()
            };
            // One chunk per request: a response listing further chunks would append them twice.
            let links = links
                .as_array()
                .into_iter()
                .flatten()
                .filter(|l| l["chunk_index"].as_u64().is_none_or(|c| c == i));
            for link in links {
                let url = link["external_link"]
                    .as_str()
                    .ok_or_else(|| src("databricks chunk has no external_link"))?;
                // A presigned URL: the bearer token must not go to the storage host.
                let resp = match self.agent.get(url).call() {
                    Err(ureq::Error::Io(_)) => self.agent.get(url).call(),
                    r => r,
                }
                .map_err(|e| src(format!("databricks chunk download failed: {e}")))?;
                if resp.status().as_u16() != 200 {
                    return Err(src(format!(
                        "databricks chunk download: HTTP {}",
                        resp.status().as_u16()
                    )));
                }
                // Bytes as they arrive: the decoded batches share one buffer per message, so
                // their allocation sizes would count it once per column.
                let reader = arrow_ipc::reader::StreamReader::try_new_buffered(
                    Counted {
                        inner: resp.into_body().into_reader(),
                        n: downloaded.clone(),
                    },
                    None,
                )
                .map_err(|e| src(format!("databricks chunk is not an Arrow stream: {e}")))?;
                for b in reader {
                    if let Some(e) = stop.now() {
                        let _ = self.call(
                            "POST",
                            &format!("/api/2.0/sql/statements/{}/cancel", s.id),
                            None,
                        );
                        return Err(e);
                    }
                    let b = b.map_err(|e| src(format!("databricks chunk: {e}")))?;
                    // The remaining chunks are not downloaded (the statement has ended).
                    if downloaded.load(Ordering::Relaxed) - start > max_bytes {
                        return Err(wh_err(format!("bytes: more than {max_bytes}")));
                    }
                    batches.push(b);
                }
            }
            each(batches)?;
        }
        Ok(downloaded.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::Op;

    #[test]
    fn an_acl_prefilter_is_array_contains_or_a_json_text_search() {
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
        let term = |c: &str, array| crate::pushdown::AclTerm {
            column: c.into(),
            needles: vec!["user:i:a".into()],
            array,
        };
        let p = Pred::AclAny(vec![term("allow", true), term("cids", false)]);
        let (sql, params) = select("s.t", None, &scan, &[p], 5, false);
        assert!(
            sql.contains("(array_contains(`allow`, :p0) OR instr(`cids`, :p1) > 0)"),
            "{sql}"
        );
        assert_eq!(params[0]["value"], "user:i:a");
        assert_eq!(params[1]["value"], "\"user:i:a\"");
    }

    #[test]
    fn every_value_is_a_named_parameter() {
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
        let preds = vec![
            Pred::Cmp("name".into(), Op::Eq, Value::Str("a\\b'".into())),
            Pred::In("id".into(), vec![Value::Int(1), Value::Int(2)]),
            Pred::Null("id".into(), true),
        ];
        let (sql, params) = select("sales.t", Some(4), &scan, &preds, 9, false);
        assert_eq!(
            sql,
            "SELECT `id` FROM `sales`.`t` VERSION AS OF 4 WHERE `name` = :p0 AND `id` IN (:p1, :p2) \
             AND `id` IS NOT NULL LIMIT 9"
        );
        assert_eq!(params[0]["value"], "a\\b'");
        assert_eq!(params[2]["type"], "BIGINT");
    }

    #[test]
    fn a_long_in_list_is_one_json_parameter() {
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
        let ids: Vec<Value> = (0..300).map(Value::Int).collect();
        let (sql, params) = select("t", None, &scan, &[Pred::In("id".into(), ids)], 9, false);
        assert_eq!(
            sql,
            "SELECT `id` FROM `t` WHERE array_contains(from_json(:p0, 'array<bigint>'), `id`) LIMIT 9"
        );
        assert_eq!(params.len(), 1);
        assert!(params[0]["value"].as_str().unwrap().starts_with("[0,1,2"));
    }

    /// An OAuth token the workspace refuses before its `expires_in` (revoked, or the host slept
    /// past it) is fetched again once, and the call goes through.
    #[test]
    fn a_refused_oauth_token_is_fetched_again_once() {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let (mut tokens, mut seen) = (0, vec![]);
            for _ in 0..4 {
                let (stream, _) = listener.accept().unwrap();
                let mut r = BufReader::new(stream.try_clone().unwrap());
                let (mut line, mut auth, mut len) = (String::new(), String::new(), 0);
                r.read_line(&mut line).unwrap();
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    let l = h.to_ascii_lowercase();
                    if let Some(v) = l.strip_prefix("authorization:") {
                        auth = v.trim().to_string();
                    }
                    if let Some(v) = l.strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                std::io::Read::read_exact(&mut r, &mut vec![0; len]).unwrap();
                let (status, body) = if line.contains("/oidc/v1/token") {
                    tokens += 1;
                    (
                        "200 OK",
                        format!(r#"{{"access_token":"t{tokens}","expires_in":3600}}"#),
                    )
                } else if auth == "bearer t1" {
                    ("401 Unauthorized", "{}".to_string())
                } else {
                    ("200 OK", r#"{"ok":true}"#.to_string())
                };
                seen.push(format!(
                    "{} {auth}",
                    line.split_whitespace().nth(1).unwrap()
                ));
                write!(
                    &stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            seen
        });
        let creds = Credentials::DatabricksClient {
            id: "app".into(),
            secret: "s".into(),
        };
        let api = Databricks::api("http", &host, Some(&creds)).unwrap();
        assert_eq!(api.call("GET", "/x", None).unwrap()["ok"], true);
        let seen = server.join().unwrap();
        assert_eq!(seen[1], "/x bearer t1");
        assert_eq!(seen[3], "/x bearer t2");
    }

    #[test]
    fn types_keep_precision_and_refuse_an_unknown_scale() {
        let c = |v: serde_json::Value| duck_type(&v);
        assert_eq!(
            c(json!({"type_name": "INTERVAL", "type_text": "a**//b"})).0,
            "VARCHAR /* AB */"
        );
        assert_eq!(c(json!({"type_name": "FLOAT"})).0, "FLOAT");
        assert_eq!(c(json!({"type_name": "DOUBLE"})).0, "DOUBLE");
        assert!(c(json!({"type_name": "DECIMAL"}))
            .0
            .starts_with("VARCHAR /*"));
        assert_eq!(
            c(json!({"type_name": "DECIMAL", "type_precision": 10, "type_scale": 2})).0,
            "DECIMAL(10,2)"
        );
    }
}
