//! Databricks over the SQL Statement Execution API: `ARROW_STREAM` + `EXTERNAL_LINKS`, polling,
//! cancel on deadline or reset, every value a named parameter, each table pinned to its Delta
//! version on first use in a transaction.
use super::{src, wh_err, Rows, Stop};
use crate::error::VirtualError;
use crate::mapping::{is_loopback, SourceSpec};
use crate::pushdown::{Pred, Scan};
use brainwire_core::value::Value;
use serde_json::{json, Value as J};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Named parameters per statement: an `IN` list longer than this is several statements.
pub(crate) const IN_CHUNK: usize = 256;

pub(crate) fn quote(ident: &str) -> String {
    format!("`{}`", ident.replace('`', "``"))
}

fn qualified(remote: &str) -> String {
    remote.split('.').map(quote).collect::<Vec<_>>().join(".")
}

enum Auth {
    Token(String),
    /// OAuth M2M: client id and secret, and the last access token with its expiry.
    Client {
        id: String,
        secret: String,
        token: Mutex<Option<(String, Instant)>>,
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

fn param(name: String, v: &Value) -> J {
    let (ty, text) = match v {
        Value::Int(i) => ("BIGINT", i.to_string()),
        Value::Float(f) => ("DOUBLE", format!("{f:?}")),
        Value::Bool(b) => ("BOOLEAN", b.to_string()),
        Value::Str(s) => ("STRING", s.clone()),
        _ => ("STRING", String::new()),
    };
    json!({"name": name, "value": text, "type": ty})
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
    let mut params = vec![];
    let mut p = |v: &Value| {
        let name = format!("p{}", params.len());
        params.push(param(name.clone(), v));
        format!(":{name}")
    };
    let conds: Vec<String> = preds
        .iter()
        .filter(|x| match x {
            // Only scalar values; the pushdown pass never produces others.
            Pred::Cmp(_, _, v) => !matches!(v, Value::List(_) | Value::Map(_) | Value::Null),
            _ => true,
        })
        .map(|x| match x {
            Pred::Cmp(c, op, v) => format!("{} {} {}", quote(c), op.sql(), p(v)),
            Pred::In(c, vs) => format!(
                "{} IN ({})",
                quote(c),
                vs.iter().map(&mut p).collect::<Vec<_>>().join(", ")
            ),
            Pred::Null(c, not) => {
                format!("{} IS {}NULL", quote(c), if *not { "NOT " } else { "" })
            }
        })
        .collect();
    let cols: Vec<String> = scan.columns.iter().map(|c| quote(c)).collect();
    let mut sql = format!("SELECT {} FROM {}", cols.join(", "), qualified(remote));
    if let Some(v) = version {
        sql += &format!(" VERSION AS OF {v}");
    }
    if !conds.is_empty() {
        sql += &format!(" WHERE {}", conds.join(" AND "));
    }
    sql += &format!(" LIMIT {limit}");
    (sql, params)
}

/// The DuckDB type of a column the API describes, and whether its value is text.
fn duck_type(c: &J) -> (String, bool) {
    let name = c["type_name"].as_str().unwrap_or("").to_ascii_uppercase();
    let text = c["type_text"].as_str().unwrap_or("").to_ascii_uppercase();
    let t = match name.as_str() {
        "BYTE" | "SHORT" | "INT" | "LONG" => "BIGINT",
        "FLOAT" | "DOUBLE" => "DOUBLE",
        "BOOLEAN" => "BOOLEAN",
        "DATE" => "DATE",
        "TIMESTAMP" => "TIMESTAMPTZ",
        "TIMESTAMP_NTZ" => "TIMESTAMP",
        "DECIMAL" => {
            let n = |k: &str| c[k].as_u64().or_else(|| c[k].as_str()?.parse().ok());
            let p = n("type_precision").unwrap_or(38).clamp(1, 38);
            let s = n("type_scale").unwrap_or(0).min(p);
            return (format!("DECIMAL({p},{s})"), false);
        }
        "STRING" | "CHAR" | "VARCHAR" => return ("VARCHAR".into(), true),
        "ARRAY" if text == "ARRAY<STRING>" => "VARCHAR[]",
        _ => return (format!("VARCHAR /* {} */", text.replace("*/", "")), false),
    };
    (t.into(), false)
}

impl Databricks {
    pub(crate) fn new(spec: &SourceSpec) -> Result<Self, VirtualError> {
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
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let auth =
            match (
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
                    "no Databricks credentials: set DATABRICKS_TOKEN, or DATABRICKS_CLIENT_ID and \
                     DATABRICKS_CLIENT_SECRET (OAuth M2M), in the server's environment",
                )),
            };
        // Plain HTTP only for a loopback host (a local test double); TLS everywhere else.
        let scheme = if is_loopback(host) { "http" } else { "https" };
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(120)))
            .build()
            .into();
        Ok(Self {
            base: format!("{scheme}://{host}"),
            warehouse_id: warehouse_id.clone(),
            catalog: catalog.clone(),
            schema: schema.clone(),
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
            if Instant::now() < *until {
                return Ok(format!("Bearer {t}"));
            }
        }
        use base64::Engine;
        let basic = base64::engine::general_purpose::STANDARD.encode(format!("{id}:{secret}"));
        let mut resp = self
            .agent
            .post(format!("{}/oidc/v1/token", self.base))
            .header("Authorization", format!("Basic {basic}"))
            .content_type("application/x-www-form-urlencoded")
            .send("grant_type=client_credentials&scope=all-apis")
            .map_err(|e| src(format!("databricks token request failed: {e}")))?;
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
        *cached = Some((token.clone(), Instant::now() + Duration::from_secs(ttl)));
        Ok(format!("Bearer {token}"))
    }

    fn call(&self, method: &str, path: &str, body: Option<J>) -> Result<J, VirtualError> {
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
        // A reused connection the server closed fails once in transport; a status poll, a chunk
        // list or a cancel is safe to send again (a new statement is not resent).
        let resp = match send() {
            Err(ureq::Error::Io(_)) if method == "GET" || body.is_none() => send(),
            r => r,
        };
        let mut resp = resp.map_err(|e| src(format!("databricks request failed: {e}")))?;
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
            "wait_timeout": "10s",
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
            body = self.call("GET", &format!("/api/2.0/sql/statements/{id}"), None)?;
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
    ) -> Result<Vec<(String, String, bool)>, VirtualError> {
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
                (c["name"].as_str().unwrap_or("").to_string(), duck, text)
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
        let s = match self.inline(
            &format!("DESCRIBE HISTORY {} LIMIT 1", qualified(remote)),
            stop,
        ) {
            Ok(s) => s,
            // The statement ran and failed (a view or a table without history): read latest.
            Err(VirtualError::Source(m)) if m.starts_with("databricks statement FAILED") => {
                return Ok(None)
            }
            Err(e) => return Err(e),
        };
        let cols = s.body["manifest"]["schema"]["columns"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let at = cols.iter().position(|c| c["name"] == "version");
        let cell = at.map(|i| &s.body["result"]["data_array"][0][i]);
        Ok(cell.and_then(|c| c.as_u64().or_else(|| c.as_str()?.parse().ok())))
    }

    /// Runs a scan and reads every chunk of its Arrow result.
    pub(crate) fn fetch(
        &self,
        sql: &str,
        params: Vec<J>,
        stop: &Stop,
    ) -> Result<Rows, VirtualError> {
        let s = self.run(sql, params, "ARROW_STREAM", "EXTERNAL_LINKS", stop)?;
        let chunks = s.body["manifest"]["total_chunk_count"]
            .as_u64()
            .unwrap_or(0);
        let mut batches = vec![];
        for i in 0..chunks {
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
            for link in links.as_array().into_iter().flatten() {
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
                let reader = arrow_ipc::reader::StreamReader::try_new_buffered(
                    resp.into_body().into_reader(),
                    None,
                )
                .map_err(|e| src(format!("databricks chunk is not an Arrow stream: {e}")))?;
                for b in reader {
                    batches.push(b.map_err(|e| src(format!("databricks chunk: {e}")))?);
                }
            }
        }
        Ok(Rows::Arrow(batches))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::Op;

    #[test]
    fn every_value_is_a_named_parameter() {
        let scan = Scan {
            table: "t".into(),
            temp: "bw_scan_0".into(),
            columns: vec!["id".into()],
            preds: vec![],
            limit: None,
            joins: vec![],
        };
        let preds = vec![
            Pred::Cmp("name".into(), Op::Eq, Value::Str("a\\b'".into())),
            Pred::In("id".into(), vec![Value::Int(1), Value::Int(2)]),
        ];
        let (sql, params) = select("sales.t", Some(4), &scan, &preds, 9, false);
        assert_eq!(
            sql,
            "SELECT `id` FROM `sales`.`t` VERSION AS OF 4 WHERE `name` = :p0 AND `id` IN (:p1, :p2) LIMIT 9"
        );
        assert_eq!(params[0]["value"], "a\\b'");
        assert_eq!(params[2]["type"], "BIGINT");
    }
}
