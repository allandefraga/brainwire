//! Delta tables read in place through vended credentials: `unity` (Unity Catalog's storage
//! location and temporary table credentials) and `fabric` (OneLake with a Microsoft Entra
//! token). The tables become `files` Delta tables; every transaction first replaces the DuckDB
//! secrets that are within [`MARGIN`] of expiring, then pins each table's Delta version.
//! Expiry is wall-clock time: a monotonic clock stops while the host sleeps (a laptop lid, a
//! paused VM), so a credential an `Instant` still called fresh had expired an hour ago.
use crate::credentials::Credentials;
use crate::duck::quote;
use crate::error::VirtualError;
use crate::mapping::{
    is_loopback, unity_host, FileFormat, FileTable, S3Spec, SourceSpec, UrlStyle,
};
use crate::warehouse::databricks::Databricks;
use serde_json::{json, Value as J};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Credentials are replaced this long before they expire, so a transaction never starts with
/// one about to lapse (vended credentials last about an hour, an Entra token about an hour).
pub(crate) const MARGIN: Duration = Duration::from_secs(5 * 60);

/// The Entra scope of OneLake (Azure Storage).
const STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
const ONELAKE: &str = "onelake.dfs.fabric.microsoft.com";

/// TEST ONLY (scripts/lake_it.sh): an Azure Storage connection string, for Azurite. When set,
/// a `fabric` source reads `az://<workspace>/<item>/Tables/...` through it instead of OneLake
/// (Azurite has no DFS endpoint and takes no bearer token over plain HTTP). The Entra token
/// is still fetched and refreshed, but storage does not check it.
const TEST_ONELAKE: &str = "BRAINWIRE_TEST_ONELAKE_CONNECTION_STRING";

fn test_onelake() -> Option<String> {
    std::env::var(TEST_ONELAKE).ok().filter(|v| !v.is_empty())
}

fn err(m: impl Into<String>) -> VirtualError {
    VirtualError::Warehouse(m.into())
}

enum Provider {
    Unity {
        api: Box<Databricks>,
        /// Per table, in `tables` order: its Unity table id and storage location (`None`: a
        /// local location, read with no secret).
        tables: Vec<(String, Option<String>)>,
        region: Option<String>,
        s3: Option<S3Spec>,
    },
    Fabric {
        token: Entra,
        workspace: String,
    },
}

/// A vended source and its tables, read as `files` Delta tables.
type Opened = (Vended, BTreeMap<String, FileTable>);

pub(crate) struct Vended {
    provider: Provider,
    /// Per secret: until when it is valid and its statement (`None`: not created yet).
    until: Mutex<Vec<Option<(SystemTime, String)>>>,
}

impl Vended {
    /// Resolves each table of a `unity` or `fabric` source to its Delta location; `None` for
    /// any other kind. Reads nothing but Unity's table metadata.
    pub(crate) fn open(
        spec: &SourceSpec,
        credentials: Option<&Credentials>,
    ) -> Result<Option<Opened>, VirtualError> {
        let (provider, files, secrets) = match spec {
            SourceSpec::Unity {
                host,
                catalog,
                schema,
                tables,
                region,
                s3,
            } => {
                let (scheme, bare) = unity_host(host).map_err(|e| VirtualError::Mapping(e.0))?;
                let api = Databricks::api(scheme, bare, credentials)?;
                let mut files = BTreeMap::new();
                let mut vended = vec![];
                for (name, remote) in tables {
                    let full = match remote.split('.').count() {
                        1 => match schema {
                            Some(schema) => format!("{catalog}.{schema}.{remote}"),
                            None => {
                                return Err(err(format!(
                                    "unity table {remote} needs a schema: `schema.table`"
                                )))
                            }
                        },
                        2 => format!("{catalog}.{remote}"),
                        _ => remote.clone(),
                    };
                    let t = api.call(
                        "GET",
                        // Percent-encoded: a name cannot reach another API path (L4).
                        &format!("/api/2.1/unity-catalog/tables/{}", form(&full)),
                        None,
                    )?;
                    if let Some(f) = t["data_source_format"].as_str() {
                        if !f.eq_ignore_ascii_case("DELTA") {
                            return Err(err(format!(
                                "unity table {full} is {f}; only Delta tables are read"
                            )));
                        }
                    }
                    let location = t["storage_location"]
                        .as_str()
                        .ok_or_else(|| err(format!("unity table {full} has no storage location")))?
                        .trim_end_matches('/')
                        .to_string();
                    let id = t["table_id"]
                        .as_str()
                        .ok_or_else(|| err(format!("unity table {full} has no table id")))?
                        .to_string();
                    let (path, remote) = match crate::mapping::url_scheme(&location) {
                        Some("s3" | "s3a") => (location.clone(), Some(location)),
                        Some("file") => (location.trim_start_matches("file://").to_string(), None),
                        None => (location, None),
                        Some(other) => {
                            return Err(err(format!(
                                "unity table {full} is stored on {other}://; this build reads \
                                 vended credentials for S3 locations only"
                            )))
                        }
                    };
                    files.insert(
                        name.clone(),
                        FileTable {
                            format: FileFormat::Delta,
                            path,
                        },
                    );
                    vended.push((id, remote));
                }
                let n = vended.len();
                (
                    Provider::Unity {
                        api: Box::new(api),
                        tables: vended,
                        region: region.clone(),
                        s3: s3.clone(),
                    },
                    files,
                    n,
                )
            }
            SourceSpec::Fabric {
                workspace,
                item,
                tables,
            } => {
                let token = Entra::new(credentials)?;
                let files = tables
                    .iter()
                    .map(|(name, remote)| {
                        let path = match test_onelake() {
                            Some(_) => format!(
                                "az://{workspace}/{item}/Tables/{}",
                                remote.replace('.', "/")
                            ),
                            None => onelake_path(workspace, item, remote),
                        };
                        (
                            name.clone(),
                            FileTable {
                                format: FileFormat::Delta,
                                path,
                            },
                        )
                    })
                    .collect();
                (
                    Provider::Fabric {
                        token,
                        workspace: workspace.clone(),
                    },
                    files,
                    1,
                )
            }
            _ => return Ok(None),
        };
        Ok(Some((
            Self {
                provider,
                until: Mutex::new(vec![None; secrets]),
            },
            files,
        )))
    }

    /// Forgets every secret, so the next [`Vended::refresh`] vends them all again: storage
    /// refused one before the time it was vended for.
    pub(crate) fn invalidate(&self) {
        let mut until = self.until.lock().unwrap_or_else(|p| p.into_inner());
        until.iter_mut().for_each(|slot| *slot = None);
    }

    /// Replaces every secret that is missing or within [`MARGIN`] of expiring, on `conn`'s
    /// instance (secrets are shared by its connections). Returns the current secrets'
    /// statements, for a cache build's own instance.
    pub(crate) fn refresh(&self, conn: &duckdb::Connection) -> Result<String, VirtualError> {
        let mut until = self.until.lock().unwrap_or_else(|p| p.into_inner());
        for (i, slot) in until.iter_mut().enumerate() {
            if !stale(slot.as_ref().map(|(t, _)| *t)) {
                continue;
            }
            let (sql, valid) = self.secret(i)?;
            let sql = sql.unwrap_or_default();
            conn.execute_batch(&sql).map_err(crate::duck::secret_free)?;
            *slot = Some((valid, sql));
        }
        Ok(until
            .iter()
            .flatten()
            .map(|(_, sql)| sql.as_str())
            .collect())
    }

    /// Secret `i`'s statement (`None`: a local table needs none) and until when it is valid.
    fn secret(&self, i: usize) -> Result<(Option<String>, SystemTime), VirtualError> {
        match &self.provider {
            Provider::Unity {
                api,
                tables,
                region,
                s3,
            } => {
                let (id, location) = &tables[i];
                let Some(location) = location else {
                    return Ok((None, SystemTime::now() + Duration::from_secs(365 * 86_400)));
                };
                let c = api.call(
                    "POST",
                    "/api/2.1/unity-catalog/temporary-table-credentials",
                    Some(json!({"table_id": id, "operation": "READ"})),
                )?;
                let aws = &c["aws_temp_credentials"];
                let field = |k: &str| {
                    aws[k].as_str().filter(|v| !v.is_empty()).ok_or_else(|| {
                        err(format!(
                            "unity sent no aws_temp_credentials.{k} for {location}"
                        ))
                    })
                };
                let mut sql = format!(
                    "CREATE OR REPLACE SECRET bw_vend_{i} (TYPE s3, KEY_ID {}, SECRET {}",
                    quote(field("access_key_id")?),
                    quote(field("secret_access_key")?)
                );
                if let Some(t) = aws["session_token"].as_str().filter(|t| !t.is_empty()) {
                    sql += &format!(", SESSION_TOKEN {}", quote(t));
                }
                // Unity's locations carry no region, and S3 answers a request sent to the wrong
                // one with a redirect DuckDB cannot follow: ask the bucket when nothing says.
                let given = s3
                    .as_ref()
                    .and_then(|s| s.region.as_deref())
                    .or(region.as_deref());
                let custom = s3.as_ref().is_some_and(|s| s.endpoint.is_some());
                let detected = match (given, custom) {
                    (None, false) => bucket(location).and_then(|b| bucket_region(AWS_S3, b)),
                    _ => None,
                };
                sql += &s3_options(given.or(detected.as_deref()), s3.as_ref());
                sql += &format!(", SCOPE {});", quote(location));
                Ok((sql.into(), expiry(&c["expiration_time"])))
            }
            Provider::Fabric { token, workspace } => {
                let (access, valid) = token.fetch()?;
                if let Some(test) = test_onelake() {
                    return Ok((
                        Some(format!(
                            "CREATE OR REPLACE SECRET bw_vend_0 (TYPE azure, CONNECTION_STRING {}, \
                             SCOPE {});",
                            quote(&test),
                            quote(&format!("az://{workspace}/"))
                        )),
                        valid,
                    ));
                }
                Ok((
                    Some(format!(
                        "CREATE OR REPLACE SECRET bw_vend_0 (TYPE azure, PROVIDER access_token, \
                         ACCESS_TOKEN {}, ACCOUNT_NAME 'onelake', SCOPE {});",
                        quote(&access),
                        quote(&format!("abfss://{workspace}@{ONELAKE}/"))
                    )),
                    valid,
                ))
            }
        }
    }
}

/// Whether a secret valid `until` must be replaced before a transaction starts.
fn stale(until: Option<SystemTime>) -> bool {
    until.is_none_or(|t| SystemTime::now() + MARGIN >= t)
}

/// `expiration_time` (milliseconds since the epoch); a missing one is already past, so the
/// next transaction asks again.
fn expiry(ms: &J) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms.as_u64().unwrap_or(0))
}

/// S3's global endpoint, which answers a bucket `HEAD` from any region.
const AWS_S3: &str = "https://s3.amazonaws.com";

/// The bucket of an `s3://` or `s3a://` location.
fn bucket(location: &str) -> Option<&str> {
    let rest = location.split_once("://")?.1;
    let b = rest.split('/').next()?;
    (!b.is_empty()).then_some(b)
}

/// The region of `bucket`, from the `x-amz-bucket-region` header S3 sends on an anonymous
/// `HEAD` of the bucket (with a 200, 301 or 403 alike), cached for the process. `None` when the
/// probe fails or the header is missing; a failure is not cached.
fn bucket_region(base: &str, bucket: &str) -> Option<String> {
    static CACHE: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());
    let key = format!("{base}/{bucket}");
    if let Some(r) = CACHE.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
        return Some(r.clone());
    }
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(0)
        .timeout_global(Some(Duration::from_secs(10)))
        .build()
        .into();
    let response = agent.head(&key).call().ok()?;
    let region = response
        .headers()
        .get("x-amz-bucket-region")?
        .to_str()
        .ok()?
        .to_string();
    let valid = (1..=32).contains(&region.len())
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !valid {
        return None;
    }
    let mut cache = CACHE.lock().unwrap_or_else(|p| p.into_inner());
    // ponytail: unbounded, but holds one entry per bucket a mapping names.
    cache.insert(key, region.clone());
    Some(region)
}

/// The S3 secret's region and endpoint options.
fn s3_options(region: Option<&str>, s3: Option<&S3Spec>) -> String {
    let mut sql = String::new();
    if let Some(r) = s3.and_then(|s| s.region.as_deref()).or(region) {
        sql += &format!(", REGION {}", quote(r));
    }
    if let Some(s3) = s3 {
        if let Some(e) = &s3.endpoint {
            sql += &format!(", ENDPOINT {}", quote(e));
        }
        if let Some(u) = s3.url_style {
            let style = if u == UrlStyle::Path { "path" } else { "vhost" };
            sql += &format!(", URL_STYLE '{style}'");
        }
        if let Some(ssl) = s3.use_ssl {
            sql += &format!(", USE_SSL {ssl}");
        }
    }
    sql
}

/// A Fabric table's OneLake path: `<item>/Tables/<schema>/<table>`, or `<item>/Tables/<table>`
/// in a lakehouse without schemas.
pub(crate) fn onelake_path(workspace: &str, item: &str, table: &str) -> String {
    format!(
        "abfss://{workspace}@{ONELAKE}/{item}/Tables/{}",
        table.replace('.', "/")
    )
}

/// A Microsoft Entra service principal's token for Azure Storage (client credentials).
struct Entra {
    url: String,
    form: String,
    agent: ureq::Agent,
}

/// `application/x-www-form-urlencoded` escaping; also one URL path segment.
fn form(v: &str) -> String {
    v.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Entra {
    /// Online credentials, or `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`.
    /// The authority is `AZURE_AUTHORITY_HOST` (default `https://login.microsoftonline.com`;
    /// plain http only for a loopback test double).
    fn new(credentials: Option<&Credentials>) -> Result<Self, VirtualError> {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let (tenant, id, secret) = match credentials {
            Some(Credentials::Entra {
                tenant_id,
                client_id,
                client_secret,
            }) => (tenant_id.clone(), client_id.clone(), client_secret.clone()),
            Some(_) => return Err(err("these credentials are not for a fabric source")),
            None => match (
                env("AZURE_TENANT_ID"),
                env("AZURE_CLIENT_ID"),
                env("AZURE_CLIENT_SECRET"),
            ) {
                (Some(t), Some(i), Some(s)) => (t, i, s),
                _ => {
                    return Err(err(
                        "no Fabric credentials: set them with dbms.vgraph.setCredentials, or \
                         AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET in the \
                         server's environment",
                    ))
                }
            },
        };
        if !tenant
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.'))
        {
            return Err(err("fabric tenant_id must be a tenant id or domain"));
        }
        let authority = env("AZURE_AUTHORITY_HOST")
            .unwrap_or_else(|| "https://login.microsoftonline.com".into());
        let authority = authority.trim_end_matches('/');
        let host = authority
            .strip_prefix("https://")
            .or_else(|| authority.strip_prefix("http://").filter(|h| is_loopback(h)))
            .ok_or_else(|| err("AZURE_AUTHORITY_HOST must be https (http only on loopback)"))?;
        let scheme = if authority.starts_with("https://") {
            "https"
        } else {
            "http"
        };
        Ok(Self {
            url: format!("{scheme}://{host}/{tenant}/oauth2/v2.0/token"),
            form: format!(
                "client_id={}&client_secret={}&grant_type=client_credentials&scope={}",
                form(&id),
                form(&secret),
                form(STORAGE_SCOPE)
            ),
            agent: ureq::Agent::config_builder()
                .http_status_as_error(false)
                .timeout_global(Some(Duration::from_secs(60)))
                .build()
                .into(),
        })
    }

    /// A new access token and until when it is valid.
    fn fetch(&self) -> Result<(String, SystemTime), VirtualError> {
        let mut resp = self
            .agent
            .post(&self.url)
            .content_type("application/x-www-form-urlencoded")
            .send(&self.form)
            .map_err(|e| VirtualError::Source(format!("entra token request failed: {e}")))?;
        let status = resp.status().as_u16();
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        let j: J = serde_json::from_str(&body).unwrap_or(J::Null);
        if status != 200 {
            // The error code only (`invalid_client`): the description can echo the request.
            return Err(err(format!(
                "Microsoft Entra refused the service principal (HTTP {status}, {}); check the \
                 fabric credentials",
                j["error"].as_str().unwrap_or("no error code")
            )));
        }
        let token = j["access_token"]
            .as_str()
            .ok_or_else(|| err("the Entra token response has no access_token"))?
            .to_string();
        // `expires_in` is a number, or a string from some endpoints.
        let secs = j["expires_in"]
            .as_u64()
            .or_else(|| j["expires_in"].as_str()?.parse().ok())
            .unwrap_or(0);
        Ok((token, SystemTime::now() + Duration::from_secs(secs)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};

    #[test]
    fn onelake_paths_follow_the_schema_or_not() {
        assert_eq!(
            onelake_path("ws", "sales.Lakehouse", "dbo.orders"),
            "abfss://ws@onelake.dfs.fabric.microsoft.com/sales.Lakehouse/Tables/dbo/orders"
        );
        assert_eq!(
            onelake_path("ws", "lh", "orders"),
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/orders"
        );
        assert_eq!(form("a b&c=d"), "a%20b%26c%3Dd");
    }

    /// A token endpoint answering `n` requests; returns its base URL and the request bodies.
    fn entra(n: usize, ttl: u64) -> (String, std::thread::JoinHandle<Vec<(String, String)>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let mut seen = vec![];
            for i in 0..n {
                let (stream, _) = listener.accept().unwrap();
                let mut r = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                let mut len = 0;
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; len];
                r.read_exact(&mut body).unwrap();
                seen.push((line, String::from_utf8(body).unwrap()));
                let reply = format!(r#"{{"access_token":"tok{i}","expires_in":{ttl}}}"#);
                write!(
                    &stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                )
                .unwrap();
            }
            seen
        });
        (base, handle)
    }

    #[test]
    fn a_fabric_token_is_fetched_for_storage_and_refreshed_before_expiry() {
        let (base, server) = entra(3, 120);
        std::env::set_var("AZURE_AUTHORITY_HOST", &base);
        let creds = Credentials::Entra {
            tenant_id: "tenant-1".into(),
            client_id: "app".into(),
            client_secret: "s&cret".into(),
        };
        let spec = SourceSpec::Fabric {
            workspace: "ws".into(),
            item: "lh".into(),
            tables: BTreeMap::from([("orders".to_string(), "dbo.orders".to_string())]),
        };
        let (v, files) = Vended::open(&spec, Some(&creds)).unwrap().unwrap();
        std::env::remove_var("AZURE_AUTHORITY_HOST");
        assert_eq!(
            files["orders"].path,
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/dbo/orders"
        );
        // Each secret statement carries a fresh token, never logged; a token valid for less
        // than the margin is fetched again by the next transaction.
        let (sql, until) = v.secret(0).unwrap();
        let sql = sql.unwrap();
        assert!(sql.contains("ACCESS_TOKEN 'tok0'"), "{sql}");
        assert!(sql.contains("SCOPE 'abfss://ws@onelake.dfs.fabric.microsoft.com/'"));
        assert!(stale(Some(until)) && stale(None));
        assert!(!stale(Some(SystemTime::now() + MARGIN * 2)));
        let (sql, _) = v.secret(0).unwrap();
        assert!(sql.unwrap().contains("'tok1'"));
        v.secret(0).unwrap();
        let seen = server.join().unwrap();
        assert!(seen[0].0.starts_with("POST /tenant-1/oauth2/v2.0/token "));
        assert_eq!(
            seen[0].1,
            "client_id=app&client_secret=s%26cret&grant_type=client_credentials&scope=https%3A%2F%2Fstorage.azure.com%2F.default"
        );
    }

    /// A bucket in another region than the global endpoint's: S3 answers the `HEAD` with a 301
    /// and the bucket's region, which is read once and then served from the cache.
    #[test]
    fn a_bucket_region_is_read_from_the_head_answer_and_cached() {
        assert_eq!(bucket("s3://lake-eu/tables/orders"), Some("lake-eu"));
        assert_eq!(bucket("s3a://b"), Some("b"));
        assert_eq!(bucket("s3:///x"), None);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let mut lines = vec![];
            // Two buckets, one request each: the third lookup is the cache's.
            for region in ["eu-north-1", "bad region!"] {
                let (stream, _) = listener.accept().unwrap();
                let mut r = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                }
                lines.push(line);
                write!(
                    &stream,
                    "HTTP/1.1 301 Moved Permanently\r\nx-amz-bucket-region: {region}\r\n\
                     Content-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
            lines
        });
        assert_eq!(
            bucket_region(&base, "lake-eu").as_deref(),
            Some("eu-north-1")
        );
        // Not a region name: ignored, the secret keeps DuckDB's default.
        assert_eq!(bucket_region(&base, "odd"), None);
        assert_eq!(
            bucket_region(&base, "lake-eu").as_deref(),
            Some("eu-north-1")
        );
        let lines = server.join().unwrap();
        assert!(lines[0].starts_with("HEAD /lake-eu "), "{lines:?}");
        assert!(lines[1].starts_with("HEAD /odd "), "{lines:?}");
        // Nobody listening: no region, nothing cached.
        assert_eq!(bucket_region("http://127.0.0.1:9", "gone"), None);
    }
}
