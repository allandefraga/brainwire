//! Credentials of one virtual graph, set online (`dbms.vgraph.setCredentials`) and held in
//! memory only: never serialized, never printed (`Debug` shows `***`).
use std::collections::BTreeMap;

/// The start of the message of a query that reads a virtual graph whose credentials are not set
/// (after a restart: they are never written to disk).
pub const REQUIRED: &str = "credentials required for virtual graph";

/// The code of that failure.
pub const UNAVAILABLE: &str = "Neo.TransientError.Database.DatabaseUnavailable";

/// `credentials required for virtual graph <name>`.
pub fn required(name: &str) -> String {
    format!("{REQUIRED} {name}")
}

/// Is `error` a refused login or a failed connection, which is about the credentials (or the
/// address they go to)? Anything else a source or a mapping says is not.
pub fn refused(error: &str) -> bool {
    const SIGNS: [&str; 27] = [
        // This crate's own refusals.
        "rejected the login",
        "rejected the credentials",
        "rejected the oauth client",
        "refused the service principal",
        "no password for",
        "no databricks credentials",
        "no fabric credentials",
        "credentials are sent only to",
        "credentials are not for",
        "token request failed",
        "databricks request failed",
        // The PostgreSQL client and DuckDB's readers.
        "authentication failed",
        "authentication error",
        "authenticationfailed",
        "error connecting to",
        "unable to connect to",
        "could not connect to",
        "could not establish connection",
        "tls handshake",
        "communicating with the server",
        // Object storage.
        "http 401",
        "http 403",
        "403 (forbidden)",
        "accessdenied",
        "invalidaccesskeyid",
        "signaturedoesnotmatch",
        "expiredtoken",
    ];
    let error = error.to_ascii_lowercase();
    SIGNS.iter().any(|s| error.contains(s))
}

#[derive(Clone, PartialEq)]
pub enum Credentials {
    Redshift {
        user: String,
        password: String,
    },
    /// Databricks SQL and Unity Catalog: a personal access token.
    DatabricksToken(String),
    /// Databricks SQL and Unity Catalog: OAuth M2M (a service principal).
    DatabricksClient {
        id: String,
        secret: String,
    },
    /// Fabric OneLake: a Microsoft Entra service principal.
    Entra {
        tenant_id: String,
        client_id: String,
        client_secret: String,
    },
    /// A `files` source on S3.
    S3 {
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    },
    /// A DuckLake source: the Postgres catalog's password and the S3 data path's keys.
    DuckLake {
        pg_password: Option<String>,
        s3: Option<(String, String)>,
    },
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credentials(***)")
    }
}

/// Parses the credentials map of `dbms.vgraph.setCredentials` for a source of `kind`. Keys are
/// case-sensitive; an unknown or missing key is refused (its value is never quoted).
pub fn parse(kind: &str, map: &BTreeMap<String, String>) -> Result<Credentials, String> {
    let keys: Vec<&str> = map.keys().map(String::as_str).collect();
    let take = |k: &str| map.get(k).filter(|v| !v.is_empty()).cloned();
    let only = |allowed: &[&str]| -> Result<(), String> {
        match keys.iter().find(|k| !allowed.contains(k)) {
            Some(k) => Err(format!(
                "unknown credential key \"{k}\" for a {kind} source; expected {}",
                allowed.join(", ")
            )),
            None => Ok(()),
        }
    };
    let need = |k: &str| take(k).ok_or_else(|| format!("{kind} credentials need \"{k}\""));
    match kind {
        "redshift" => {
            only(&["user", "password"])?;
            Ok(Credentials::Redshift {
                user: need("user")?,
                password: need("password")?,
            })
        }
        "databricks" | "unity" => {
            only(&["token", "client_id", "client_secret"])?;
            match (take("token"), take("client_id"), take("client_secret")) {
                (Some(t), None, None) => Ok(Credentials::DatabricksToken(t)),
                (None, Some(id), Some(secret)) => Ok(Credentials::DatabricksClient { id, secret }),
                _ => Err(format!(
                    "{kind} credentials need either \"token\" or \"client_id\" and \"client_secret\""
                )),
            }
        }
        "fabric" => {
            only(&["tenant_id", "client_id", "client_secret"])?;
            Ok(Credentials::Entra {
                tenant_id: need("tenant_id")?,
                client_id: need("client_id")?,
                client_secret: need("client_secret")?,
            })
        }
        "files" => {
            only(&["access_key_id", "secret_access_key", "session_token"])?;
            Ok(Credentials::S3 {
                access_key_id: need("access_key_id")?,
                secret_access_key: need("secret_access_key")?,
                session_token: take("session_token"),
            })
        }
        "ducklake" => {
            only(&["pg_password", "s3_access_key_id", "s3_secret_access_key"])?;
            let s3 = match (take("s3_access_key_id"), take("s3_secret_access_key")) {
                (Some(k), Some(s)) => Some((k, s)),
                (None, None) => None,
                _ => {
                    return Err("ducklake credentials need both \"s3_access_key_id\" and \
                         \"s3_secret_access_key\", or neither"
                        .into())
                }
            };
            let pg_password = take("pg_password");
            if pg_password.is_none() && s3.is_none() {
                return Err("ducklake credentials need \"pg_password\" or the s3 keys".into());
            }
            Ok(Credentials::DuckLake { pg_password, s3 })
        }
        other => Err(format!("a {other} source takes no credentials")),
    }
}

/// Validate mapping-selected destinations before accepting online secrets.
/// Loopback is the local development default. An explicit list replaces it.
pub fn check_endpoints(source: &crate::mapping::SourceSpec, allowed: &str) -> Result<(), String> {
    use crate::mapping::{is_loopback, unity_host, SourceSpec};
    let check = |host: &str, port: u16| {
        let name = format!("{host}:{port}");
        if (allowed.trim().is_empty() && is_loopback(host))
            || allowed
                .split(',')
                .any(|entry| entry.trim().eq_ignore_ascii_case(&name))
        {
            Ok(())
        } else {
            Err("destination is outside BRAINWIRE_CREDENTIAL_ENDPOINTS".to_owned())
        }
    };
    let address = |host: &str, default: u16| match host.rsplit_once(':') {
        Some((name, port)) => check(
            name,
            port.parse()
                .map_err(|_| "invalid credential endpoint port")?,
        ),
        None => check(host, default),
    };
    match source {
        SourceSpec::Redshift { host, port, .. } => return check(host, *port),
        SourceSpec::Unity { host, .. } => {
            let (scheme, h) = unity_host(host).map_err(|e| e.to_string())?;
            address(h, if scheme == "http" { 80 } else { 443 })?;
        }
        SourceSpec::Databricks { host, .. } => address(host, 443)?,
        SourceSpec::DuckLake { catalog, .. } => {
            let catalog = catalog.strip_prefix("ducklake:").unwrap_or(catalog);
            if let Some(pg) = catalog.strip_prefix("postgres:") {
                // Restrict online secrets to a single, unambiguous libpq host.
                let bad="use a single PostgreSQL host and simple key=value options for online credentials";
                let mut fields = BTreeMap::new();
                for item in pg.split_ascii_whitespace() {
                    let (key, value) = item.split_once('=').ok_or(bad)?;
                    if !matches!(
                        key,
                        "host" | "port" | "user" | "dbname" | "sslmode" | "connect_timeout"
                    ) || value.is_empty()
                        || !value
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
                        || fields.insert(key, value).is_some()
                    {
                        return Err(bad.into());
                    }
                }
                check(
                    fields.get("host").ok_or(bad)?,
                    fields
                        .get("port")
                        .unwrap_or(&"5432")
                        .parse()
                        .map_err(|_| bad)?,
                )?;
            }
        }
        _ => {}
    }
    if let SourceSpec::Unity { s3: Some(s), .. }
    | SourceSpec::Files { s3: Some(s), .. }
    | SourceSpec::DuckLake { s3: Some(s), .. } = source
    {
        if let Some(endpoint) = &s.endpoint {
            address(endpoint, if s.use_ssl == Some(false) { 80 } else { 443 })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_login_or_a_connection_is_about_the_credentials() {
        for e in [
            "warehouse: redshift rejected the login (password authentication failed for user \"a\")",
            "warehouse: databricks rejected the credentials (HTTP 403): no",
            "source error: redshift: error connecting to server",
            "source error: HTTP GET error on 's3://b/k' (HTTP 403)",
        ] {
            assert!(refused(e), "{e}");
        }
        for e in [
            "mapping error: table \"connections\" has duplicate values in key (id)",
            "source error: redshift: permission denied for relation credentials (42501)",
            "source error: databricks statement FAILED: TABLE_OR_VIEW_NOT_FOUND",
        ] {
            assert!(!refused(e), "{e}");
        }
    }

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn each_kind_takes_its_own_shape_and_never_prints_a_value() {
        let c = parse("redshift", &map(&[("user", "u"), ("password", "s3cret")])).unwrap();
        assert_eq!(format!("{c:?}"), "Credentials(***)");
        assert!(matches!(
            parse("unity", &map(&[("token", "t")])),
            Ok(Credentials::DatabricksToken(_))
        ));
        assert!(parse("databricks", &map(&[("token", "t"), ("client_id", "c")])).is_err());
        let e = parse("redshift", &map(&[("pasword", "s3cret")])).unwrap_err();
        assert!(e.contains("pasword") && !e.contains("s3cret"), "{e}");
        assert!(parse("fabric", &map(&[("tenant_id", "t"), ("client_id", "c")])).is_err());
        assert!(parse("ducklake", &map(&[("s3_access_key_id", "k")])).is_err());
        assert!(parse("ducklake", &map(&[("pg_password", "p")])).is_ok());
        assert!(parse("duckdb", &map(&[])).is_err());
    }
}

#[cfg(test)]
mod endpoint_tests {
    use super::*;
    use crate::mapping::SourceSpec;

    #[test]
    fn online_secrets_require_exact_destinations() {
        let source = |host: &str| SourceSpec::Redshift {
            host: host.into(),
            port: 5439,
            database: "db".into(),
            user: "reader".into(),
            tables: Default::default(),
        };
        assert!(check_endpoints(&source("db.example"), "db.example:5439").is_ok());
        assert!(check_endpoints(&source("db.example"), "db.example:443").is_err());
        assert!(check_endpoints(&source("db.example.invalid"), "db.example:5439").is_err());
        let lake = |catalog: &str| SourceSpec::DuckLake {
            catalog: catalog.into(),
            data_path: None,
            snapshot: crate::mapping::SnapshotSpec::Latest,
            s3: None,
        };
        for extra in [
            " host=other",
            " hostaddr=192.0.2.1",
            " service=other",
            " port=2 port=5432",
        ] {
            assert!(check_endpoints(
                &lake(&format!("postgres:host=db.example{extra}")),
                "db.example:5432"
            )
            .is_err());
        }
        assert!(check_endpoints(
            &lake("postgres:host=db.example dbname=test"),
            "db.example:5432"
        )
        .is_ok());
        let files = SourceSpec::Files {
            tables: Default::default(),
            region: None,
            s3: Some(crate::mapping::S3Spec {
                endpoint: Some("objects.example:9000".into()),
                ..Default::default()
            }),
        };
        assert!(check_endpoints(&files, "").is_err());
        assert!(check_endpoints(&files, "objects.example:9000").is_ok());
    }
}
