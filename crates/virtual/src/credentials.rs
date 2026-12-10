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

#[cfg(test)]
mod tests {
    use super::*;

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
