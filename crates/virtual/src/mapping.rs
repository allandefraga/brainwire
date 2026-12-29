//! Mapping of relational tables onto a read-only virtual graph.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use brainwire_core::acl::{canonical_table, ElementTables, NodeAcl, ReadVisibility, TableScope};
use brainwire_core::value::Value;
use serde::{Deserialize, Serialize};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct MappingError(pub String);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VirtualMapping {
    pub version: String,
    pub source: SourceSpec,
    #[serde(default)]
    pub governed: bool,
    /// Keep a local sorted copy of the mapped tables for traversals (docs §13).
    #[serde(default, skip_serializing_if = "is_false")]
    pub cache: bool,
    pub nodes: Vec<VertexTable>,
    #[serde(default)]
    pub edges: Vec<EdgeTable>,
    /// Set online (`dbms.vgraph.setCredentials`), in memory only: never serialized.
    #[serde(skip)]
    pub credentials: Option<crate::credentials::Credentials>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum SourceSpec {
    #[serde(rename = "duckdb")]
    DuckDb { path: PathBuf },
    #[serde(rename = "ducklake")]
    DuckLake {
        catalog: String,
        #[serde(default)]
        data_path: Option<String>,
        #[serde(default = "latest")]
        snapshot: SnapshotSpec,
        /// Object-storage settings when `data_path` is an `s3://` URL.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        s3: Option<S3Spec>,
    },
    /// Parquet and Delta tables read in place, locally or from object storage.
    #[serde(rename = "files")]
    Files {
        tables: BTreeMap<String, FileTable>,
        #[serde(default)]
        region: Option<String>,
        /// An S3-compatible endpoint (MinIO, R2, Ceph) for the `s3://` tables.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        s3: Option<S3Spec>,
    },
    /// Amazon Redshift read live over the PostgreSQL protocol (docs/warehouse-sources.md).
    /// The password comes from `PGPASSWORD` or `~/.pgpass`, never from here.
    #[serde(rename = "redshift")]
    Redshift {
        host: String,
        #[serde(default = "redshift_port")]
        port: u16,
        database: String,
        user: String,
        /// Logical name -> `table`, `schema.table` or `database.schema.table`.
        tables: BTreeMap<String, String>,
    },
    /// Databricks SQL read live through the Statement Execution API. The token comes from
    /// `DATABRICKS_TOKEN` (or OAuth M2M client variables), never from here.
    #[serde(rename = "databricks")]
    Databricks {
        /// The workspace host (`adb-1234.5.azuredatabricks.net`), no scheme or path.
        host: String,
        warehouse_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catalog: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<String>,
        tables: BTreeMap<String, String>,
    },
    /// Databricks without a SQL warehouse: Unity Catalog vends each table's storage location
    /// and temporary credentials, and the Delta table is read in place, as a `files` table.
    #[serde(rename = "unity")]
    Unity {
        /// The workspace, `host` or `https://host` (plain `http://` only for a loopback host).
        host: String,
        catalog: String,
        /// The default schema of one-part names; without it every table is `schema.table`
        /// (or `catalog.schema.table`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<String>,
        /// Logical name -> `table`, `schema.table` or `catalog.schema.table`.
        tables: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        /// An S3-compatible endpoint for the vended locations (a test stand-in).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        s3: Option<S3Spec>,
    },
    /// Microsoft Fabric OneLake: the Delta tables of a lakehouse or warehouse, read in place.
    #[serde(rename = "fabric")]
    Fabric {
        workspace: String,
        item: String,
        /// Logical name -> `table` or `schema.table`.
        tables: BTreeMap<String, String>,
    },
}

fn redshift_port() -> u16 {
    5439
}

fn latest() -> SnapshotSpec {
    SnapshotSpec::Latest
}

/// A Unity workspace as `(scheme, host)`: `host`, `https://host` or, for a loopback host only,
/// `http://host`; no path or user info.
pub fn unity_host(host: &str) -> Result<(&'static str, &str), MappingError> {
    let h = host.trim_end_matches('/');
    let (scheme, bare) = if let Some(rest) = h.strip_prefix("https://") {
        ("https", rest)
    } else if let Some(rest) = h.strip_prefix("http://") {
        ("http", rest)
    } else {
        ("https", h)
    };
    check_host("unity host", bare, true)?;
    if scheme == "http" && !is_loopback(bare) {
        return err(format!(
            "unity host \"{host}\": plain http only for a loopback host; use https"
        ));
    }
    Ok((if is_loopback(bare) { "http" } else { scheme }, bare))
}

/// `localhost` or a literal loopback address (`127.x.x.x`, `::1`), with or without a port: the
/// only hosts read without TLS.
pub fn is_loopback(host: &str) -> bool {
    // A literal address or `localhost` only: a DNS name such as `127.example` resolves anywhere.
    let h = match host.rsplit_once(':') {
        Some((h, port)) if !h.contains(':') && port.chars().all(|c| c.is_ascii_digit()) => h,
        _ => host,
    };
    let h = h.trim_start_matches('[').trim_end_matches(']');
    h.eq_ignore_ascii_case("localhost")
        || h.parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

impl SourceSpec {
    /// The tables of a warehouse source (`redshift`, `databricks`), by logical name.
    pub fn warehouse_tables(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            Self::Redshift { tables, .. } | Self::Databricks { tables, .. } => Some(tables),
            _ => None,
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::DuckDb { .. } => "duckdb",
            Self::DuckLake { .. } => "ducklake",
            Self::Files { .. } => "files",
            Self::Redshift { .. } => "redshift",
            Self::Databricks { .. } => "databricks",
            Self::Unity { .. } => "unity",
            Self::Fabric { .. } => "fabric",
        }
    }

    /// Whether the source cannot be read without secrets (in memory, or the server's
    /// environment for the kinds that have a fallback).
    pub fn needs_credentials(&self) -> bool {
        match self {
            Self::Redshift { .. } | Self::Databricks { .. } | Self::Unity { .. } => true,
            Self::Fabric { .. } => true,
            Self::DuckLake {
                catalog, data_path, ..
            } => {
                catalog
                    .strip_prefix("ducklake:")
                    .unwrap_or(catalog)
                    .starts_with("postgres:")
                    || data_path.as_deref().is_some_and(is_s3)
            }
            Self::DuckDb { .. } | Self::Files { .. } => false,
        }
    }

    /// The tables of a `unity` or `fabric` source, by logical name.
    pub fn vended_tables(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            Self::Unity { tables, .. } | Self::Fabric { tables, .. } => Some(tables),
            _ => None,
        }
    }
}

/// A host name, optionally with `:port` (`allow_port`): no scheme, path, user info or spaces.
fn check_host(what: &str, host: &str, allow_port: bool) -> Result<(), MappingError> {
    let (name, port) = match host.rsplit_once(':') {
        Some((h, p)) if allow_port => (h, Some(p)),
        _ => (host, None),
    };
    let name_ok = !name.is_empty()
        && name.len() <= 253
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-');
    let port_ok = port.is_none_or(|p| p.parse::<u16>().is_ok_and(|n| n > 0));
    if name_ok && port_ok {
        return Ok(());
    }
    let form = if allow_port {
        "`host` or `host:port`"
    } else {
        "a host name"
    };
    err(format!(
        "{what} \"{host}\" must be {form}, with no scheme, path or user info"
    ))
}

fn check_warehouse(spec: &SourceSpec, cache: bool) -> Result<(), MappingError> {
    let (kind, tables) = match spec {
        SourceSpec::Redshift {
            host,
            database,
            user,
            tables,
            ..
        } => {
            check_host("redshift host", host, false)?;
            for (what, v) in [("database", database), ("user", user)] {
                if v.is_empty() || v.len() > 128 || v.chars().any(|c| c.is_control() || c == '\'') {
                    return err(format!("redshift {what} \"{v}\" is not a valid name"));
                }
                check_catalog(v).map_err(|_| {
                    MappingError(format!(
                        "redshift {what} must not contain a password; set PGPASSWORD or use a \
                         .pgpass file"
                    ))
                })?;
            }
            ("redshift", tables)
        }
        SourceSpec::Databricks {
            host,
            warehouse_id,
            catalog,
            schema,
            tables,
        } => {
            check_host("databricks host", host, true)?;
            if warehouse_id.is_empty()
                || warehouse_id.len() > 64
                || !warehouse_id.chars().all(|c| c.is_ascii_alphanumeric())
            {
                return err(format!(
                    "databricks warehouse_id \"{warehouse_id}\" must be letters and digits"
                ));
            }
            for v in [catalog, schema].into_iter().flatten() {
                ident("databricks catalog or schema", v)?;
            }
            ("databricks", tables)
        }
        SourceSpec::Unity {
            host,
            catalog,
            schema,
            tables,
            region,
            s3,
        } => {
            unity_host(host)?;
            for v in std::iter::once(catalog).chain(schema) {
                ident("unity catalog or schema", v)?;
            }
            if schema.is_none() {
                if let Some((name, t)) = tables.iter().find(|(_, t)| !t.contains('.')) {
                    return err(format!(
                        "unity table {name:?} is {t:?}: without a source `schema` each table \
                         is `schema.table`"
                    ));
                }
            }
            if let Some(r) = region {
                if r.is_empty() || !r.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                    return err(format!("unity region \"{r}\" is not a region name"));
                }
            }
            if let Some(s3) = s3 {
                s3.validate()?;
            }
            ("unity", tables)
        }
        SourceSpec::Fabric {
            workspace,
            item,
            tables,
        } => {
            // A name or an id; OneLake paths take them as they are, so nothing that a URL
            // would need to escape.
            for (what, v) in [("workspace", workspace), ("item", item)] {
                if v.is_empty()
                    || v.len() > 256
                    || !v
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
                {
                    return err(format!(
                        "fabric {what} \"{v}\" must be letters, digits, '_', '-' or '.' (use its id \
                         when its name has other characters)"
                    ));
                }
            }
            if tables.values().any(|t| t.split('.').count() > 2) {
                return err("fabric tables are `table` or `schema.table`".into());
            }
            ("fabric", tables)
        }
        _ => return Ok(()),
    };
    // `unity` and `fabric` read Delta files in place, as a `files` source: their cache is
    // keyed by each table's pinned Delta version.
    if cache
        && matches!(
            spec,
            SourceSpec::Redshift { .. } | SourceSpec::Databricks { .. }
        )
    {
        return err(format!(
            "\"cache\": true is not supported on a {kind} source: it would copy whole tables \
             through the warehouse; export them (UNLOAD, Delta files) and map a files source"
        ));
    }
    if tables.is_empty() || tables.len() > 1000 {
        return err(format!("{kind} source needs between 1 and 1000 tables"));
    }
    for (name, remote) in tables {
        if name.len() > 64 || !is_ident(name) {
            return err(format!(
                "{kind} table \"{name}\" must be a plain identifier of at most 64 bytes"
            ));
        }
        if remote.split('.').count() > 3 || !remote.split('.').all(is_ident) {
            return err(format!(
                "{kind} table \"{name}\": \"{remote}\" must be `table`, `schema.table` or \
                 `catalog.schema.table`"
            ));
        }
    }
    Ok(())
}

/// Where S3 requests go. Credentials are never here: they come from the host's credential
/// chain (environment, profile, instance role).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Spec {
    /// `host` or `host:port`, no scheme, path or user info. Default: AWS.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// `path` (`host/bucket/key`) or `vhost` (`bucket.host/key`). Default: `vhost`.
    #[serde(default)]
    pub url_style: Option<UrlStyle>,
    /// Default: `true`.
    #[serde(default)]
    pub use_ssl: Option<bool>,
    /// Overrides the source's `region`.
    #[serde(default)]
    pub region: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UrlStyle {
    Path,
    Vhost,
}

impl S3Spec {
    fn validate(&self) -> Result<(), MappingError> {
        if let Some(e) = &self.endpoint {
            let (host, port) = e
                .rsplit_once(':')
                .map_or((e.as_str(), None), |(h, p)| (h, Some(p)));
            let host_ok = !host.is_empty()
                && host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-');
            let port_ok = port.is_none_or(|p| {
                !p.is_empty() && p.len() <= 5 && p.chars().all(|c| c.is_ascii_digit())
            });
            if !host_ok || !port_ok {
                return err(format!(
                    "s3.endpoint \"{e}\" must be `host` or `host:port`, with no scheme, path or user info"
                ));
            }
        }
        Ok(())
    }
}

/// Whether a path or URL is on S3.
pub fn is_s3(path: &str) -> bool {
    matches!(url_scheme(path), Some("s3" | "s3a"))
}

/// `%XX` escapes decoded (invalid ones kept), so `%70assword` reads as `password`.
pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = |c: u8| (c as char).to_digit(16);
        match (
            b[i],
            b.get(i + 1).and_then(|c| hex(*c)),
            b.get(i + 2).and_then(|c| hex(*c)),
        ) {
            (b'%', Some(h), Some(l)) => {
                out.push((h * 16 + l) as u8);
                i += 3;
            }
            (c, ..) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A DuckLake catalog string must not carry a password: the mapping is stored and shown.
/// Refused: a `password` keyword at a token boundary followed by `=` (spaces or tabs around
/// it allowed, any case, also percent-encoded), and `user:password@` in a URI's user info.
fn check_catalog(catalog: &str) -> Result<(), MappingError> {
    let text = percent_decode(catalog).to_ascii_lowercase();
    let boundary = |c: char| c.is_whitespace() || matches!(c, '?' | '&' | ';' | ':' | '\'' | '"');
    let keyword = text.match_indices("password").any(|(i, _)| {
        let before = text[..i].chars().next_back();
        let after = text[i + "password".len()..].trim_start();
        before.is_none_or(boundary) && after.starts_with('=')
    });
    let userinfo = text.split_once("://").is_some_and(|(_, rest)| {
        let authority = rest.split(['/', '?']).next().unwrap_or("");
        authority
            .rsplit_once('@')
            .is_some_and(|(u, _)| u.contains(':'))
    });
    if keyword || userinfo {
        return err(
            "ducklake catalog must not contain a password; set PGPASSWORD or use a .pgpass file"
                .into(),
        );
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileTable {
    pub format: FileFormat,
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileFormat {
    Parquet,
    Delta,
}

/// URL schemes a `files` path may use.
const FILE_SCHEMES: [&str; 8] = ["s3", "s3a", "gs", "gcs", "az", "azure", "abfss", "https"];

/// The scheme of a remote path; `None` for a local one.
pub fn url_scheme(path: &str) -> Option<&str> {
    path.split_once("://").map(|(s, _)| s)
}

fn has_glob(path: &str) -> bool {
    path.contains(['*', '?', '['])
}

/// A path read as a prefix (a Delta table, a Parquet directory) is listed with a glob, so a
/// glob character in it would silently match nothing.
pub fn check_prefix(name: &str, path: &str) -> Result<(), MappingError> {
    if path.contains(['*', '?', '[', ']']) {
        return err(format!(
            "table \"{name}\": a Delta table or Parquet directory path cannot contain * ? [ ]"
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotSpec {
    Latest,
    Version(u64),
    /// The snapshot in force at an instant: microseconds since the epoch, UTC.
    Time(i64),
}

impl SnapshotSpec {
    /// `latest`, or an ISO-8601 date (its midnight, UTC) or date-time (UTC unless it has a zone).
    pub fn from_text(text: &str) -> Result<Self, String> {
        let t = text.trim();
        if t == "latest" {
            return Ok(Self::Latest);
        }
        // `YYYY-…` only: digits alone would read as a date or as a version.
        (t.is_ascii() && t.as_bytes().get(4) == Some(&b'-'))
            .then(|| crate::instant::iso_micros(t))
            .flatten()
            .and_then(|us| i64::try_from(us).ok())
            .map(Self::Time)
            .ok_or_else(|| {
                format!(
                    "a snapshot is a version number, \"latest\", or a date such as \
                     \"2026-12-01\" or \"2026-12-01T09:00:00-03:00\"; got {text:?}"
                )
            })
    }

    /// As a query value: an integer version, or [`Self::from_text`].
    pub fn from_value(v: &brainwire_core::value::Value) -> Result<Self, String> {
        use brainwire_core::value::Value;
        match v {
            Value::Int(n) => u64::try_from(*n)
                .map(Self::Version)
                .map_err(|_| format!("a snapshot version is not negative; got {n}")),
            Value::Str(s) => Self::from_text(s),
            _ => Err("a snapshot is a version number or a date as text".into()),
        }
    }
}

impl Serialize for SnapshotSpec {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Latest => s.serialize_str("latest"),
            Self::Version(v) => s.serialize_u64(*v),
            Self::Time(us) => {
                s.serialize_str(&crate::instant::from_micros((*us).into()).ok_or_else(|| {
                    serde::ser::Error::custom("snapshot date outside years 1 to 9999")
                })?)
            }
        }
    }
}

impl<'de> Deserialize<'de> for SnapshotSpec {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Word(String),
            Version(u64),
        }
        match Raw::deserialize(d)? {
            Raw::Version(v) => Ok(Self::Version(v)),
            Raw::Word(w) => Self::from_text(&w).map_err(serde::de::Error::custom),
        }
    }
}

/// `properties` maps property name to column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VertexTable {
    pub label: String,
    pub table: String,
    pub key: Vec<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub acl: Option<AclColumns>,
}

/// A node table's ACL. Each field but `document_id` is a column of the table or a constant,
/// the same value for every row (`{"const": [...]}`, docs/virtual-graphs.md section 6).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AclColumns {
    pub allow: AclField<Vec<String>>,
    #[serde(default)]
    pub deny: Option<AclField<Vec<String>>>,
    #[serde(default)]
    pub connector_ids: Option<AclField<Vec<String>>>,
    #[serde(default)]
    pub source_table: Option<AclField<String>>,
    #[serde(default)]
    pub sources: Option<AclField<Vec<String>>>,
    #[serde(default)]
    pub document_id: Option<String>,
}

/// One ACL field: a column name, or `{"const": value}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged, expecting = "a column name or {\"const\": value}")]
pub enum AclField<T> {
    Column(String),
    Const(AclConst<T>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AclConst<T> {
    #[serde(rename = "const")]
    pub value: T,
}

impl<T> AclField<T> {
    pub fn column(&self) -> Option<&String> {
        match self {
            Self::Column(c) => Some(c),
            Self::Const(_) => None,
        }
    }

    fn constant(&self) -> Option<&T> {
        match self {
            Self::Column(_) => None,
            Self::Const(c) => Some(&c.value),
        }
    }
}

fn column_of<T>(f: &Option<AclField<T>>) -> Option<&String> {
    f.as_ref().and_then(AclField::column)
}

fn list_of(f: &Option<AclField<Vec<String>>>) -> Option<Value> {
    let l = f.as_ref()?.constant()?;
    Some(Value::List(l.iter().cloned().map(Value::Str).collect()))
}

impl AclColumns {
    /// The columns of the five `NodeAcl` fields (`allow, deny, connector_ids, source_table,
    /// sources`); `None` where the field is absent or a constant.
    pub fn node_columns(&self) -> [Option<&String>; 5] {
        [
            self.allow.column(),
            column_of(&self.deny),
            column_of(&self.connector_ids),
            column_of(&self.source_table),
            column_of(&self.sources),
        ]
    }

    /// Every column the ACL reads: the `NodeAcl` ones, then `document_id`.
    pub fn columns(&self) -> impl Iterator<Item = &String> {
        self.node_columns()
            .into_iter()
            .chain([self.document_id.as_ref()])
            .flatten()
    }

    /// The list columns (`allow, deny, connector_ids, sources`).
    pub fn list_columns(&self) -> impl Iterator<Item = &String> {
        let [a, d, c, _, s] = self.node_columns();
        [a, d, c, s].into_iter().flatten()
    }

    /// The constant fields as the values a row would hold, in `node_columns` order (a list, or
    /// the `source_table` text); `None` where the field is a column or absent.
    pub fn constants(&self) -> [Option<Value>; 5] {
        let text = self.source_table.as_ref().and_then(AclField::constant);
        [
            list_of(&Some(self.allow.clone())),
            list_of(&self.deny),
            list_of(&self.connector_ids),
            text.map(|t| Value::Str(t.clone())),
            list_of(&self.sources),
        ]
    }

    /// The ACL of every row when no field reads a column: one decision per table.
    pub fn constant(&self) -> Option<NodeAcl> {
        if self.columns().next().is_some() {
            return None;
        }
        Some(self.const_acl())
    }

    /// The constant fields as a `NodeAcl` (an absent or column field is empty).
    fn const_acl(&self) -> NodeAcl {
        let list = |f: &Option<AclField<Vec<String>>>| {
            f.as_ref()
                .and_then(AclField::constant)
                .cloned()
                .unwrap_or_default()
        };
        NodeAcl {
            allow: list(&Some(self.allow.clone())),
            deny: list(&self.deny),
            connector_ids: list(&self.connector_ids),
            source_table: self
                .source_table
                .as_ref()
                .and_then(AclField::constant)
                .cloned(),
            sources: list(&self.sources),
        }
    }
}

/// A hybrid link's computed property, written in an edge table's `properties` as a column
/// name no table has (mapping identifiers have no `:`): a constant, or a column read as
/// `datetime_utc` text ([`crate::instant`]).
pub enum Computed<'a> {
    Const(serde_json::Value),
    Utc(&'a str),
}

const CONST_COLUMN: &str = "bw:const:";
const UTC_COLUMN: &str = "bw:utc:";

/// The mapped column of a link constant.
pub fn const_column(v: &serde_json::Value) -> String {
    format!("{CONST_COLUMN}{v}")
}

/// The mapped column of a link's `datetime_utc` property over `column`.
pub fn utc_column(column: &str) -> String {
    format!("{UTC_COLUMN}{column}")
}

/// What a mapped column computes; `None` for a plain column.
pub fn computed(c: &str) -> Option<Computed<'_>> {
    if let Some(v) = c.strip_prefix(CONST_COLUMN) {
        return serde_json::from_str(v).ok().map(Computed::Const);
    }
    c.strip_prefix(UTC_COLUMN).map(Computed::Utc)
}

/// The table column a mapped column reads: none for a constant.
pub fn source_column(c: &str) -> Option<&str> {
    match computed(c) {
        Some(Computed::Const(_)) => None,
        Some(Computed::Utc(c)) => Some(c),
        None => Some(c),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeTable {
    #[serde(rename = "type")]
    pub rel_type: String,
    pub table: String,
    pub key: Vec<String>,
    pub source: Endpoint,
    pub target: Endpoint,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    /// The source tables these relationships come from, judged by a reader's table axis like a
    /// node's `sources` (any table readable). Absent: the relationship follows its endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub label: String,
    pub columns: Vec<String>,
}

impl SourceSpec {
    /// File paths resolved against `base` and canonicalised, so a stored definition does not
    /// depend on the directory it was created in. Connection strings (`postgres:…`) and URLs
    /// (`s3://…`) are left as they are.
    pub fn resolve_paths(&self, base: &Path) -> Result<Self, MappingError> {
        let file = |p: &Path| {
            std::fs::canonicalize(base.join(p))
                .map_err(|e| MappingError(format!("cannot resolve {}: {e}", p.display())))
        };
        let text = |p: &str| file(Path::new(p)).map(|p| p.display().to_string());
        Ok(match self {
            Self::DuckDb { path } => Self::DuckDb { path: file(path)? },
            Self::DuckLake {
                catalog,
                data_path,
                snapshot,
                s3,
            } => {
                let (lake, rest) = match catalog.strip_prefix("ducklake:") {
                    Some(rest) => ("ducklake:", rest),
                    None => ("", catalog.as_str()),
                };
                let catalog = match rest.split_once(':') {
                    Some(("sqlite", path)) => format!("{lake}sqlite:{}", text(path)?),
                    // Another backend's connection string.
                    Some((scheme, _)) if scheme.len() > 1 => catalog.clone(),
                    // A DuckDB catalog file.
                    _ => format!("{lake}{}", text(rest)?),
                };
                let data_path = match data_path {
                    Some(d) if !d.contains("://") => Some(text(d)?),
                    other => other.clone(),
                };
                Self::DuckLake {
                    catalog,
                    data_path,
                    snapshot: *snapshot,
                    s3: s3.clone(),
                }
            }
            Self::Files { tables, region, s3 } => {
                let mut out = BTreeMap::new();
                for (name, t) in tables {
                    let path = if url_scheme(&t.path).is_some() {
                        t.path.clone()
                    } else if has_glob(&t.path) {
                        // Resolve the directory before the first glob character.
                        let at = t.path.find(['*', '?', '[']).unwrap_or(0);
                        let (dir, rest) = match t.path[..at].rfind('/') {
                            Some(i) => t.path.split_at(i + 1),
                            None => ("", t.path.as_str()),
                        };
                        let dir = if dir.is_empty() { "." } else { dir };
                        format!("{}/{rest}", text(dir)?)
                    } else {
                        text(&t.path)?
                    };
                    out.insert(
                        name.clone(),
                        FileTable {
                            format: t.format,
                            path,
                        },
                    );
                }
                Self::Files {
                    tables: out,
                    region: region.clone(),
                    s3: s3.clone(),
                }
            }
            Self::Redshift { .. }
            | Self::Databricks { .. }
            | Self::Unity { .. }
            | Self::Fabric { .. } => self.clone(),
        })
    }
}

fn is_false(b: &bool) -> bool {
    !b
}

fn err<T>(msg: String) -> Result<T, MappingError> {
    Err(MappingError(msg))
}

pub(crate) fn is_ident(s: &str) -> bool {
    let mut c = s.chars();
    matches!(c.next(), Some(f) if f.is_ascii_alphabetic() || f == '_')
        && c.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn ident(what: &str, s: &str) -> Result<(), MappingError> {
    if is_ident(s) {
        Ok(())
    } else {
        err(format!("{what} \"{s}\" is not a valid identifier"))
    }
}

/// `database.schema.table` names a table in one file of a directory source.
fn table_name(s: &str) -> Result<(), MappingError> {
    if s.split('.').count() <= 3 && s.split('.').all(is_ident) {
        Ok(())
    } else {
        err(format!(
            "table \"{s}\" must be `table`, `schema.table` or `database.schema.table`"
        ))
    }
}

fn check_properties(owner: &str, props: &BTreeMap<String, String>) -> Result<(), MappingError> {
    for (name, col) in props {
        ident("property name", name)?;
        if name == "entity_id" || name.starts_with("acl_") {
            return err(format!("{owner}: property name \"{name}\" is reserved"));
        }
        ident("column", col)?;
    }
    Ok(())
}

fn check_columns(cols: &[String]) -> Result<(), MappingError> {
    cols.iter().try_for_each(|c| ident("column", c))
}

impl VirtualMapping {
    /// `policy` with its `denied_tables` and `property_scope` settled for this mapping, as the
    /// SQL judges neither: the denied tables join the table axis, and the property rules go once
    /// they hide nothing of any element the reader may see. That takes elements that name their
    /// tables (a constant `sources`), so that one answer holds for every row. `None` where the
    /// two could differ from a stored graph's answer: the caller refuses the reader.
    pub fn settled(&self, policy: &ReadVisibility) -> Option<ReadVisibility> {
        let mut out = policy.clone();
        out.property_scope = None;
        let denied = std::mem::take(&mut out.denied_tables);
        if !denied.is_empty() {
            let scope = out.table_scope.take().filter(TableScope::engaged);
            let mut scope = scope.unwrap_or_default();
            if scope.allow {
                let denied: BTreeSet<String> = denied.iter().map(|t| canonical_table(t)).collect();
                scope
                    .names
                    .retain(|t| !denied.contains(&canonical_table(t)));
            } else {
                scope.names.extend(denied.iter().cloned());
            }
            out.table_scope = Some(scope);
        }
        let rules = policy.property_rules();
        let settles = |tables: Option<&[String]>, names: Vec<&String>| {
            let rule = |name: &str| rules.and_then(|r| r.rule(name));
            if denied.is_empty() && names.iter().all(|p| rule(p).is_none()) {
                return true;
            }
            let Some(tables) = tables else {
                return false;
            };
            let reads = policy.reads_tables(tables);
            if out.reads_tables(tables) != reads {
                return false;
            }
            let wrote = ElementTables::new(tables);
            // A property is written by the element's own tables: they stand for the writer it
            // would record, unless it maps a column of that name.
            let by_readable = |writer: &String| {
                !names.contains(&writer) && tables.iter().all(|t| policy.reads_writer(Some(t)))
            };
            !reads
                || names
                    .iter()
                    .filter_map(|p| rule(p))
                    .all(|r| !r.hidden_by(&wrote) && r.writer.as_ref().is_none_or(by_readable))
        };
        let nodes = self.nodes.iter().all(|n| {
            // An undeclared key column is a property as well.
            let names = n.properties.keys().chain(&n.key).collect();
            match n.acl.as_ref().and_then(|a| a.sources.as_ref()) {
                Some(AclField::Column(_)) => settles(None, names),
                Some(AclField::Const(c)) => settles(Some(&c.value), names),
                None => settles(Some(&[]), names),
            }
        });
        let edges = self.edges.iter().all(|e| {
            let names = e.properties.keys().chain(&e.key).collect();
            settles(e.sources.as_deref(), names)
        });
        (nodes && edges).then_some(out)
    }

    pub fn from_json(text: &str) -> Result<Self, MappingError> {
        let m: Self = serde_json::from_str(text).map_err(|e| MappingError(e.to_string()))?;
        m.validate()?;
        Ok(m)
    }

    pub fn validate(&self) -> Result<(), MappingError> {
        check_warehouse(&self.source, self.cache)?;
        if let Some(tables) = self
            .source
            .warehouse_tables()
            .or(self.source.vended_tables())
        {
            let used = self
                .nodes
                .iter()
                .map(|n| &n.table)
                .chain(self.edges.iter().map(|e| &e.table));
            for t in used {
                if !tables.contains_key(t) {
                    return err(format!("table \"{t}\" is not declared in source.tables"));
                }
            }
        }
        if let SourceSpec::DuckLake {
            catalog,
            data_path,
            s3,
            ..
        } = &self.source
        {
            check_catalog(catalog)?;
            if let Some(s3) = s3 {
                s3.validate()?;
                if !data_path.as_deref().is_some_and(is_s3) {
                    return err("ducklake \"s3\" settings need an s3:// data_path".into());
                }
            }
        }
        if let SourceSpec::Files { tables, s3, .. } = &self.source {
            if let Some(s3) = s3 {
                s3.validate()?;
                if !tables.values().any(|t| is_s3(&t.path)) {
                    return err("files \"s3\" settings need at least one s3:// table".into());
                }
            }
            if tables.is_empty() || tables.len() > 1000 {
                return err("files source needs between 1 and 1000 tables".into());
            }
            for (name, t) in tables {
                if name.len() > 64 || !is_ident(name) {
                    return err(format!(
                        "files table \"{name}\" must be a plain identifier of at most 64 bytes"
                    ));
                }
                if let Some(s) = url_scheme(&t.path) {
                    if !FILE_SCHEMES.contains(&s) {
                        return err(format!(
                            "files table \"{name}\": unsupported path scheme \"{s}\"; use one of {}",
                            FILE_SCHEMES.join(", ")
                        ));
                    }
                }
                let https = url_scheme(&t.path) == Some("https");
                if https
                    && (t.format != FileFormat::Parquet
                        || t.path.ends_with('/')
                        || has_glob(&t.path))
                {
                    return err(format!(
                        "table \"{name}\": https paths must name one Parquet file"
                    ));
                }
                if https && self.cache {
                    return err(format!(
                        "table \"{name}\": \"cache\": true needs each file's size and \
                         modification time to notice a change, and an https server need not \
                         send them; turn the cache off or read the file from object storage"
                    ));
                }
                if t.format == FileFormat::Delta || t.path.ends_with('/') {
                    check_prefix(name, &t.path)?;
                }
            }
            let used = self
                .nodes
                .iter()
                .map(|n| &n.table)
                .chain(self.edges.iter().map(|e| &e.table));
            for t in used {
                if !tables.contains_key(t) {
                    return err(format!("table \"{t}\" is not declared in source.tables"));
                }
            }
        }
        let mut labels = BTreeSet::new();
        let mut tables = BTreeSet::new();
        for n in &self.nodes {
            ident("label", &n.label)?;
            table_name(&n.table)?;
            if !labels.insert(&n.label) {
                return err(format!("label \"{}\" is declared twice", n.label));
            }
            if !tables.insert(&n.table) {
                return err(format!(
                    "table \"{}\" carries more than one label; one label per vertex table",
                    n.table
                ));
            }
            if n.key.is_empty() {
                return err(format!("{}: key must not be empty", n.label));
            }
            check_columns(&n.key)?;
            check_properties(&n.label, &n.properties)?;
            match (&n.acl, self.governed) {
                (None, true) => {
                    return err(format!(
                        "graph is governed but {} declares no acl columns",
                        n.label
                    ))
                }
                // Restricted readers see nothing of an ungoverned graph; columns that would never
                // be read are a mistake, not a policy.
                (Some(_), false) => {
                    let label = &n.label;
                    return err(format!(
                        "{label} declares acl columns but the graph is not governed"
                    ));
                }
                (Some(a), true) => {
                    a.columns().try_for_each(|c| ident("column", c))?;
                    a.const_acl()
                        .validate()
                        .map_err(|e| MappingError(format!("{}: acl constants: {e}", n.label)))?;
                }
                (None, false) => {}
            }
        }
        let mut types = BTreeSet::new();
        for e in &self.edges {
            ident("type", &e.rel_type)?;
            table_name(&e.table)?;
            if !types.insert(&e.rel_type) {
                return err(format!(
                    "relationship type \"{}\" is declared twice",
                    e.rel_type
                ));
            }
            if e.key.is_empty() {
                return err(format!("{}: key must not be empty", e.rel_type));
            }
            check_columns(&e.key)?;
            check_properties(&e.rel_type, &e.properties)?;
            for (side, ep) in [("source", &e.source), ("target", &e.target)] {
                let Some(v) = self.vertex(&ep.label) else {
                    return err(format!(
                        "{}: {side} label \"{}\" is not a declared node",
                        e.rel_type, ep.label
                    ));
                };
                check_columns(&ep.columns)?;
                if ep.columns.len() != v.key.len() {
                    return err(format!(
                        "{}: {side} has {} columns but {} has a {}-column key",
                        e.rel_type,
                        ep.columns.len(),
                        v.label,
                        v.key.len()
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn vertex(&self, label: &str) -> Option<&VertexTable> {
        self.nodes.iter().find(|n| n.label == label)
    }

    pub fn edge(&self, rel_type: &str) -> Option<&EdgeTable> {
        self.edges.iter().find(|e| e.rel_type == rel_type)
    }
}

fn to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => (*b).into(),
        Value::Int(i) => (*i).into(),
        Value::Float(f) => {
            serde_json::Number::from_f64(*f).map_or(serde_json::Value::Null, Into::into)
        }
        Value::Str(s) => s.as_str().into(),
        Value::Bytes(b) => b.as_slice().into(),
        Value::List(l) => l.iter().map(to_json).collect(),
        Value::Map(m) => m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect(),
        Value::Temporal(t) => t.to_string().into(),
    }
}

/// Canonical entity id: one key is its text; several are a compact JSON array.
pub fn entity_id(key: &[Value]) -> String {
    match key {
        [Value::Str(s)] => s.clone(),
        [Value::Int(i)] => i.to_string(),
        [Value::Bool(b)] => b.to_string(),
        _ => serde_json::Value::Array(key.iter().map(to_json).collect()).to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_core::value::Value;

    const EXAMPLE: &str = r#"{
      "version": "1",
      "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
      "governed": true,
      "nodes": [
        {"label": "Customer", "table": "main.customers", "key": ["id"],
         "properties": {"name": "full_name", "email": "email"},
         "acl": {"allow": "acl_allow", "deny": "acl_deny", "connector_ids": "acl_cids",
                 "source_table": "src_table", "sources": "src_list", "document_id": "doc_id"}},
        {"label": "Order", "table": "orders", "key": ["id"],
         "properties": {"total": "total"},
         "acl": {"allow": "acl_allow"}}
      ],
      "edges": [
        {"type": "PLACED", "table": "orders", "key": ["id"],
         "source": {"label": "Customer", "columns": ["customer_id"]},
         "target": {"label": "Order", "columns": ["id"]},
         "properties": {"at": "placed_at"}}
      ]
    }"#;

    fn example() -> serde_json::Value {
        serde_json::from_str(EXAMPLE).unwrap()
    }

    fn parse(v: serde_json::Value) -> Result<VirtualMapping, MappingError> {
        VirtualMapping::from_json(&v.to_string())
    }

    #[test]
    fn parses_the_design_example() {
        let m = VirtualMapping::from_json(EXAMPLE).unwrap();
        assert_eq!(m.version, "1");
        assert_eq!(
            m.source,
            SourceSpec::DuckDb {
                path: "/data/shop.duckdb".into()
            }
        );
        assert!(m.governed);
        let c = m.vertex("Customer").unwrap();
        assert_eq!(c.table, "main.customers");
        assert_eq!(c.key, vec!["id"]);
        assert_eq!(c.properties["name"], "full_name");
        let acl = c.acl.as_ref().unwrap();
        let cols: Vec<&String> = acl.columns().collect();
        assert_eq!(
            cols,
            [
                "acl_allow",
                "acl_deny",
                "acl_cids",
                "src_table",
                "src_list",
                "doc_id"
            ]
        );
        let o = m.vertex("Order").unwrap();
        assert_eq!(o.acl.as_ref().unwrap().deny, None);
        let e = m.edge("PLACED").unwrap();
        assert_eq!(e.table, "orders");
        assert_eq!(e.source.label, "Customer");
        assert_eq!(e.source.columns, vec!["customer_id"]);
        assert_eq!(e.target.label, "Order");
        assert_eq!(e.properties["at"], "placed_at");
        assert!(m.vertex("Nope").is_none() && m.edge("NOPE").is_none());
    }

    #[test]
    fn parses_ducklake_source() {
        let mut v = example();
        v["source"] = serde_json::json!({"kind":"ducklake","catalog":"lake.db","data_path":null,"snapshot":3});
        let m = parse(v.clone()).unwrap();
        assert_eq!(
            m.source,
            SourceSpec::DuckLake {
                catalog: "lake.db".into(),
                data_path: None,
                snapshot: SnapshotSpec::Version(3),
                s3: None
            }
        );
        v["source"] =
            serde_json::json!({"kind":"ducklake","catalog":"lake.db","snapshot":"latest"});
        assert!(matches!(
            parse(v).unwrap().source,
            SourceSpec::DuckLake {
                snapshot: SnapshotSpec::Latest,
                ..
            }
        ));
    }

    #[test]
    fn s3_endpoint_rules() {
        let files = |s3: &str, path: &str| {
            VirtualMapping::from_json(&format!(
                r#"{{"version":"1","source":{{"kind":"files","s3":{s3},
                  "tables":{{"t":{{"format":"parquet","path":"{path}"}}}}}},
                  "nodes":[{{"label":"A","table":"t","key":["id"]}}]}}"#
            ))
        };
        let ok = r#"{"endpoint":"minio.local:9000","url_style":"path","use_ssl":false}"#;
        assert!(files(ok, "s3://b/c/").is_ok());
        assert!(files(r#"{"endpoint":"localhost"}"#, "s3://b/c/").is_ok());
        for bad in [
            "http://h:9000",
            "h/b",
            "u@h",
            "h:",
            "h:99999x",
            "",
            "h:9:9",
            "h p",
        ] {
            let e = files(&format!(r#"{{"endpoint":"{bad}"}}"#), "s3://b/c/").unwrap_err();
            assert!(e.to_string().contains("s3.endpoint"), "{bad}: {e}");
        }
        assert!(files(r#"{"url_style":"bucket"}"#, "s3://b/c/").is_err());
        // Settings with no s3:// table are a mistake, not a no-op.
        let e = files(ok, "/local/c").unwrap_err();
        assert!(e.to_string().contains("s3://"), "{e}");
    }

    #[test]
    fn ducklake_catalog_refuses_a_password() {
        let lake = |catalog: &str, data: serde_json::Value| {
            let source = serde_json::json!({"kind":"ducklake","catalog":catalog,
                "data_path":data,"snapshot":"latest"});
            VirtualMapping::from_json(&format!(
                r#"{{"version":"1","source":{source},
                  "nodes":[{{"label":"A","table":"t","key":["id"]}}]}}"#
            ))
        };
        let none = serde_json::Value::Null;
        for bad in [
            "ducklake:postgres:dbname=l host=h password=s3cret",
            "postgres:dbname=l PASSWORD=x",
            "postgresql://u:pw@h/l",
            "postgres:dbname=l password = x",
            "postgres:dbname=l password\t=\tx",
            "postgres:dbname=l\tPassWord =x",
            "postgres:dbname=l password='x y'",
            "postgres:password=x dbname=l",
            "postgresql://u@h/l?password=x",
            "postgresql://h/l?sslmode=require&password=x",
            "postgresql://h/l?%70assword=x",
            "postgresql://u%3Apw@h/l",
            "postgresql://u:@h/l",
            "postgresql://u:pw@[::1]/l",
        ] {
            let e = lake(bad, none.clone()).unwrap_err().to_string();
            assert!(
                e.contains("PGPASSWORD") && !e.contains("s3cret"),
                "{bad}: {e}"
            );
        }
        assert!(lake("ducklake:postgres:dbname=l host=h user=u", none.clone()).is_ok());
        assert!(lake("postgresql://u@h/l", none.clone()).is_ok());
        for fine in [
            "postgresql://u@[::1]/db",
            "postgresql://[::1]:5432/db",
            "ducklake:postgres:dbname=l host=h passfile=/x/.pgpass",
            "postgres:dbname=password_db host=h",
        ] {
            assert!(lake(fine, none.clone()).is_ok(), "{fine}");
        }
        // `s3` settings go with an s3:// data path.
        let e = VirtualMapping::from_json(
            r#"{"version":"1","source":{"kind":"ducklake","catalog":"x.db","data_path":"/d",
              "snapshot":"latest","s3":{"endpoint":"h:9000"}},
              "nodes":[{"label":"A","table":"t","key":["id"]}]}"#,
        )
        .unwrap_err();
        assert!(e.to_string().contains("s3://"), "{e}");
    }

    #[test]
    fn rejects_unknown_fields() {
        let mut v = example();
        v["extra"] = serde_json::json!(1);
        assert!(parse(v).is_err());
    }

    #[test]
    fn rejects_duplicate_label() {
        let mut v = example();
        v["nodes"][1]["label"] = "Customer".into();
        assert!(parse(v).unwrap_err().0.contains("Customer"));
    }

    #[test]
    fn rejects_label_on_two_tables() {
        // R1: one table carrying two labels is refused.
        let mut v = example();
        v["nodes"][1]["table"] = "main.customers".into();
        assert!(parse(v).unwrap_err().0.contains("main.customers"));
    }

    #[test]
    fn rejects_unknown_endpoint_label() {
        let mut v = example();
        v["edges"][0]["target"]["label"] = "Ghost".into();
        assert!(parse(v).unwrap_err().0.contains("Ghost"));
    }

    #[test]
    fn rejects_endpoint_arity_mismatch() {
        let mut v = example();
        v["edges"][0]["source"]["columns"] = serde_json::json!(["a", "b"]);
        assert!(parse(v).unwrap_err().0.contains("columns"));
    }

    #[test]
    fn rejects_reserved_property_names() {
        for name in ["entity_id", "acl_allow", "acl_x"] {
            let mut v = example();
            v["nodes"][0]["properties"][name] = "c".into();
            assert!(parse(v).is_err(), "{name}");
        }
        let mut v = example();
        v["edges"][0]["properties"]["entity_id"] = "c".into();
        assert!(parse(v).is_err());
    }

    #[test]
    fn rejects_non_identifier_names() {
        let cases: [(&str, &str, &str); 4] = [
            ("nodes/0/label", "label", "Bad Label"),
            ("nodes/0/table", "table", "a-b"),
            ("edges/0/type", "type", "1BAD"),
            ("nodes/0/key/0", "key", "id;drop"),
        ];
        for (ptr, _, bad) in cases {
            let mut v = example();
            *v.pointer_mut(&format!("/{ptr}")).unwrap() = bad.into();
            assert!(parse(v).is_err(), "{ptr}");
        }
        let mut v = example();
        v["nodes"][0]["properties"]["name"] = "a.b".into();
        assert!(parse(v).is_err());
        let mut v = example();
        v["nodes"][0]["table"] = "a.b.c.d".into();
        assert!(parse(v).is_err());
        let mut v = example();
        v["nodes"][0]["table"] = "a.b.c".into();
        assert!(parse(v).is_ok());
    }

    #[test]
    fn rejects_governed_without_acl_columns() {
        let mut v = example();
        v["nodes"][1]["acl"] = serde_json::Value::Null;
        assert!(parse(v.clone()).unwrap_err().0.contains("Order"));
        v["nodes"][0]["acl"] = serde_json::Value::Null;
        v["governed"] = false.into();
        assert!(parse(v).is_ok());
    }

    #[test]
    fn acl_fields_take_a_constant_per_field() {
        let mut v = example();
        v["nodes"][1]["acl"] = serde_json::json!({
            "allow": {"const": ["group:i:analysts", "connector:i"]},
            "deny": {"const": []},
            "connector_ids": "acl_cids",
            "sources": {"const": ["fed/orders"]},
            "source_table": {"const": "fed/orders"}
        });
        let m = parse(v.clone()).unwrap();
        let a = m.vertex("Order").unwrap().acl.as_ref().unwrap();
        assert_eq!(
            a.node_columns(),
            [None, None, Some(&"acl_cids".to_string()), None, None]
        );
        assert_eq!(a.constant(), None, "a column field makes the ACL per row");
        // Round trip keeps the form of each field.
        let back = serde_json::to_value(&m).unwrap();
        assert_eq!(
            back["nodes"][1]["acl"]["deny"],
            serde_json::json!({"const": []})
        );
        assert_eq!(back["nodes"][1]["acl"]["connector_ids"], "acl_cids");
        v["nodes"][1]["acl"]["connector_ids"] = serde_json::json!({"const": ["i"]});
        let m = parse(v.clone()).unwrap();
        let k = m
            .vertex("Order")
            .unwrap()
            .acl
            .as_ref()
            .unwrap()
            .constant()
            .unwrap();
        assert_eq!(k.allow, ["group:i:analysts", "connector:i"]);
        assert!(k.deny.is_empty());
        assert_eq!(k.connector_ids, ["i"]);
        assert_eq!(k.source_table.as_deref(), Some("fed/orders"));
        assert_eq!(k.sources, ["fed/orders"]);
        // An absent optional field is empty; a constant `[]` is an empty list, never NULL.
        v["nodes"][1]["acl"] = serde_json::json!({"allow": {"const": []}});
        let m = parse(v.clone()).unwrap();
        let k = m
            .vertex("Order")
            .unwrap()
            .acl
            .as_ref()
            .unwrap()
            .constant()
            .unwrap();
        assert_eq!(k, brainwire_core::acl::NodeAcl::default());
        for bad in [
            serde_json::json!({"allow": {"const": null}}),
            serde_json::json!({"allow": {"const": [""]}}),
            serde_json::json!({"allow": {"const": ["a"], "other": 1}}),
            serde_json::json!({"allow": {"const": "a"}}),
            serde_json::json!({"allow": "acl_allow", "source_table": {"const": ["a"]}}),
            serde_json::json!({"allow": "acl_allow", "document_id": {"const": "a"}}),
            serde_json::json!({"allow": {"const": ["x".repeat(257)]}}),
        ] {
            v["nodes"][1]["acl"] = bad.clone();
            assert!(parse(v.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_acl_columns_on_an_ungoverned_graph() {
        // An ungoverned graph has no ACL: declaring columns that would be ignored is an error.
        let mut v = example();
        v["governed"] = false.into();
        v["nodes"][1]["acl"] = serde_json::Value::Null;
        let e = parse(v).unwrap_err().0;
        assert!(e.contains("Customer") && e.contains("governed"), "{e}");
    }

    #[test]
    fn source_paths_resolve_against_a_base() {
        let base = tempfile::tempdir().unwrap();
        let b = base.path();
        for f in ["shop.duckdb", "meta.sqlite", "lake.duckdb"] {
            std::fs::write(b.join(f), b"").unwrap();
        }
        std::fs::create_dir(b.join("files")).unwrap();
        let canon = |f: &str| {
            std::fs::canonicalize(b.join(f))
                .unwrap()
                .display()
                .to_string()
        };
        let duck = SourceSpec::DuckDb {
            path: "shop.duckdb".into(),
        };
        assert_eq!(
            duck.resolve_paths(b).unwrap(),
            SourceSpec::DuckDb {
                path: canon("shop.duckdb").into()
            }
        );
        let lake = |catalog: &str, data_path: Option<&str>| SourceSpec::DuckLake {
            catalog: catalog.into(),
            data_path: data_path.map(Into::into),
            snapshot: SnapshotSpec::Latest,
            s3: None,
        };
        let cases = [
            (
                lake("sqlite:meta.sqlite", Some("files")),
                lake(
                    &format!("sqlite:{}", canon("meta.sqlite")),
                    Some(&canon("files")),
                ),
            ),
            (
                lake("ducklake:sqlite:meta.sqlite", None),
                lake(&format!("ducklake:sqlite:{}", canon("meta.sqlite")), None),
            ),
            (
                lake("lake.duckdb", Some("s3://bucket/lake/")),
                lake(&canon("lake.duckdb"), Some("s3://bucket/lake/")),
            ),
            // A connection string is not a path.
            (
                lake("ducklake:postgres:dbname=lake", Some("files")),
                lake("ducklake:postgres:dbname=lake", Some(&canon("files"))),
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(input.resolve_paths(b).unwrap(), expected);
        }
        assert!(SourceSpec::DuckDb {
            path: "missing.duckdb".into()
        }
        .resolve_paths(b)
        .unwrap_err()
        .0
        .contains("missing.duckdb"));
    }

    #[test]
    fn entity_id_is_canonical() {
        assert_eq!(entity_id(&[Value::Int(7)]), "7");
        assert_eq!(entity_id(&[Value::Str("a:b\"é".into())]), "a:b\"é");
        assert_eq!(entity_id(&[Value::Bool(true)]), "true");
        assert_eq!(
            entity_id(&[Value::Str("x".into()), Value::Int(1)]),
            "[\"x\",1]"
        );
    }

    #[test]
    fn warehouse_sources_validate_hosts_tables_and_secrets() {
        let with = |source: serde_json::Value, cache: bool| {
            let mut v = serde_json::json!({"version": "1", "cache": cache, "source": source,
                "nodes": [{"label": "C", "table": "customers", "key": ["id"]}]});
            v["source"]["tables"] = serde_json::json!({"customers": "sales.customers"});
            parse(v)
        };
        let rs = serde_json::json!({"kind": "redshift", "host": "c1.example.com",
            "database": "dev", "user": "reader"});
        let m = with(rs.clone(), false).unwrap();
        assert!(matches!(m.source, SourceSpec::Redshift { port: 5439, .. }));
        assert_eq!(m.source.kind(), "redshift");
        let dbx = serde_json::json!({"kind": "databricks", "host": "127.0.0.1:8080",
            "warehouse_id": "abc123"});
        assert!(with(dbx.clone(), false).is_ok());
        let refused = |source: serde_json::Value, cache: bool, needle: &str| {
            let e = with(source, cache).unwrap_err().0;
            assert!(e.contains(needle), "{e}");
        };
        let mut v = rs.clone();
        v["host"] = "https://c1.example.com".into();
        refused(v, false, "no scheme");
        let mut v = rs.clone();
        v["password"] = "x".into();
        refused(v, false, "password");
        let mut v = rs.clone();
        v["user"] = "reader password=x".into();
        refused(v, false, "password");
        refused(rs.clone(), true, "cache");
        refused(dbx.clone(), true, "cache");
        // Delta read in place: cached like a `files` source.
        let unity = serde_json::json!({"kind": "unity", "host": "h.example.com",
            "catalog": "main", "schema": "crm"});
        let fabric =
            serde_json::json!({"kind": "fabric", "workspace": "ws", "item": "lh.Lakehouse"});
        assert!(with(unity, true).is_ok());
        assert!(with(fabric, true).is_ok());
        let mut v = dbx;
        v["host"] = "adb.example.net/path".into();
        refused(v, false, "no scheme");
        let mut m = serde_json::json!({"version": "1", "source": rs,
            "nodes": [{"label": "C", "table": "other", "key": ["id"]}]});
        m["source"]["tables"] = serde_json::json!({"customers": "sales.customers"});
        assert!(parse(m).unwrap_err().0.contains("not declared"));
        assert!(is_loopback("127.0.0.1") && is_loopback("localhost") && !is_loopback("10.0.0.1"));
        // Only literal loopback addresses: a DNS name may resolve anywhere (review I6).
        assert!(is_loopback("127.0.0.1:8080") && is_loopback("127.1.2.3"));
        assert!(!is_loopback("127.attacker.example") && !is_loopback("127.0.0.1.example.com"));
        assert!(!is_loopback("localhost.example") && !is_loopback("127.example:8080"));
    }

    /// One connector spans several schemas: no source `schema`, every table `schema.table`.
    #[test]
    fn unity_and_databricks_take_schema_qualified_tables_without_a_schema() {
        let m = |source: &str, table: &str| {
            VirtualMapping::from_json(&format!(
                r#"{{"version":"1","source":{source},
                 "nodes":[{{"label":"O","table":"{table}","key":["id"]}}]}}"#
            ))
            .and_then(|m| m.validate().map(|_| m))
        };
        let unity = |t: &str| {
            format!(
                r#"{{"kind":"unity","host":"h.example.com","catalog":"main","tables":{{"o":"{t}"}}}}"#
            )
        };
        let dbx = |t: &str| {
            format!(
                r#"{{"kind":"databricks","host":"h.example.com","warehouse_id":"w","catalog":"main","tables":{{"o":"{t}"}}}}"#
            )
        };
        assert!(m(&unity("crm.orders"), "o").is_ok());
        assert!(m(&dbx("crm.orders"), "o").is_ok());
        let e = m(&unity("orders"), "o").unwrap_err().to_string();
        assert!(e.contains("schema.table"), "{e}");
    }

    /// Which readers with `denied_tables` or `property_scope` a mapping can answer, and the
    /// table axis they are left with.
    #[test]
    fn property_rules_settle_only_when_no_visible_property_is_hidden() {
        let mapping = |sources: &str, edge: &str| {
            VirtualMapping::from_json(&format!(
                r#"{{"version":"1","source":{{"kind":"duckdb","path":"x"}},"governed":true,
                "nodes":[{{"label":"A","table":"t","key":["id"],"properties":{{"name":"name"}},
                          "acl":{{"allow":"acl"{sources}}}}}],
                "edges":[{{"type":"R","table":"r","key":["rid"],"properties":{{"at":"at"}}{edge},
                          "source":{{"label":"A","columns":["a"]}},
                          "target":{{"label":"A","columns":["b"]}}}}]}}"#
            ))
            .unwrap()
        };
        let one = r#","sources":{"const":["crm.a"]}"#;
        let two = r#","sources":{"const":["crm.a","hr.b"]}"#;
        let column = r#","sources":"tables""#;
        let edge = r#","sources":["crm.r"]"#;
        let scope = |names: &str, allow: bool| {
            format!(r#""table_scope":{{"names":[{names}],"allow":{allow}}}"#)
        };
        let settled = |sources: &str, edge: &str, policy: &str| {
            let policy: ReadVisibility = serde_json::from_str(&format!("{{{policy}}}")).unwrap();
            let out = mapping(sources, edge).settled(&policy)?;
            assert!(!out.needs_recorded_writers());
            let scope = out.table_scope.unwrap_or_default();
            Some((scope.names, scope.allow))
        };
        let names = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        // The blocked table hides its whole element, so its property rules say nothing more.
        let rule = r#""property_scope":{"name":{"tables":["CRM/A"]}}"#;
        let blocked = format!("{},{rule}", scope(r#""crm.a""#, false));
        assert_eq!(
            settled(one, edge, &blocked),
            Some((names(&["crm.a"]), false))
        );
        // On an element that stays visible the rule would hide a property.
        assert_eq!(settled(one, edge, rule), None);
        assert_eq!(settled(two, edge, &blocked), None);
        assert_eq!(settled(column, edge, &blocked), None);
        assert_eq!(settled("", edge, rule), None);
        let on_edge = r#""property_scope":{"at":{"tables":["hr.b"]}}"#;
        assert_eq!(settled(one, edge, on_edge), Some((vec![], false)));
        assert_eq!(settled(one, "", on_edge), None);
        // A key column is a property too.
        let on_key = r#""property_scope":{"rid":{"tables":["crm.r"]}}"#;
        assert_eq!(settled(one, edge, on_key), None);

        // A writer is one of the element's own tables, unless a column names it.
        let writer = |by: &str| format!(r#""property_scope":{{"name":{{"writer":"{by}"}}}}"#);
        let elsewhere = scope(r#""hr.x""#, false);
        let policy = format!("{elsewhere},{}", writer("from"));
        assert!(settled(one, edge, &policy).is_some());
        let policy = format!("{elsewhere},{}", writer("id"));
        assert_eq!(settled(one, edge, &policy), None);
        let policy = format!("{},{}", scope(r#""hr.b""#, false), writer("from"));
        assert_eq!(settled(two, edge, &policy), None);

        // Denied tables join the axis: added to a block list, taken from an allow list.
        let denied = r#""denied_tables":["Crm.A"]"#;
        assert_eq!(settled(one, edge, denied), Some((names(&["Crm.A"]), false)));
        let policy = format!("{},{denied}", scope(r#""crm.a","crm.r""#, true));
        assert_eq!(settled(one, edge, &policy), Some((names(&["crm.r"]), true)));
        let policy = format!("{},{denied}", scope(r#""hr.x""#, false));
        assert_eq!(
            settled(one, edge, &policy),
            Some((names(&["hr.x", "Crm.A"]), false))
        );
        // One denied table of two hides the element; the axis alone would show it.
        assert_eq!(settled(two, edge, denied), None);
        assert_eq!(settled(column, edge, denied), None);
        assert_eq!(settled(one, "", denied), None);
        // A label that names no table is hidden whole, as a stored node without tables.
        assert_eq!(settled("", edge, denied), Some((names(&["Crm.A"]), false)));
    }
}
