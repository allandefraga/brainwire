//! Mapping of relational tables onto a read-only virtual graph.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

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
        snapshot: SnapshotSpec,
    },
    /// Parquet and Delta tables read in place, locally or from object storage.
    #[serde(rename = "files")]
    Files {
        tables: BTreeMap<String, FileTable>,
        #[serde(default)]
        region: Option<String>,
    },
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
}

impl Serialize for SnapshotSpec {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Latest => s.serialize_str("latest"),
            Self::Version(v) => s.serialize_u64(*v),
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
            Raw::Word(w) if w == "latest" => Ok(Self::Latest),
            Raw::Word(w) => Err(serde::de::Error::custom(format!(
                "snapshot must be \"latest\" or a version number, got \"{w}\""
            ))),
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AclColumns {
    pub allow: String,
    #[serde(default)]
    pub deny: Option<String>,
    #[serde(default)]
    pub connector_ids: Option<String>,
    #[serde(default)]
    pub source_table: Option<String>,
    #[serde(default)]
    pub sources: Option<String>,
    #[serde(default)]
    pub document_id: Option<String>,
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
                }
            }
            Self::Files { tables, region } => {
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
                }
            }
        })
    }
}

fn is_false(b: &bool) -> bool {
    !b
}

fn err<T>(msg: String) -> Result<T, MappingError> {
    Err(MappingError(msg))
}

fn is_ident(s: &str) -> bool {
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
    pub fn from_json(text: &str) -> Result<Self, MappingError> {
        let m: Self = serde_json::from_str(text).map_err(|e| MappingError(e.to_string()))?;
        m.validate()?;
        Ok(m)
    }

    pub fn validate(&self) -> Result<(), MappingError> {
        if let SourceSpec::Files { tables, .. } = &self.source {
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
                    check_columns(std::slice::from_ref(&a.allow))?;
                    let optional = [&a.deny, &a.connector_ids, &a.source_table, &a.sources]
                        .into_iter()
                        .chain([&a.document_id])
                        .flatten();
                    optional.into_iter().try_for_each(|c| ident("column", c))?;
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
        Value::List(l) => l.iter().map(to_json).collect(),
        Value::Map(m) => m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect(),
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
        assert_eq!(acl.allow, "acl_allow");
        assert_eq!(acl.deny.as_deref(), Some("acl_deny"));
        assert_eq!(acl.connector_ids.as_deref(), Some("acl_cids"));
        assert_eq!(acl.source_table.as_deref(), Some("src_table"));
        assert_eq!(acl.sources.as_deref(), Some("src_list"));
        assert_eq!(acl.document_id.as_deref(), Some("doc_id"));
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
                snapshot: SnapshotSpec::Version(3)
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
}
