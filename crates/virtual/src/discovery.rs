//! Catalog inspection (`CALL db.schema()`, `db.labels()`, `SHOW INDEXES`, ...) on a virtual graph.
//!
//! The mapping (and the source's column types) is described as the catalog a stored graph with the
//! same ontology would hold, and the stored executor runs the query against it, so the YIELD/WHERE/
//! RETURN forms, row shapes, value types and errors are the stored graph's own. The executor needs a
//! store only to exist: it is an empty one, never read or written.
use crate::mapping::VirtualMapping;
use brainwire_core::ids::{EdgeTypeId, TypeId};
use brainwire_core::schema::{Catalog, Column, EdgeType, GraphMapping, NodeType, ScalarType};
use brainwire_cypher::ast::{Clause, Query};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

/// Property types by table and source column.
pub type PropertyTypes = BTreeMap<String, BTreeMap<String, ScalarType>>;

/// The procedures a virtual graph answers (`SHOW INDEXES` parses to one of them).
const PROCEDURES: [&str; 7] = [
    "dbms.components",
    "db.labels",
    "db.relationshipTypes",
    "db.propertyKeys",
    "db.schema",
    "db.indexes",
    "db.showIndexes",
];

/// A query made only of supported procedure calls, `WITH` and `RETURN`. Anything else with a `CALL`
/// is not supported on a virtual graph.
pub fn is_discovery(query: &Query) -> bool {
    query.unions.is_empty()
        && query
            .clauses
            .iter()
            .any(|c| matches!(c, Clause::Call { .. }))
        && query.clauses.iter().all(|c| match c {
            Clause::Call { name, .. } => PROCEDURES.contains(&name.as_str()),
            Clause::Return(_) | Clause::With(_) => true,
            _ => false,
        })
}

/// Declared properties and key columns (ordinary properties) as `(name, source column)`, sorted by
/// name; `entity_id` is the graph's own identity and is not listed.
fn properties(props: &BTreeMap<String, String>, key: &[String]) -> Vec<(String, String)> {
    let mut all: BTreeMap<&str, &str> = props
        .iter()
        .map(|(n, c)| (n.as_str(), c.as_str()))
        .collect();
    for k in key {
        all.entry(k).or_insert(k);
    }
    all.remove("entity_id");
    all.into_iter()
        .map(|(n, c)| (n.to_string(), c.to_string()))
        .collect()
}

fn columns(
    props: &BTreeMap<String, String>,
    key: &[String],
    table: &str,
    types: &PropertyTypes,
) -> Vec<Column> {
    properties(props, key)
        .into_iter()
        .zip(1u16..)
        .map(|((name, column), id)| Column {
            id,
            property_type: types.get(table).and_then(|t| t.get(&column)).copied(),
            name,
        })
        .collect()
}

/// The catalog a stored graph with this ontology would hold. Virtual graphs declare no indexes.
pub fn catalog(mapping: &VirtualMapping, types: &PropertyTypes) -> Catalog {
    let label_ids: BTreeMap<&str, TypeId> = mapping
        .nodes
        .iter()
        .zip(1u16..)
        .map(|(n, id)| (n.label.as_str(), TypeId(id)))
        .collect();
    Catalog {
        version: 1,
        node_types: mapping
            .nodes
            .iter()
            .map(|n| NodeType {
                description: None,
                id: label_ids[n.label.as_str()],
                label: n.label.clone(),
                columns: columns(&n.properties, &n.key, &n.table, types),
                indexed: vec![],
                identifiers: vec![],
                display_color: None,
                index_names: BTreeMap::new(),
                populating: vec![],
                retired_columns: vec![],
            })
            .collect(),
        edge_types: mapping
            .edges
            .iter()
            .zip(1u16..)
            .map(|(e, id)| EdgeType {
                description: None,
                id: EdgeTypeId(id),
                name: e.rel_type.clone(),
                signatures: vec![(
                    label_ids[e.source.label.as_str()],
                    label_ids[e.target.label.as_str()],
                )],
                columns: columns(&e.properties, &e.key, &e.table, types),
                merge_key_fields: vec![],
                property_indexes: vec![],
            })
            .collect(),
        streams: vec![],
    }
}

/// The empty store the stored executor runs on. Removed with the graph.
pub struct Host {
    // Drop order: the database before the directory it lives in.
    db: Database,
    _resources: Resources,
    _dir: tempfile::TempDir,
}

impl Host {
    pub fn open() -> Result<Self, String> {
        let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
        let resources = Resources::new(StoreConfig {
            cache_bytes: 1 << 20,
            memtable_bytes: 1 << 20,
            ..StoreConfig::for_tests()
        });
        let db = Database::open(dir.path(), &resources).map_err(|e| e.to_string())?;
        // As every stored graph, the host declares no (hence only ready) indexes.
        let empty: GraphMapping = serde_json::from_str(r#"{"version":"1","nodes":[],"edges":[]}"#)
            .map_err(|e| e.to_string())?;
        db.apply_ontology(&empty).map_err(|e| e.to_string())?;
        Ok(Self {
            db,
            _resources: resources,
            _dir: dir,
        })
    }

    pub fn db(&self) -> &Database {
        &self.db
    }
}
