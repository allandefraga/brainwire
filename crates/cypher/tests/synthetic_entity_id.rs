//! A node created or merged without an entity_id reads it as null (parity with other Cypher
//! engines); its synthetic key still identifies it for MERGE.
use std::collections::BTreeMap;

use brainwire_core::value::Value;
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn rows(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new()).unwrap().rows
}

#[test]
fn a_node_without_an_entity_id_reads_it_as_null() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label": "_LayoutMeta", "properties": ["__schema_marker", "n"]}],
        "edges": []
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    for _ in 0..2 {
        rows(&db, "MERGE (m:_LayoutMeta {__schema_marker: true})");
    }
    rows(&db, "CREATE (:_LayoutMeta {n: 1})");
    rows(&db, "CREATE (:_LayoutMeta {entity_id: 'kept'})");
    let null = Out::Value(Value::Null);
    assert_eq!(
        rows(
            &db,
            "MATCH (m:_LayoutMeta) RETURN m.entity_id ORDER BY m.entity_id"
        ),
        vec![
            vec![Out::Value(Value::Str("kept".into()))],
            vec![null.clone()],
            vec![null.clone()]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (m:_LayoutMeta) WHERE m.entity_id IS NULL RETURN count(*), collect(keys(m))"
        ),
        vec![vec![
            Out::Value(Value::Int(2)),
            Out::Value(Value::List(vec![
                Value::List(vec![Value::Str("__schema_marker".into())]),
                Value::List(vec![Value::Str("n".into())]),
            ]))
        ]]
    );
}
