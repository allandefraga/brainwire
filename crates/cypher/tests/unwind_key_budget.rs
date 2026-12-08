//! The UNWIND key and row caches are optional: a tight memory budget must not
//! refuse a query the row-by-row path answers, and a long list must not
//! accumulate accounted bytes chunk after chunk.
use std::collections::BTreeMap;

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecutionLimits, Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn open(props: &str) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(&format!(
        r#"{{"version":"1","nodes":[{{"label":"Doc","properties":[{props}]}}],"edges":[]}}"#
    ))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn run(db: &Database, limit: usize, q: &str, params: &BTreeMap<String, Value>) -> Vec<Vec<Out>> {
    let mut tx = QueryTransaction::begin_with_limits(
        db,
        ExecutionLimits {
            memory_bytes: limit,
            timeout: None,
        },
    )
    .unwrap();
    tx.run(q, params).unwrap().rows
}

#[test]
fn rows_too_big_for_the_budget_fall_back_to_point_reads() {
    let (_dir, db) = open(r#""title","unused""#);
    for id in ["a", "b"] {
        execute(
            &db,
            "CREATE (:Doc {entity_id:$id,title:'small',unused:$unused})",
            &BTreeMap::from([
                ("id".into(), Value::Str(id.into())),
                ("unused".into(), Value::Str("u".repeat(40 << 10))),
            ]),
        )
        .unwrap();
    }
    let none = BTreeMap::new();
    let control = "UNWIND ['a','b'] AS id MATCH (d:Doc {entity_id: head([id])}) RETURN d.title";
    let batched = "UNWIND ['a','b'] AS id MATCH (d:Doc {entity_id: id}) RETURN d.title";
    let expected = run(&db, 64 << 10, control, &none);
    assert_eq!(expected.len(), 2, "the row-by-row path answers");
    assert_eq!(run(&db, 64 << 10, batched, &none), expected);
}

#[test]
fn a_long_list_does_not_accumulate_cache_charges_across_chunks() {
    let (_dir, db) = open(r#""title""#);
    for i in 0..50 {
        execute(
            &db,
            "CREATE (:Doc {entity_id:$id,title:'t'})",
            &BTreeMap::from([("id".into(), Value::Str(format!("k{i:06}")))]),
        )
        .unwrap();
    }
    // Mostly missing keys: what is charged is the keys.
    let ids: Vec<Value> = (0..200_000)
        .map(|i| Value::Str(format!("k{i:06}")))
        .collect();
    let params = BTreeMap::from([("ids".into(), Value::List(ids))]);
    let control = "UNWIND $ids AS id MATCH (d:Doc {entity_id: head([id])}) RETURN count(d)";
    let batched = "UNWIND $ids AS id MATCH (d:Doc {entity_id: id}) RETURN count(d)";
    let expected = run(&db, 64 << 20, control, &params);
    assert_eq!(expected, vec![vec![Out::Value(Value::Int(50))]]);
    assert_eq!(run(&db, 64 << 20, batched, &params), expected);
}
