use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn one(db: &Database, q: &str) -> Vec<Out> {
    let mut rows = execute(db, q, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .rows;
    assert_eq!(rows.len(), 1, "{q}");
    rows.remove(0)
}

fn b(v: bool) -> Out {
    Out::Value(Value::Bool(v))
}

fn null() -> Out {
    Out::Value(Value::Null)
}

#[test]
fn chained_comparisons_mean_and_of_pairs() {
    let (_d, db) = database();
    let got = one(
        &db,
        "RETURN 20 < 25 < 36, 20 < 40 < 36, 1 <= 1 <= 1, 1 < 2 < 3 < 4, 1 < 2 < 3 > 5, 1 = 1 <> 2, null < 1 < 2, 1 < 2 < null, 3 > 2 >= 2",
    );
    assert_eq!(
        got,
        vec![b(true), b(false), b(true), b(true), b(false), b(true), null(), null(), b(true)]
    );
}

#[test]
fn chained_comparison_filters_rows() {
    let (_d, db) = database();
    let out = execute(
        &db,
        "UNWIND [10, 25, 30, 40] AS x WITH x WHERE 20 < x < 36 RETURN x",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(out.rows.len(), 2);
}

#[test]
fn random_middle_of_a_chain_is_refused() {
    let (_d, db) = database();
    assert!(execute(&db, "RETURN 0 < rand() < 2", &BTreeMap::new()).is_err());
}

#[test]
fn pi_e_rand_are_known() {
    let (_d, db) = database();
    let got = one(&db, "RETURN pi(), e(), rand() >= 0.0, rand() < 1.0");
    assert_eq!(got[0], Out::Value(Value::Float(std::f64::consts::PI)));
    assert_eq!(got[1], Out::Value(Value::Float(std::f64::consts::E)));
    assert_eq!(got[2], b(true));
    assert_eq!(got[3], b(true));
}
