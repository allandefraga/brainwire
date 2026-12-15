//! EXPLAIN on a stored graph returns the plan, with index use visible, and runs nothing.
use brainwire_core::value::Value;
use brainwire_cypher::{Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

#[test]
fn explain_shows_the_stored_plan_and_runs_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    db.apply_ontology(
        &serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
            .unwrap(),
    )
    .unwrap();
    let mut tx = QueryTransaction::begin(&db).unwrap();
    let plan = |tx: &mut QueryTransaction, q: &str| -> Vec<String> {
        tx.run(q, &BTreeMap::new())
            .unwrap()
            .rows
            .into_iter()
            .map(|row| {
                row.iter()
                    .filter_map(|cell| match cell {
                        Out::Value(Value::Str(s)) => Some(s.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect()
    };
    let indexed = plan(
        &mut tx,
        "EXPLAIN MATCH (c:Customer) WHERE c.segment = 'a' RETURN c.name ORDER BY c.name LIMIT 3",
    );
    assert!(
        indexed
            .iter()
            .any(|r| r.contains("Anchor") && r.contains("IndexEq(segment)")),
        "{indexed:?}"
    );
    assert!(
        indexed
            .iter()
            .any(|r| r.contains("Project") && r.contains("order, limit")),
        "{indexed:?}"
    );
    let scan = plan(
        &mut tx,
        "explain MATCH (c:Customer) RETURN c.segment, count(*)",
    );
    assert!(scan.iter().any(|r| r.contains("Customer Scan")), "{scan:?}");
    assert!(scan.iter().any(|r| r.contains("Aggregate")), "{scan:?}");
    plan(&mut tx, "EXPLAIN CREATE (:Customer {entity_id: 'x'})");
    let count = tx
        .run("MATCH (c:Customer) RETURN count(*)", &BTreeMap::new())
        .unwrap()
        .rows;
    assert_eq!(count, vec![vec![Out::Value(Value::Int(0))]]);
}
