//! A text range on an indexed relationship property keeps BOTH bounds: the same answer as the
//! unindexed scan, for ISO text, open/closed bounds, a single bound and parameters.
use std::collections::BTreeMap;

use brainwire_core::value::Value;
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn run(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new())
        .unwrap_or_else(|error| panic!("{query}: {error}"))
        .rows
}

fn ats(db: &Database, predicate: &str) -> Vec<String> {
    let mut found: Vec<String> = run(
        db,
        &format!("MATCH ()-[r:HAD_EVENT]->() WHERE {predicate} RETURN r.at"),
    )
    .into_iter()
    .map(|row| match &row[0] {
        Out::Value(Value::Str(s)) => s.clone(),
        other => panic!("{other:?}"),
    })
    .collect();
    found.sort();
    found
}

#[test]
fn text_range_on_an_edge_property_index_keeps_the_upper_bound() {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let mut db = Database::open(dir.path(), &resources).unwrap();
    db.enable_relationship_index_format(&resources).unwrap();
    run(&db, "CALL db.createLabel('Customer')");
    run(
        &db,
        "CALL db.createRelationshipType('HAD_EVENT', 'Customer', 'Customer')",
    );
    run(&db, "CREATE (:Customer {entity_id:'a'})");
    let days = [
        "2025-12-31",
        "2026-01-01",
        "2026-01-01T00:00:00Z",
        "2026-01-15",
        "2026-01-31T23:59:59Z",
        "2026-02-01",
        "2026-02-01T00:00:00Z",
        "2026-02-20",
        "2027-01-01",
    ];
    for (i, d) in days.iter().enumerate() {
        // One relationship per pair of end nodes: a target each.
        run(&db, &format!("CREATE (:Customer {{entity_id:'t{i}'}})"));
        run(&db, &format!("MATCH (a:Customer {{entity_id:'a'}}), (b:Customer {{entity_id:'t{i}'}}) CREATE (a)-[:HAD_EVENT {{at:'{d}'}}]->(b)"));
    }
    let predicates = [
        "r.at >= '2026-01-01' AND r.at < '2026-02-01'",
        "r.at > '2026-01-01' AND r.at <= '2026-02-01'",
        "r.at >= '2026-01-15' AND r.at <= '2026-01-15'",
        "r.at >= '2026-01-01' AND r.at < '2026-01-01'",
        "r.at < '2026-01-01'",
        "r.at >= '2026-02-01'",
        "r.at > '2026-02-01' AND r.at < '2026-12-31'",
        "'2026-01-01' <= r.at AND '2026-02-01' > r.at",
    ];
    let scanned: Vec<_> = predicates.iter().map(|p| ats(&db, p)).collect();
    run(
        &db,
        "CREATE INDEX IF NOT EXISTS FOR ()-[r:HAD_EVENT]-() ON (r.at)",
    );
    db.build_pending_indexes().unwrap();
    let state = run(
        &db,
        "CALL db.indexes() YIELD label, state WHERE label = 'HAD_EVENT' RETURN state",
    );
    assert_eq!(
        state,
        vec![vec![Out::Value(Value::Str("scalar_range_ready".into()))]]
    );
    for (p, before) in predicates.iter().zip(&scanned) {
        assert_eq!(&ats(&db, p), before, "{p}");
    }
    // The upper bound really cuts: the first window holds no 2026-02 or 2027 row.
    let window = ats(&db, predicates[0]);
    assert_eq!(window.len(), 4, "{window:?}");
    assert!(
        window.iter().all(|d| d.as_str() < "2026-02-01"),
        "{window:?}"
    );
}
