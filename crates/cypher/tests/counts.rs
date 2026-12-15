//! Whole-label and whole-type counts come from the counts the store keeps on commit
//! (`db.counts()`, `count()` without a scan) and always agree with a scan.
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecError, Out, QueryAccess, QueryTransaction, ReadVisibility};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Page"},{"label":"Tag"}],
            "edges":[{"type":"LINK","from":{"label":"Page"},"to":{"label":"Page"}},
                     {"type":"TAGGED","from":{"label":"Page"},"to":{"label":"Tag"}}]}"#,
    )
    .unwrap();
    db.apply_ontology(&schema).unwrap();
    (dir, db)
}

fn int(db: &Database, query: &str) -> i64 {
    match execute(db, query, &BTreeMap::new())
        .unwrap()
        .rows
        .as_slice()
    {
        [row] => match row.as_slice() {
            [Out::Value(Value::Int(n))] => *n,
            other => panic!("{query}: {other:?}"),
        },
        other => panic!("{query}: {other:?}"),
    }
}

/// Every whole count, answered from the counts and by a scan (`WHERE true` defeats the
/// shortcut), must agree.
fn assert_counts_agree(db: &Database) {
    for (fast, scan) in [
        (
            "MATCH (n:Page) RETURN count(n)",
            "MATCH (n:Page) WHERE true RETURN count(n)",
        ),
        (
            "MATCH (n:Tag) RETURN count(*)",
            "MATCH (n:Tag) WHERE true RETURN count(*)",
        ),
        (
            "MATCH (n) RETURN count(n)",
            "MATCH (n) WHERE true RETURN count(n)",
        ),
        (
            "MATCH ()-[r:LINK]->() RETURN count(r)",
            "MATCH ()-[r:LINK]->() WHERE true RETURN count(r)",
        ),
        (
            "MATCH ()<-[r:TAGGED]-() RETURN count(r)",
            "MATCH ()<-[r:TAGGED]-() WHERE true RETURN count(r)",
        ),
        (
            "MATCH ()-[r]->() RETURN count(*)",
            "MATCH ()-[r]->() WHERE true RETURN count(*)",
        ),
    ] {
        assert_eq!(int(db, fast), int(db, scan), "{fast}");
    }
}

fn seed(db: &Database) {
    execute(
        db,
        "UNWIND range(1, 50) AS i CREATE (p:Page {entity_id: 'p' + toString(i)})",
        &BTreeMap::new(),
    )
    .unwrap();
    execute(
        db,
        "UNWIND range(1, 5) AS i CREATE (:Tag {entity_id: 't' + toString(i)})",
        &BTreeMap::new(),
    )
    .unwrap();
    execute(
        db,
        "MATCH (a:Page), (b:Page) WHERE a.entity_id < b.entity_id AND b.entity_id STARTS WITH 'p1' CREATE (a)-[:LINK]->(b)",
        &BTreeMap::new(),
    )
    .unwrap();
    execute(
        db,
        "MATCH (a:Page), (t:Tag) WHERE a.entity_id ENDS WITH '3' CREATE (a)-[:TAGGED]->(t)",
        &BTreeMap::new(),
    )
    .unwrap();
}

#[test]
fn whole_counts_match_a_scan_through_creates_and_deletes() {
    let (_dir, db) = setup();
    assert_eq!(int(&db, "MATCH (n:Page) RETURN count(n)"), 0);
    seed(&db);
    assert_eq!(int(&db, "MATCH (n:Page) RETURN count(n)"), 50);
    assert_counts_agree(&db);
    execute(
        &db,
        "MATCH (p:Page) WHERE p.entity_id ENDS WITH '3' DETACH DELETE p",
        &BTreeMap::new(),
    )
    .unwrap();
    execute(
        &db,
        "MATCH (:Page)-[r:LINK]->(b:Page {entity_id: 'p10'}) DELETE r",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(int(&db, "MATCH (n:Page) RETURN count(n)"), 45);
    assert_eq!(int(&db, "MATCH ()-[r:TAGGED]->() RETURN count(r)"), 0);
    assert_counts_agree(&db);
}

#[test]
fn a_transaction_counts_its_own_changes() {
    let (_dir, db) = setup();
    seed(&db);
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run("CREATE (:Page {entity_id: 'new'})", &BTreeMap::new())
        .unwrap();
    let rows = tx
        .run("MATCH (n:Page) RETURN count(n) AS n", &BTreeMap::new())
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Out::Value(Value::Int(51))]]);
    tx.rollback();
    assert_eq!(int(&db, "MATCH (n:Page) RETURN count(n)"), 50);
}

#[test]
fn db_counts_lists_every_label_and_type() {
    let (_dir, db) = setup();
    seed(&db);
    let rows = execute(
        &db,
        "CALL db.counts() YIELD kind, name, count, exact RETURN kind, name, count, exact ORDER BY kind, name",
        &BTreeMap::new(),
    )
    .unwrap()
    .rows;
    let row = |kind: &str, name: &str, n: i64| {
        vec![
            Out::Value(Value::Str(kind.into())),
            Out::Value(Value::Str(name.into())),
            Out::Value(Value::Int(n)),
            Out::Value(Value::Bool(true)),
        ]
    };
    let links = int(&db, "MATCH ()-[r:LINK]->() WHERE true RETURN count(r)");
    assert_eq!(
        rows,
        vec![
            row("node", "Page", 50),
            row("node", "Tag", 5),
            row("relationship", "LINK", links),
            row("relationship", "TAGGED", 25),
        ]
    );
}

#[test]
fn a_restricted_reader_never_sees_counts_of_hidden_nodes() {
    let (_dir, db) = setup();
    seed(&db);
    let policy = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let mut tx = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(policy.clone())
        .unwrap();
    // No node carries an ACL: none is visible to this reader, whatever the counts say.
    let rows = tx
        .run_with_access("MATCH (n:Page) RETURN count(n)", &BTreeMap::new(), access)
        .unwrap()
        .rows;
    assert_eq!(rows, vec![vec![Out::Value(Value::Int(0))]]);
    let mut tx = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(policy)
        .unwrap();
    assert!(matches!(
        tx.run_with_access(
            "CALL db.counts() YIELD count RETURN count",
            &BTreeMap::new(),
            access
        ),
        Err(ExecError::Forbidden(_))
    ));
}
