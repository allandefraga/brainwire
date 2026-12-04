//! Two transactions begun on the same snapshot: updates of an existing
//! relationship, ACL stamps and SET on a held node against a concurrent
//! delete. The first to commit wins; the second must fail and leave nothing.

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Doc","properties":["title"],"indexed_fields":["title"]}],
            "edges":[{"type":"LINK","from":{"label":"Doc"},"to":{"label":"Doc"},"properties":["weight"]}]}"#,
    )
    .unwrap();
    db.apply_ontology(&schema).unwrap();
    execute(
        &db,
        "CREATE (a:Doc {entity_id:'a', title:'A'}), (b:Doc {entity_id:'b', title:'B'}), \
         (c:Doc {entity_id:'c', title:'C'}) CREATE (a)-[:LINK {weight: 1}]->(b)",
        &BTreeMap::new(),
    )
    .unwrap();
    (dir, db)
}

/// Stage `first` and `second` in two transactions begun before either
/// commits, commit them in that order, and return whether each committed.
fn race(db: &Database, first: &[&str], second: &[&str]) -> (bool, bool) {
    let params = BTreeMap::new();
    let mut one = QueryTransaction::begin(db).unwrap();
    let mut two = QueryTransaction::begin(db).unwrap();
    for query in first {
        one.run(query, &params).unwrap();
    }
    for query in second {
        two.run(query, &params).unwrap();
    }
    (one.commit().is_ok(), two.commit().is_ok())
}

fn values(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new()).unwrap().rows
}

fn int(value: i64) -> Out {
    Out::Value(Value::Int(value))
}

const DELETE_B: &str = "MATCH (n:Doc {entity_id:'b'}) DETACH DELETE n";
const WEIGHT: &str = "MATCH (a:Doc {entity_id:'a'})-[r:LINK]->(:Doc) RETURN r.weight";

#[test]
fn updating_an_existing_relationship_conflicts_with_deleting_its_endpoint() {
    for update in [
        "MATCH (a:Doc {entity_id:'a'}), (b:Doc {entity_id:'b'}) MERGE (a)-[r:LINK]->(b) SET r.weight = 2",
        "MATCH (a:Doc {entity_id:'a'})-[r:LINK]->(b:Doc {entity_id:'b'}) SET r.weight = 2",
    ] {
        let (_dir, db) = setup();
        assert_eq!(race(&db, &[update], &[DELETE_B]), (true, false));
        assert_eq!(values(&db, WEIGHT), vec![vec![int(2)]]);

        let (_dir, db) = setup();
        assert_eq!(race(&db, &[DELETE_B], &[update]), (true, false));
        assert!(values(&db, WEIGHT).is_empty());
        assert!(values(&db, "MATCH (n:Doc {entity_id:'b'}) RETURN n.title").is_empty());
    }
}

#[test]
fn stamping_an_acl_conflicts_with_deleting_the_node() {
    let stamp = "CALL db.setNodeAcl({label:'Doc', entityId:'b', allow:['alice']}) \
                 YIELD updated RETURN updated";
    let stamps = "CALL db.setNodeAcls([{label:'Doc', entityId:'b', allow:['alice']}, \
                  {label:'Doc', entityId:'c', allow:['bob']}]) YIELD updated RETURN updated";
    for acl in [stamp, stamps] {
        let (_dir, db) = setup();
        assert_eq!(race(&db, &[acl], &[DELETE_B]), (true, false));
        assert_eq!(
            values(&db, "MATCH (n:Doc {entity_id:'b'}) RETURN n.title").len(),
            1
        );

        let (_dir, db) = setup();
        assert_eq!(race(&db, &[DELETE_B], &[acl]), (true, false));
        assert!(values(&db, "MATCH (n:Doc {entity_id:'b'}) RETURN n.title").is_empty());
    }
}

#[test]
fn set_on_a_held_node_conflicts_with_deleting_and_recreating_its_key() {
    let set = "MATCH (n:Doc {entity_id:'c'}) SET n.title = 'set'";
    let recreate = [
        "MATCH (n:Doc {entity_id:'c'}) DETACH DELETE n",
        "MERGE (n:Doc {entity_id:'c'}) SET n.title = 'recreated'",
    ];
    let title = "MATCH (n:Doc {entity_id:'c'}) RETURN n.title";
    let text = |value: &str| vec![vec![Out::Value(Value::Str(value.into()))]];

    let (_dir, db) = setup();
    assert_eq!(race(&db, &[set], &recreate), (true, false));
    assert_eq!(values(&db, title), text("set"));

    let (_dir, db) = setup();
    assert_eq!(race(&db, &recreate, &[set]), (true, false));
    assert_eq!(values(&db, title), text("recreated"));
    // The index entry of the losing SET was not written either.
    assert!(values(&db, "MATCH (n:Doc {title:'set'}) RETURN n").is_empty());
}
