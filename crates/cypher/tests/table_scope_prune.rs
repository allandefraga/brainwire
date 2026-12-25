//! A reader whose table scope blocks every table a label's nodes come from gets the label
//! pruned from metadata, and the answer stays the one a node-by-node check gives.
use std::collections::BTreeMap;

use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn run(db: &Database, query: &str) {
    execute(db, query, &BTreeMap::new()).unwrap();
}

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"User","indexed_fields":["name"]},{"label":"Ticket","properties":["status"],"indexed_fields":["status"]}],
        "edges": [{"type":"OPENED_BY","from":{"label":"Ticket"},"to":{"label":"User"}}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    run(
        &db,
        "UNWIND range(1, 30) AS i CREATE (:User {entity_id: 'u' + toString(i)})",
    );
    run(&db, "UNWIND range(1, 60) AS i MATCH (u:User {entity_id: 'u' + toString(i % 30 + 1)}) CREATE (:Ticket {entity_id: 't' + toString(i), status: 'open'})-[:OPENED_BY]->(u)");
    for (label, n, sources) in [
        ("User", 30, "'crm.users'"),
        ("Ticket", 60, "'sales.tickets'"),
    ] {
        let prefix = label[..1].to_lowercase();
        let entries = (1..=n)
            .map(|i| format!("{{label:'{label}', entityId:'{prefix}{i}', allow:['carla'], sources:[{sources}]}}"))
            .collect::<Vec<_>>()
            .join(",");
        run(
            &db,
            &format!("CALL db.setNodeAcls([{entries}]) YIELD updated RETURN updated"),
        );
    }
    (dir, db)
}

fn count(db: &Database, blocked: &[&str], query: &str) -> i64 {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: vec!["carla".into()],
            table_scope: Some(TableScope {
                names: blocked.iter().map(|s| s.to_string()).collect(),
                allow: false,
            }),
            ..Default::default()
        })
        .unwrap();
    let rows = tx
        .run_with_access(
            query,
            &BTreeMap::new(),
            QueryAccess {
                write: false,
                instance_admin: false,
            },
        )
        .unwrap()
        .rows;
    tx.commit().unwrap();
    match rows.as_slice() {
        [row] => match row.as_slice() {
            [Out::Value(Value::Int(n))] => *n,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

const QUERIES: [&str; 5] = [
    "MATCH (t:Ticket) RETURN count(t)",
    "MATCH (t:Ticket) WHERE t.status = 'open' RETURN count(*)",
    "MATCH (t:Ticket)-[:OPENED_BY]->(u:User) RETURN count(*)",
    "MATCH (u:User)<-[:OPENED_BY]-(t:Ticket) RETURN count(t)",
    "MATCH (n) RETURN count(n)",
];

#[test]
fn a_label_whose_every_table_is_blocked_is_pruned_with_the_same_answer() {
    let (_dir, db) = setup();
    let blocked = ["sales.tickets"];
    assert_eq!(QUERIES.map(|q| count(&db, &blocked, q)), [0, 0, 0, 0, 30]);
    assert_eq!(count(&db, &[], QUERIES[0]), 60);
    assert_eq!(count(&db, &["crm.users"], QUERIES[2]), 0);
    // One ticket also comes from a readable table: ANY makes it visible, so no pruning.
    run(&db, "CALL db.setNodeAcl({label:'Ticket', entityId:'t7', allow:['carla'], deny:[], sources:['sales.tickets','crm.users']}) YIELD updated RETURN updated");
    assert_eq!(QUERIES.map(|q| count(&db, &blocked, q)), [1, 1, 1, 1, 31]);
    // Untracked is never readable.
    run(&db, "CALL db.setNodeAcl({label:'Ticket', entityId:'t7', allow:['carla'], deny:[], sources:['*']}) YIELD updated RETURN updated");
    assert_eq!(count(&db, &blocked, QUERIES[0]), 0);
}

/// Audit L2: `db.labels` leaves out a label the table scope hides, and a restricted EXPLAIN
/// carries no snapshot sequence.
#[test]
fn restricted_metadata_hides_blocked_labels_and_the_snapshot() {
    let (_dir, db) = setup();
    let rows = |blocked: &[&str], restricted: bool, query: &str| {
        let tx = QueryTransaction::begin(&db).unwrap();
        let mut tx = if restricted {
            tx.with_read_visibility(ReadVisibility {
                principals: vec!["carla".into()],
                table_scope: Some(TableScope {
                    names: blocked.iter().map(|s| s.to_string()).collect(),
                    allow: false,
                }),
                ..Default::default()
            })
            .unwrap()
        } else {
            tx
        };
        let access = QueryAccess {
            write: false,
            instance_admin: false,
        };
        tx.run_with_access(query, &BTreeMap::new(), access)
            .unwrap()
            .rows
    };
    let labels = |blocked: &[&str], restricted| {
        rows(
            blocked,
            restricted,
            "CALL db.labels() YIELD label RETURN label",
        )
        .into_iter()
        .map(|r| format!("{:?}", r[0]))
        .collect::<Vec<_>>()
        .join(",")
    };
    assert!(labels(&[], false).contains("Ticket"));
    let blocked = labels(&["sales.tickets"], true);
    assert!(
        !blocked.contains("Ticket") && blocked.contains("User"),
        "{blocked}"
    );
    // Neither do the indexes name it, nor a relationship that needs it.
    for query in [
        "CALL db.indexes()",
        "SHOW INDEXES",
        "CALL db.schema()",
        "CALL db.relationshipTypes()",
        "CALL db.propertyKeys()",
    ] {
        let seen = |restricted| format!("{:?}", rows(&["sales.tickets"], restricted, query));
        assert!(
            ["Ticket", "status", "OPENED_BY"]
                .iter()
                .any(|n| seen(false).contains(n)),
            "{query}"
        );
        for name in ["Ticket", "status", "OPENED_BY"] {
            assert!(!seen(true).contains(name), "{query}: {}", seen(true));
        }
    }
    // So does a denied table, with no table scope at all.
    let mut denied = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            allow_all: true,
            denied_tables: vec!["sales.tickets".into()],
            ..Default::default()
        })
        .unwrap();
    let query = "CALL db.labels() YIELD label RETURN collect(label)";
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let seen = denied.run_with_access(query, &BTreeMap::new(), access);
    let seen = format!("{:?}", seen.unwrap().rows);
    assert!(!seen.contains("Ticket") && seen.contains("User"), "{seen}");
    let snapshot =
        |restricted| rows(&[], restricted, "EXPLAIN MATCH (u:User) RETURN u")[0][6].clone();
    assert_ne!(snapshot(false), Out::Value(Value::Null));
    assert_eq!(snapshot(true), Out::Value(Value::Null));
}
