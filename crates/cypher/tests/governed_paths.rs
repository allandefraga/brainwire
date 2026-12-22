//! Paths under a governed read: every node AND every relationship of a variable-length path,
//! `graph.reachable` and `graph.shortestPath` is judged. `shortestPath(...)` in Cypher is
//! refused with a clear message instead of running unjudged.
use std::collections::BTreeMap;

use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn run(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
}

/// Chain n1 -> n2 -> n3 -> n4, plus a detour n1 -> n5 -> n4. n2 is visible to nobody but
/// `other`; the n3 -> n4 edge comes from a table `carla` cannot read.
fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"Item","properties":["name"]}],
        "edges": [{"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    for id in ["n1", "n2", "n3", "n4", "n5"] {
        run(
            &db,
            &format!("CREATE (:Item {{entity_id:'{id}', name:'{id}'}})"),
        );
        let who = if id == "n2" { "other" } else { "carla" };
        run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{id}',allow:['{who}'],deny:[],sources:['pub.items']}}) YIELD updated RETURN updated"));
    }
    for (a, b, src) in [
        ("n1", "n2", "pub.items"),
        ("n2", "n3", "pub.items"),
        ("n3", "n4", "secret.links"),
        ("n1", "n5", "pub.items"),
        ("n5", "n4", "pub.items"),
    ] {
        run(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:NEXT {{w:1, acl_sources:['{src}']}}]->(b)"));
    }
    (dir, db)
}

fn carla() -> ReadVisibility {
    ReadVisibility {
        principals: vec!["carla".into()],
        table_scope: Some(TableScope {
            names: vec!["secret.links".into()],
            allow: false,
        }),
        ..Default::default()
    }
}

fn read(db: &Database, query: &str) -> Result<Vec<Vec<Out>>, String> {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(carla())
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
        .map(|o| o.rows)
        .map_err(|e| e.to_string());
    let _ = tx.commit();
    rows
}

fn ids(rows: Vec<Vec<Out>>) -> Vec<String> {
    let mut v: Vec<String> = rows
        .into_iter()
        .map(|r| match &r[0] {
            Out::Value(Value::Str(s)) => s.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    v.sort();
    v
}

#[test]
fn a_variable_length_path_stops_at_a_hidden_node_and_at_a_hidden_relationship() {
    let (_dir, db) = setup();
    let q = "MATCH (a:Item {entity_id:'n1'})-[:NEXT*1..4]->(x:Item) RETURN x.entity_id";
    // Unrestricted: the whole graph is reachable (n4 by two paths).
    assert_eq!(ids(run(&db, q)), ["n2", "n3", "n4", "n4", "n5"]);
    // carla: n2 hides the chain behind it; the n3 -> n4 table is blocked; the detour holds.
    assert_eq!(ids(read(&db, q).unwrap()), ["n4", "n5"]);
    // Never a node of a hidden path through its endpoint alone.
    let from3 = "MATCH (a:Item {entity_id:'n3'})-[:NEXT*1..2]->(x:Item) RETURN x.entity_id";
    assert!(read(&db, from3).unwrap().is_empty());
    // Untyped, variable and unbounded forms judge the same.
    for q in [
        "MATCH (a:Item {entity_id:'n1'})-[*1..4]->(x) RETURN x.entity_id",
        "MATCH (a:Item {entity_id:'n1'})-[*]->(x) RETURN x.entity_id",
        "MATCH (x:Item)<-[:NEXT*1..4]-(a:Item {entity_id:'n1'}) RETURN x.entity_id",
    ] {
        assert_eq!(ids(read(&db, q).unwrap()), ["n4", "n5"], "{q}");
    }
}

#[test]
fn reachable_and_shortest_path_judge_every_node_and_edge() {
    let (_dir, db) = setup();
    let reach =
        "CALL graph.reachable({source:'n1',sourceLabel:'Item'}) YIELD node RETURN node.entity_id";
    assert_eq!(ids(read(&db, reach).unwrap()), ["n1", "n4", "n5"]);
    let path = "CALL graph.shortestPath({source:'n1',sourceLabel:'Item',target:'n4',targetLabel:'Item'}) YIELD node RETURN node.entity_id";
    // Only the visible detour: n1, n5, n4, never n2 or n3.
    assert_eq!(ids(read(&db, path).unwrap()), ["n1", "n4", "n5"]);
}

#[test]
fn cypher_shortest_path_is_refused_with_a_clear_message_for_a_governed_reader() {
    let (_dir, db) = setup();
    let error = read(
        &db,
        "MATCH p = shortestPath((a:Item {entity_id:'n1'})-[:NEXT*]->(b:Item {entity_id:'n4'})) RETURN p",
    )
    .unwrap_err();
    assert!(error.contains("graph.shortestPath"), "{error}");
}
