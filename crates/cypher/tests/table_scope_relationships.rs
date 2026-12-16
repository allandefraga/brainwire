//! The table axis on stored graphs: a relationship (H2) or a node merged from several tables is
//! readable when ANY of its tables is, and invisible with its properties when none is.
use std::collections::BTreeMap;

use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"Customer","properties":["name","credit_limit"]},
                  {"label":"Order","properties":["total"]}],
        "edges": [{"type":"PAID","from":{"label":"Customer"},"to":{"label":"Order"},
                   "properties":["amount"]},
                  {"type":"PLACED","from":{"label":"Customer"},"to":{"label":"Order"},
                   "properties":["at"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    run(
        &db,
        "CREATE (c:Customer {entity_id:'c1',name:'Ana',credit_limit:9000}),
                (d:Customer {entity_id:'c2',name:'Bia'}),
                (o:Order {entity_id:'o1',total:10})
         CREATE (c)-[:PAID {amount:731942, acl_sources:['finance.payments']}]->(o)
         CREATE (c)-[:PLACED {at:1, acl_sources:['sales.orders']}]->(o)
         CREATE (d)-[:PLACED {at:2}]->(o)",
    );
    for (label, id, sources) in [
        ("Customer", "c1", "['crm.customers','finance.credit']"),
        ("Customer", "c2", "['crm.customers']"),
        ("Order", "o1", "['sales.orders']"),
    ] {
        run(&db, &format!(
            "CALL db.setNodeAcl({{label:'{label}',entityId:'{id}',allow:['carla'],deny:[],sources:{sources}}}) YIELD updated RETURN updated"
        ));
    }
    (dir, db)
}

fn run(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new()).unwrap().rows
}

fn carla(blocked: &[&str]) -> ReadVisibility {
    ReadVisibility {
        principals: vec!["carla".into()],
        table_scope: Some(TableScope {
            names: blocked.iter().map(|s| s.to_string()).collect(),
            allow: false,
        }),
        ..Default::default()
    }
}

fn read(db: &Database, v: ReadVisibility, query: &str) -> Vec<Vec<Out>> {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(v)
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
    rows
}

fn int(i: i64) -> Out {
    Out::Value(Value::Int(i))
}

#[test]
fn a_relationship_from_a_blocked_table_is_invisible() {
    let (_dir, db) = setup();
    // Spelled differently from the stamp: one table (M1).
    let v = carla(&["Finance/Payments"]);
    for (query, want) in [
        ("MATCH ()-[r:PAID]->() RETURN count(r)", 0),
        ("MATCH (c:Customer)-[r]->(o:Order) RETURN count(r)", 2),
        ("MATCH (o:Order)<-[r:PAID]-() RETURN count(*)", 0),
        ("MATCH (c:Customer)-[*1..1]->(o:Order) RETURN count(*)", 2),
        (
            "MATCH (c:Customer {entity_id:'c2'}) WHERE (c)-[:PAID]->() RETURN count(c)",
            0,
        ),
        // Analytics read a projection without the blocked relationship: two PLACED.
        (
            "CALL graph.project() YIELD relationshipCount RETURN relationshipCount",
            2,
        ),
    ] {
        assert_eq!(
            read(&db, v.clone(), query),
            vec![vec![int(want)]],
            "{query}"
        );
    }
    // Unrestricted on the table axis: every relationship.
    let open = carla(&[]);
    assert_eq!(
        read(&db, open, "MATCH ()-[r:PAID]->() RETURN r.amount"),
        vec![vec![int(731942)]]
    );
}

#[test]
fn a_node_merged_from_several_tables_is_readable_when_any_of_them_is() {
    let (_dir, db) = setup();
    // c1 comes from crm.customers and finance.credit: one readable table is enough (ANY).
    let v = carla(&["finance.credit"]);
    assert_eq!(
        read(
            &db,
            v.clone(),
            "MATCH (c:Customer) RETURN c.entity_id ORDER BY c.entity_id"
        ),
        vec![
            vec![Out::Value(Value::Str("c1".into()))],
            vec![Out::Value(Value::Str("c2".into()))]
        ]
    );
    // No readable table: hidden, with its properties.
    let v = carla(&["finance.credit", "CRM.Customers"]);
    assert!(read(&db, v.clone(), "MATCH (c:Customer) RETURN c.entity_id").is_empty());
    assert!(read(
        &db,
        v,
        "MATCH (c:Customer {entity_id:'c1'}) RETURN c.credit_limit"
    )
    .is_empty());
}

#[test]
fn a_relationship_from_several_tables_is_readable_when_any_of_them_is() {
    let (_dir, db) = setup();
    run(
        &db,
        "MATCH (c:Customer {entity_id:'c2'}), (o:Order {entity_id:'o1'})
         CREATE (c)-[:PAID {amount:1, acl_sources:['finance.payments','sales.orders']}]->(o)
         CREATE (c)-[:PAID {amount:2, acl_sources:['*']}]->(:Order {entity_id:'o2'})",
    );
    run(&db, "CALL db.setNodeAcl({label:'Order',entityId:'o2',allow:['carla'],deny:[],sources:['sales.orders']}) YIELD updated RETURN updated");
    let amounts = |v: ReadVisibility| {
        read(
            &db,
            v,
            "MATCH ()-[r:PAID]->() RETURN r.amount ORDER BY r.amount",
        )
    };
    // One readable table: visible; untracked: hidden; the c1 payment comes from one blocked table.
    assert_eq!(amounts(carla(&["finance.payments"])), vec![vec![int(1)]]);
    // No readable table: hidden.
    assert!(amounts(carla(&["finance.payments", "sales.orders"])).is_empty());
    // An unrestricted reader sees all three.
    let open = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    assert_eq!(
        amounts(open),
        vec![vec![int(1)], vec![int(2)], vec![int(731942)]]
    );
}

#[test]
fn discovery_omits_inaccessible_relationships_and_their_properties() {
    let (_dir, db) = setup();
    let names = |q| format!("{:?}", read(&db, carla(&["finance.payments"]), q));
    let types = names("CALL db.relationshipTypes()");
    let keys = names("CALL db.propertyKeys()");
    assert!(
        types.contains("PLACED") && !types.contains("PAID"),
        "{types}"
    );
    assert!(keys.contains("at") && !keys.contains("amount"), "{keys}");
}
