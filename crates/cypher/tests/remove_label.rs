use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecError, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

#[test]
fn removing_the_nodes_own_label_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    let run = |q: &str| execute(&db, q, &BTreeMap::new());
    run("CREATE (:Customer {entity_id: 'c1', name: 'Ana'})").unwrap();
    let e = run("MATCH (c:Customer {entity_id: 'c1'}) REMOVE c:Customer").unwrap_err();
    assert!(matches!(e, ExecError::Unsupported(_)), "{e:?}");
    // SET of the node's own label stays a no-op, and a property REMOVE still works.
    run("MATCH (c:Customer {entity_id: 'c1'}) SET c:Customer").unwrap();
    let rows = run("MATCH (c:Customer {entity_id: 'c1'}) REMOVE c.name RETURN labels(c), c.name")
        .unwrap()
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Out::Value(Value::List(vec![Value::Str("Customer".into())])),
            Out::Value(Value::Null)
        ]]
    );
}
