//! `UNWIND list AS x MATCH (n:Label {entity_id: x})` resolves its keys in
//! batches. Every case runs the batched query and a control that the batching
//! does not recognise (`head([x])`) and expects identical results.
use std::collections::BTreeMap;

use brainwire_core::{
    acl::{NodeAcl, ReadVisibility},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{Out, QueryTransaction};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{find_by_entity_id, merge_node, set_node_acl},
};

const COUNT: usize = 3000;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Item","properties":[]}],"edges":[]}"#,
    )
    .unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    let mut tx = db.begin();
    // Only even numbers exist, so half of any range is missing.
    for i in (0..COUNT).step_by(2) {
        merge_node(&mut tx, &catalog, "Item", &key(i), &BTreeMap::new()).unwrap();
    }
    tx.commit().unwrap();
    (dir, db)
}

fn key(i: usize) -> String {
    format!("item-{i:05}")
}

fn s(i: usize) -> Value {
    Value::Str(key(i))
}

fn list(values: Vec<Value>) -> BTreeMap<String, Value> {
    BTreeMap::from([("ids".into(), Value::List(values))])
}

fn rows(
    tx: &mut QueryTransaction<'_>,
    query: &str,
    params: &BTreeMap<String, Value>,
) -> Result<Vec<Vec<Out>>, String> {
    tx.run(query, params)
        .map(|out| out.rows)
        .map_err(|e| e.to_string())
}

/// Batched shape and control shape, in one fresh read transaction each.
fn same(db: &Database, params: BTreeMap<String, Value>) -> Vec<Vec<Out>> {
    let fast = "UNWIND $ids AS id MATCH (n:Item {entity_id: id}) RETURN id, n.entity_id";
    let slow = "UNWIND $ids AS id MATCH (n:Item {entity_id: head([id])}) RETURN id, n.entity_id";
    let a = rows(&mut QueryTransaction::begin(db).unwrap(), fast, &params);
    let b = rows(&mut QueryTransaction::begin(db).unwrap(), slow, &params);
    assert_eq!(a, b);
    a.unwrap()
}

#[test]
fn keeps_unwind_order_duplicates_missing_null_and_non_string_keys() {
    let (_dir, db) = setup();
    let out = same(
        &db,
        list(vec![
            s(10),
            s(3), // missing
            s(2),
            s(10), // duplicate
            Value::Null,
            Value::Int(4),
            Value::Bool(true),
            s(2),
            Value::Str(String::new()),
            s(0),
        ]),
    );
    let ids: Vec<_> = out
        .iter()
        .map(|r| match &r[1] {
            Out::Value(Value::Str(v)) => v.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        ids,
        [key(10), key(2), key(10), key(2), key(0)],
        "UNWIND order, duplicates kept, missing and non-string keys dropped"
    );
}

#[test]
fn spans_several_batches_and_trivial_lists() {
    let (_dir, db) = setup();
    let all: Vec<Value> = (0..COUNT).rev().map(s).collect();
    assert_eq!(same(&db, list(all)).len(), COUNT / 2);
    assert_eq!(same(&db, list(vec![])).len(), 0);
    assert_eq!(same(&db, list(vec![s(4)])).len(), 1);
    assert_eq!(same(&db, list(vec![s(5)])).len(), 0);
}

#[test]
fn reads_the_key_from_a_map_row() {
    let (_dir, db) = setup();
    let row = |v: Value| Value::Map(BTreeMap::from([("entity_id".to_string(), v)]));
    let params = list(vec![
        row(s(8)),
        row(s(7)),
        Value::Map(BTreeMap::new()), // no key at all
        row(Value::Null),
        row(s(6)),
        row(s(8)),
    ]);
    let fast = "UNWIND $ids AS r MATCH (n:Item {entity_id: r.entity_id}) RETURN n.entity_id";
    let slow =
        "UNWIND $ids AS r MATCH (n:Item {entity_id: head([r.entity_id])}) RETURN n.entity_id";
    let a = rows(&mut QueryTransaction::begin(&db).unwrap(), fast, &params);
    let b = rows(&mut QueryTransaction::begin(&db).unwrap(), slow, &params);
    assert_eq!(a, b);
    assert_eq!(a.unwrap().len(), 3);
    // A row that is not a map fails the same way on both paths.
    let bad = list(vec![row(s(8)), Value::Int(1)]);
    let a = rows(&mut QueryTransaction::begin(&db).unwrap(), fast, &bad);
    let b = rows(&mut QueryTransaction::begin(&db).unwrap(), slow, &bad);
    assert_eq!(a, b);
}

#[test]
fn sees_keys_written_earlier_in_the_same_transaction() {
    let (_dir, db) = setup();
    let ids = list(vec![s(1), s(2), s(3), s(5)]);
    let fast = "UNWIND $ids AS id MATCH (n:Item {entity_id: id}) RETURN n.entity_id ORDER BY 1";
    let mut tx = QueryTransaction::begin(&db).unwrap();
    assert_eq!(rows(&mut tx, fast, &ids).unwrap().len(), 1);
    // Created by an earlier statement of the transaction, then deleted.
    rows(&mut tx, "CREATE (:Item {entity_id: 'item-00001'})", &ids).unwrap();
    rows(&mut tx, "MERGE (:Item {entity_id: 'item-00005'})", &ids).unwrap();
    assert_eq!(rows(&mut tx, fast, &ids).unwrap().len(), 3);
    rows(
        &mut tx,
        "MATCH (n:Item {entity_id: 'item-00002'}) DELETE n",
        &ids,
    )
    .unwrap();
    assert_eq!(rows(&mut tx, fast, &ids).unwrap().len(), 2);
    // Written in the same statement, before the UNWIND.
    let same_statement = "MERGE (:Item {entity_id: 'item-00003'}) WITH 1 AS one \
         UNWIND $ids AS id MATCH (n:Item {entity_id: id}) RETURN n.entity_id ORDER BY 1";
    assert_eq!(rows(&mut tx, same_statement, &ids).unwrap().len(), 3);
}

#[test]
fn optional_match_keeps_the_unmatched_rows() {
    let (_dir, db) = setup();
    let params = list(vec![s(2), s(3), Value::Null, s(2)]);
    let fast = "UNWIND $ids AS id OPTIONAL MATCH (n:Item {entity_id: id}) RETURN id, n.entity_id";
    let slow =
        "UNWIND $ids AS id OPTIONAL MATCH (n:Item {entity_id: head([id])}) RETURN id, n.entity_id";
    let a = rows(&mut QueryTransaction::begin(&db).unwrap(), fast, &params);
    let b = rows(&mut QueryTransaction::begin(&db).unwrap(), slow, &params);
    assert_eq!(a, b);
    assert_eq!(a.unwrap().len(), 4);
}

#[test]
fn a_write_after_the_match_sees_what_the_match_saw() {
    let (_dir, db) = setup();
    let params = list(vec![s(2), s(3), s(4), s(2)]);
    let mut tx = QueryTransaction::begin(&db).unwrap();
    rows(
        &mut tx,
        "UNWIND $ids AS id MATCH (n:Item {entity_id: id}) SET n.seen = true",
        &params,
    )
    .unwrap();
    let out = rows(
        &mut tx,
        "MATCH (n:Item) WHERE n.seen = true RETURN count(n)",
        &params,
    )
    .unwrap();
    assert_eq!(out, vec![vec![Out::Value(Value::Int(2))]]);
}

#[test]
fn row_visibility_still_applies() {
    let (_dir, db) = setup();
    let catalog = db.catalog().unwrap().unwrap();
    let mut tx = db.begin();
    for i in [2, 4, 6] {
        let id = find_by_entity_id(&tx, &key(i), Some(catalog.node_type("Item").unwrap().id))
            .unwrap()[0];
        let who = if i == 4 { "bob" } else { "alice" };
        set_node_acl(
            &mut tx,
            id,
            &NodeAcl {
                allow: vec![who.into()],
                ..Default::default()
            },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let params = list(vec![s(2), s(4), s(6), s(8), s(2)]);
    let fast = "UNWIND $ids AS id MATCH (n:Item {entity_id: id}) RETURN n.entity_id";
    let slow = "UNWIND $ids AS id MATCH (n:Item {entity_id: head([id])}) RETURN n.entity_id";
    let reader = || {
        QueryTransaction::begin(&db)
            .unwrap()
            .with_read_visibility(ReadVisibility {
                principals: vec!["alice".into()],
                ..Default::default()
            })
            .unwrap()
    };
    let a = rows(&mut reader(), fast, &params).unwrap();
    let b = rows(&mut reader(), slow, &params).unwrap();
    assert_eq!(a, b);
    assert_eq!(a.len(), 3, "item 4 is hidden, item 8 has no ACL");
}

#[test]
fn a_later_unwind_in_one_statement_sees_the_writes_of_an_earlier_one() {
    let (_dir, db) = setup();
    let params = list(vec![s(2), s(3), s(4)]);
    // The first UNWIND ... MATCH writes; the second must read the written rows,
    // not rows or keys cached for the first.
    let query = "UNWIND $ids AS id MATCH (n:Item {entity_id: id}) SET n.seen = true \
         WITH count(*) AS c UNWIND $ids AS id MATCH (n:Item {entity_id: id}) \
         RETURN id, n.seen";
    let control = query.replace("{entity_id: id}", "{entity_id: head([id])}");
    let a = rows(&mut QueryTransaction::begin(&db).unwrap(), query, &params).unwrap();
    let b = rows(
        &mut QueryTransaction::begin(&db).unwrap(),
        &control,
        &params,
    )
    .unwrap();
    assert_eq!(a, b);
    assert_eq!(a.len(), 2);
    assert!(a.iter().all(|r| r[1] == Out::Value(Value::Bool(true))));
}

#[test]
fn where_form_and_a_second_unwind_match_the_control() {
    let (_dir, db) = setup();
    let params = list(vec![s(2), s(3), s(4), s(2)]);
    let pairs = [
        (
            "UNWIND $ids AS id MATCH (n:Item) WHERE n.entity_id = id RETURN id, n.entity_id",
            "UNWIND $ids AS id MATCH (n:Item) WHERE n.entity_id = head([id]) RETURN id, n.entity_id",
        ),
        (
            "UNWIND $ids AS a UNWIND $ids AS b MATCH (n:Item {entity_id: b}) RETURN a, b",
            "UNWIND $ids AS a UNWIND $ids AS b MATCH (n:Item {entity_id: head([b])}) RETURN a, b",
        ),
        (
            "UNWIND $ids AS a MATCH (n:Item {entity_id: a}) UNWIND $ids AS b MATCH (m:Item {entity_id: b}) RETURN a, b",
            "UNWIND $ids AS a MATCH (n:Item {entity_id: head([a])}) UNWIND $ids AS b MATCH (m:Item {entity_id: head([b])}) RETURN a, b",
        ),
    ];
    for (fast, slow) in pairs {
        let a = rows(&mut QueryTransaction::begin(&db).unwrap(), fast, &params);
        let b = rows(&mut QueryTransaction::begin(&db).unwrap(), slow, &params);
        assert_eq!(a, b, "{fast}");
        assert!(!a.unwrap().is_empty());
    }
}
