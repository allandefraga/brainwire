//! Write-path upkeep of full-text postings and document entries (Task 3).

use std::collections::BTreeMap;

use brainwire_core::acl::NodeAcl;
use brainwire_core::ids::NodeId;
use brainwire_core::schema::{Catalog, FulltextState, GraphMapping, NodeType};
use brainwire_core::value::Value;
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::fulltext::{
    analyze_document, decode_doc, decode_posting, doc_key, encode_doc, encode_posting,
    index_prefix, key_node, posting_key, term_prefix, DocEntry, FieldHit,
};
use brainwire_store::graph;
use brainwire_store::txn::{Cf, TxnError};

const MAPPING: &str = r#"{"version":"1","nodes":[{"label":"Ticket",
    "properties":["title","body","priority","tags"],
    "indexed_fields":["priority"],
    "fulltext_fields":["title","body"]}]}"#;

fn open(config: StoreConfig) -> (tempfile::TempDir, Resources, Database, Catalog) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(config);
    let db = Database::open(dir.path(), &resources).unwrap();
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    (dir, resources, db, catalog)
}

fn setup() -> (tempfile::TempDir, Resources, Database, Catalog) {
    open(StoreConfig::for_tests())
}

fn ticket(catalog: &Catalog) -> &NodeType {
    catalog.node_type("Ticket").unwrap()
}

fn props(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn text(s: &str) -> Value {
    Value::Str(s.into())
}

fn write(db: &Database, catalog: &Catalog, id: &str, pairs: &[(&str, Value)]) -> NodeId {
    let mut txn = db.begin();
    let node = graph::merge_node(&mut txn, catalog, "Ticket", id, &props(pairs)).unwrap();
    txn.commit().unwrap();
    node
}

fn index_keys(db: &Database, index: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.begin()
        .scan_prefix(Cf::Idx, &index_prefix(index))
        .unwrap()
}

fn postings_of(db: &Database, index: u32, node: NodeId) -> BTreeMap<Vec<u8>, Vec<FieldHit>> {
    let doc = doc_key(index, node);
    index_keys(db, index)
        .into_iter()
        .filter(|(key, _)| *key != doc && key_node(key).unwrap() == node)
        .map(|(key, value)| (key, decode_posting(&value).unwrap()))
        .collect()
}

fn hit(field: u8, tf: u32, len: u32) -> FieldHit {
    FieldHit { field, tf, len }
}

#[test]
fn a_write_creates_postings_and_a_document_entry() {
    let (_dir, _res, db, catalog) = setup();
    let index = &ticket(&catalog).fulltext[0];
    assert_eq!(index.state, FulltextState::Populating);
    let id = index.id;
    let a = write(
        &db,
        &catalog,
        "t1",
        &[
            ("title", text("Falha no deploy")),
            ("body", text("deploy deploy")),
        ],
    );
    let txn = db.begin();
    let get = |term: &str| {
        decode_posting(
            &txn.get(Cf::Idx, &posting_key(id, term, a))
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(get("falha"), [hit(0, 1, 3)]);
    assert_eq!(get("no"), [hit(0, 1, 3)]);
    assert_eq!(get("deploy"), [hit(0, 1, 3), hit(1, 2, 2)]);
    assert_eq!(postings_of(&db, id, a).len(), 3);
    let entry = decode_doc(&txn.get(Cf::Idx, &doc_key(id, a)).unwrap().unwrap()).unwrap();
    assert_eq!(
        entry,
        DocEntry {
            truncated: false,
            lengths: vec![(0, 3), (1, 2)]
        }
    );
    drop(txn);

    // Reserved namespace, and a term's postings sort by node id.
    let b = write(&db, &catalog, "t2", &[("title", text("deploy"))]);
    assert!(a.0 < b.0);
    let deploy: Vec<NodeId> = db
        .begin()
        .scan_prefix(Cf::Idx, &term_prefix(id, "deploy"))
        .unwrap()
        .iter()
        .map(|(key, _)| {
            assert_eq!(&key[..2], &[0xFF, b'f']);
            key_node(key).unwrap()
        })
        .collect();
    assert_eq!(deploy, [a, b]);
}

#[test]
fn an_edit_or_delete_leaves_no_stale_posting() {
    let (_dir, _res, db, catalog) = setup();
    let ty = ticket(&catalog);
    let id = ty.fulltext[0].id;
    let node = write(
        &db,
        &catalog,
        "t1",
        &[
            ("title", text("Falha no deploy")),
            ("body", text("rollback")),
            ("priority", Value::Int(1)),
        ],
    );
    let other = write(&db, &catalog, "t2", &[("title", text("falha"))]);
    let scalar = |db: &Database| {
        graph::find_by_indexed_property(&db.begin(), ty, "priority", &Value::Int(1)).unwrap()
    };
    assert_eq!(scalar(&db), Some(vec![node]));

    write(
        &db,
        &catalog,
        "t1",
        &[("title", text("deploy ok no deploy"))],
    );
    let txn = db.begin();
    assert_eq!(
        txn.get(Cf::Idx, &posting_key(id, "falha", node)).unwrap(),
        None
    );
    assert!(txn
        .get(Cf::Idx, &posting_key(id, "falha", other))
        .unwrap()
        .is_some());
    drop(txn);
    let postings = postings_of(&db, id, node);
    assert_eq!(postings.len(), 4); // deploy, ok, no, rollback
    for hits in postings.values() {
        for hit in hits {
            assert_eq!(hit.len, if hit.field == 0 { 4 } else { 1 });
        }
    }

    // A NULL removes the field and its postings.
    write(&db, &catalog, "t1", &[("body", Value::Null)]);
    assert_eq!(
        db.begin()
            .get(Cf::Idx, &posting_key(id, "rollback", node))
            .unwrap(),
        None
    );
    assert_eq!(postings_of(&db, id, node).len(), 3);

    let mut txn = db.begin();
    graph::detach_delete(&mut txn, node).unwrap();
    txn.commit().unwrap();
    assert!(index_keys(&db, id)
        .iter()
        .all(|(key, _)| key_node(key).unwrap() != node));
    assert!(!index_keys(&db, id).is_empty());
    assert_eq!(scalar(&db), Some(vec![]));

    // The budgeted delete used by Cypher behaves the same.
    let mut txn = db.begin();
    graph::detach_delete_with_control::<graph::GraphError>(&mut txn, &catalog, other, |_| Ok(()))
        .unwrap();
    txn.commit().unwrap();
    assert!(index_keys(&db, id).is_empty());
}

#[test]
fn unrelated_changes_write_nothing() {
    let (_dir, _res, db, catalog) = setup();
    let id = ticket(&catalog).fulltext[0].id;
    let node = write(
        &db,
        &catalog,
        "t1",
        &[("title", text("Falha no deploy")), ("body", Value::Int(1))],
    );
    let before = index_keys(&db, id);
    // The same graph without the full-text index: the reference for what an
    // unrelated write stages (bytes of writes and dependencies).
    let plain_dir = tempfile::tempdir().unwrap();
    let plain_res = Resources::new(StoreConfig::for_tests());
    let plain_db = Database::open(plain_dir.path(), &plain_res).unwrap();
    let mut mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    mapping
        .nodes
        .iter_mut()
        .for_each(|spec| spec.fulltext_fields.clear());
    let plain = plain_db.apply_ontology(&mapping).unwrap();
    write(
        &plain_db,
        &plain,
        "t1",
        &[("title", text("Falha no deploy")), ("body", Value::Int(1))],
    );

    fn staged<'a>(
        db: &'a Database,
        catalog: &Catalog,
        node: NodeId,
    ) -> brainwire_store::txn::Txn<'a> {
        let mut txn = db.begin();
        graph::merge_node(
            &mut txn,
            catalog,
            "Ticket",
            "t1",
            &props(&[
                ("priority", Value::Int(3)),
                ("title", text("Falha no deploy")),
                // An indexed field going between two non-string values.
                ("body", Value::Int(2)),
            ]),
        )
        .unwrap();
        graph::set_node_acl(
            &mut txn,
            node,
            &NodeAcl {
                allow: vec!["user".into()],
                ..NodeAcl::default()
            },
        )
        .unwrap();
        txn
    }
    let reference = staged(&plain_db, &plain, node).estimated_memory_bytes();
    let txn = staged(&db, &catalog, node);
    // Nothing full-text is staged or read for update.
    assert_eq!(txn.estimated_memory_bytes(), reference);
    txn.commit().unwrap();
    assert_eq!(index_keys(&db, id), before);
}

#[test]
fn limits_flag_truncation() {
    let (_dir, _res, db, catalog) = setup();
    let id = ticket(&catalog).fulltext[0].id;
    let entry = |node| {
        decode_doc(
            &db.begin()
                .get(Cf::Idx, &doc_key(id, node))
                .unwrap()
                .unwrap(),
        )
        .unwrap()
    };

    let long = vec!["a"; 40_000].join(" ");
    let node = write(&db, &catalog, "long", &[("title", text(&long))]);
    assert_eq!(
        entry(node),
        DocEntry {
            truncated: true,
            lengths: vec![(0, 32_768)]
        }
    );
    assert_eq!(
        postings_of(&db, id, node).into_values().collect::<Vec<_>>(),
        [vec![hit(0, 32_768, 32_768)]]
    );

    // 5,000 distinct words: the first 4,096 get postings, all count in len.
    let words: Vec<String> = (0..5_000).map(|i| format!("w{i}")).collect();
    let node = write(&db, &catalog, "wide", &[("title", text(&words.join(" ")))]);
    assert_eq!(
        entry(node),
        DocEntry {
            truncated: true,
            lengths: vec![(0, 5_000)]
        }
    );
    assert_eq!(postings_of(&db, id, node).len(), 4_096);
    let txn = db.begin();
    assert!(txn
        .get(Cf::Idx, &posting_key(id, "w4095", node))
        .unwrap()
        .is_some());
    assert_eq!(
        txn.get(Cf::Idx, &posting_key(id, "w4096", node)).unwrap(),
        None
    );
    drop(txn);

    // A 129-byte token is dropped and does not count.
    let node = write(
        &db,
        &catalog,
        "big-token",
        &[("title", text(&format!("{} ok", "x".repeat(129))))],
    );
    assert_eq!(
        entry(node),
        DocEntry {
            truncated: false,
            lengths: vec![(0, 1)]
        }
    );

    // Non-string values are ignored: no document entry, no postings.
    let node = write(
        &db,
        &catalog,
        "typed",
        &[
            ("title", Value::Int(5)),
            ("body", Value::List(vec![text("deploy")])),
        ],
    );
    assert_eq!(db.begin().get(Cf::Idx, &doc_key(id, node)).unwrap(), None);
    assert!(postings_of(&db, id, node).is_empty());
}

#[test]
fn a_large_indexed_batch_does_not_evict_conflict_history() {
    let (_dir, _res, db, catalog) = open(StoreConfig {
        conflict_history_keys: 1_000,
        ..StoreConfig::for_tests()
    });
    let id = ticket(&catalog).fulltext[0].id;
    let seed = write(&db, &catalog, "seed", &[("title", text("seed"))]);

    let mut older = db.begin();
    older
        .get_for_update(Cf::Node, &seed.0.to_be_bytes())
        .unwrap();

    // 50 documents of 200 distinct words: more full-text keys than the hard
    // history cap (8 x 1,000), so recording them would evict this commit.
    let mut batch = db.begin();
    for d in 0..50 {
        let words: Vec<String> = (0..200).map(|w| format!("d{d}w{w}")).collect();
        graph::merge_node(
            &mut batch,
            &catalog,
            "Ticket",
            &format!("doc{d}"),
            &props(&[("body", text(&words.join(" ")))]),
        )
        .unwrap();
    }
    batch.commit().unwrap();
    assert!(index_keys(&db, id).len() > 8_000);

    older.put(Cf::Note, b"unrelated".to_vec(), b"x".to_vec());
    older.commit().unwrap();
}

#[test]
fn concurrent_writers_of_one_node_still_conflict() {
    let (_dir, _res, db, catalog) = setup();
    let id = ticket(&catalog).fulltext[0].id;
    let node = write(&db, &catalog, "t1", &[("title", text("one"))]);

    // Two text edits: their full-text keys differ, the node row does not.
    let mut first = db.begin();
    let mut second = db.begin();
    graph::merge_node(
        &mut first,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("two"))]),
    )
    .unwrap();
    graph::merge_node(
        &mut second,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("three"))]),
    )
    .unwrap();
    first.commit().unwrap();
    assert!(matches!(second.commit(), Err(TxnError::Conflict)));

    // An edit racing a delete.
    let mut edit = db.begin();
    let mut delete = db.begin();
    graph::merge_node(
        &mut edit,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("four"))]),
    )
    .unwrap();
    graph::detach_delete(&mut delete, node).unwrap();
    delete.commit().unwrap();
    assert!(matches!(edit.commit(), Err(TxnError::Conflict)));
    assert!(index_keys(&db, id).is_empty());

    // Writers of different nodes do not conflict.
    let mut a = db.begin();
    let mut b = db.begin();
    graph::merge_node(
        &mut a,
        &catalog,
        "Ticket",
        "a",
        &props(&[("title", text("same"))]),
    )
    .unwrap();
    graph::merge_node(
        &mut b,
        &catalog,
        "Ticket",
        "b",
        &props(&[("title", text("same"))]),
    )
    .unwrap();
    a.commit().unwrap();
    b.commit().unwrap();
}

#[test]
fn rollback_and_same_transaction_rewrites_leave_exact_keys() {
    let (_dir, _res, db, catalog) = setup();
    let id = ticket(&catalog).fulltext[0].id;

    let mut txn = db.begin();
    graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("gone"))]),
    )
    .unwrap();
    assert!(!txn
        .scan_prefix(Cf::Idx, &index_prefix(id))
        .unwrap()
        .is_empty());
    drop(txn);
    assert!(index_keys(&db, id).is_empty());

    let mut txn = db.begin();
    graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("a b"))]),
    )
    .unwrap();
    let node = graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "t1",
        &props(&[("title", text("b c"))]),
    )
    .unwrap();
    let doomed = graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "t2",
        &props(&[("title", text("z"))]),
    )
    .unwrap();
    graph::detach_delete(&mut txn, doomed).unwrap();
    txn.commit().unwrap();
    let keys: Vec<Vec<u8>> = index_keys(&db, id).into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        keys,
        [
            doc_key(id, node),
            posting_key(id, "b", node),
            posting_key(id, "c", node),
        ]
    );
}

/// What the online build (Task 5) does for one node: read the row for update
/// and write its document from that row, without writing the row.
fn build_node(txn: &mut brainwire_store::txn::Txn, catalog: &Catalog, node: NodeId) {
    let ty = ticket(catalog);
    let index = &ty.fulltext[0];
    txn.get_for_update(Cf::Node, &node.0.to_be_bytes()).unwrap();
    let row = graph::get_node(txn, node).unwrap().unwrap().row;
    let doc = analyze_document(index, ty, &row).unwrap();
    for (term, hits) in &doc.postings {
        txn.put(
            Cf::Idx,
            posting_key(index.id, term, node),
            encode_posting(hits),
        );
    }
    txn.put(Cf::Idx, doc_key(index.id, node), encode_doc(&doc.entry));
}

#[test]
fn a_build_batch_and_a_writer_of_the_same_node_conflict() {
    let (_dir, _res, db, catalog) = setup();
    let id = ticket(&catalog).fulltext[0].id;
    let unbuilt = |name: &str| {
        let node = write(&db, &catalog, name, &[("title", text("old text"))]);
        // As if the node predates the index and the build has not reached it.
        let mut txn = db.begin();
        for (key, _) in txn.scan_prefix(Cf::Idx, &index_prefix(id)).unwrap() {
            if key_node(&key).unwrap() == node {
                txn.delete(Cf::Idx, key);
            }
        }
        txn.commit().unwrap();
        node
    };

    // The build commits first: the in-flight writer conflicts on the
    // document key it read for update, so no `old` posting survives.
    let x = unbuilt("x");
    let mut writer = db.begin();
    graph::merge_node(
        &mut writer,
        &catalog,
        "Ticket",
        "x",
        &props(&[("title", text("new"))]),
    )
    .unwrap();
    let mut build = db.begin();
    build_node(&mut build, &catalog, x);
    build.commit().unwrap();
    assert!(matches!(writer.commit(), Err(TxnError::Conflict)));

    // A writer that removes all text writes no document key; its read for
    // update still makes it conflict with the build.
    let z = unbuilt("z");
    let mut writer = db.begin();
    graph::merge_node(
        &mut writer,
        &catalog,
        "Ticket",
        "z",
        &props(&[("title", Value::Null)]),
    )
    .unwrap();
    let mut build = db.begin();
    build_node(&mut build, &catalog, z);
    build.commit().unwrap();
    assert!(matches!(writer.commit(), Err(TxnError::Conflict)));

    // The writer commits first: the build conflicts on the node row.
    let y = unbuilt("y");
    let mut build = db.begin();
    build_node(&mut build, &catalog, y);
    let mut writer = db.begin();
    graph::merge_node(
        &mut writer,
        &catalog,
        "Ticket",
        "y",
        &props(&[("title", text("new"))]),
    )
    .unwrap();
    writer.commit().unwrap();
    assert!(matches!(build.commit(), Err(TxnError::Conflict)));
    assert!(db
        .begin()
        .get(Cf::Idx, &posting_key(id, "old", y))
        .unwrap()
        .is_none());
}

#[test]
fn detach_delete_reserves_the_row_for_its_full_text_analysis() {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(dir.path(), &resources).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[
        {"label":"Ticket","properties":["title"],"fulltext_fields":["title"]},
        {"label":"Plain","properties":["title"]}]}"#,
    )
    .unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    let title = props(&[("title", text(&"word ".repeat(10_000)))]);
    let reserved = |label: &str| {
        let mut txn = db.begin();
        let node = graph::merge_node(&mut txn, &catalog, label, "n", &title).unwrap();
        let mut total = 0usize;
        graph::detach_delete_with_control::<graph::GraphError>(&mut txn, &catalog, node, |n| {
            total += n;
            Ok(())
        })
        .unwrap();
        total
    };
    assert!(reserved("Ticket") >= reserved("Plain") + 50_000);
}
