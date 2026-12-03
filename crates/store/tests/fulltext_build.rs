//! Online full-text build, drop and audit (Task 5).

use std::collections::BTreeMap;

use brainwire_core::fulltext::Analyzer;
use brainwire_core::ids::NodeId;
use brainwire_core::schema::{Catalog, FulltextIndex, FulltextState, GraphMapping};
use brainwire_core::value::Value;
use brainwire_store::catalog::{drop_index, IndexTarget, INDEX_BATCH};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::fulltext::{
    audit, build_batch, create_fulltext_index, index_prefix, population_percent, posting_key,
};
use brainwire_store::graph::{self, GraphError};
use brainwire_store::txn::{Cf, TxnError};

const MAPPING: &str = r#"{"version":"1","nodes":[{"label":"Ticket",
    "properties":["title","body"]}]}"#;

fn open_at(dir: &std::path::Path, resources: &Resources) -> Database {
    let db = Database::open(dir, resources).unwrap();
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    db.apply_ontology(&mapping).unwrap();
    db
}

fn setup() -> (tempfile::TempDir, Resources, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = open_at(dir.path(), &resources);
    (dir, resources, db)
}

fn catalog(db: &Database) -> Catalog {
    db.catalog().unwrap().unwrap()
}

fn declared(db: &Database) -> FulltextIndex {
    catalog(db).node_type("Ticket").unwrap().fulltext[0].clone()
}

fn create(db: &Database, name: &str, fields: &[&str]) {
    let fields: Vec<String> = fields.iter().map(|f| f.to_string()).collect();
    let mut txn = db.begin();
    create_fulltext_index(
        &mut txn,
        "Ticket",
        name,
        &fields,
        Analyzer::StandardFolding,
        false,
    )
    .unwrap();
    txn.commit().unwrap();
}

fn drop_named(db: &Database, name: &str) {
    let mut txn = db.begin();
    drop_index(&mut txn, IndexTarget::Name(name), false).unwrap();
    txn.commit().unwrap();
}

fn props(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_string(), Value::Str(title.into()))])
}

/// `count` tickets `t0..` with title "ticket number <i>", in one transaction.
fn tickets(db: &Database, count: usize) -> Vec<NodeId> {
    let catalog = catalog(db);
    let mut txn = db.begin();
    let ids = (0..count)
        .map(|i| {
            let title = format!("ticket number n{i}");
            graph::merge_node(
                &mut txn,
                &catalog,
                "Ticket",
                &format!("t{i}"),
                &props(&title),
            )
            .unwrap()
        })
        .collect();
    txn.commit().unwrap();
    ids
}

fn set_title(db: &Database, id: &str, title: &str) {
    let catalog = catalog(db);
    let mut txn = db.begin();
    graph::merge_node(&mut txn, &catalog, "Ticket", id, &props(title)).unwrap();
    txn.commit().unwrap();
}

fn delete(db: &Database, node: NodeId) {
    let mut txn = db.begin();
    graph::detach_delete(&mut txn, node).unwrap();
    txn.commit().unwrap();
}

fn keys(db: &Database, index: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.begin()
        .scan_prefix(Cf::Idx, &index_prefix(index))
        .unwrap()
}

fn documents(db: &Database, index: u32) -> usize {
    let mut prefix = index_prefix(index);
    prefix.push(b'd');
    db.begin().scan_prefix(Cf::Idx, &prefix).unwrap().len()
}

fn percent(db: &Database) -> u8 {
    let catalog = catalog(db);
    let ty = catalog.node_type("Ticket").unwrap();
    population_percent(&db.begin(), ty, &ty.fulltext[0]).unwrap()
}

#[test]
fn the_build_indexes_existing_nodes_in_bounded_batches() {
    let (_dir, _res, db) = setup();
    tickets(&db, 1_000);
    create(&db, "tickets", &["title", "body"]);
    assert_eq!(percent(&db), 0);
    assert!(db.index_step(INDEX_BATCH).unwrap());
    assert_eq!(documents(&db, 0), 256);
    assert_eq!(declared(&db).state, FulltextState::Populating);
    assert!((1..=99).contains(&percent(&db)), "{}", percent(&db));
    db.build_pending_indexes().unwrap();
    assert_eq!(declared(&db).state, FulltextState::Ready);
    assert_eq!(percent(&db), 100);
    assert_eq!(documents(&db, 0), 1_000);
    let report = audit(&db).unwrap();
    assert_eq!((report.indexes, report.documents), (1, 1_000));
    assert_eq!(db.fulltext_stats(0).documents, 1_000);
}

#[test]
fn a_batch_stops_at_65536_posting_keys() {
    let (_dir, _res, db) = setup();
    let catalog = catalog(&db);
    for node in 0..40 {
        let text: Vec<String> = (0..4_000).map(|word| format!("w{node}x{word}")).collect();
        let mut txn = db.begin();
        graph::merge_node(
            &mut txn,
            &catalog,
            "Ticket",
            &format!("t{node}"),
            &props(&text.join(" ")),
        )
        .unwrap();
        txn.commit().unwrap();
    }
    create(&db, "tickets", &["title"]);
    assert!(db.index_step(INDEX_BATCH).unwrap());
    assert_eq!(documents(&db, 0), 17);
    db.build_pending_indexes().unwrap();
    assert_eq!(audit(&db).unwrap().documents, 40);
}

/// The scenario of `writes_during_the_build_equal_a_rebuild`, replayed on
/// `db`; `between` runs after the first 600 tickets exist.
fn scenario(db: &Database, ids: &[NodeId], between: impl FnOnce(&Database)) {
    between(db);
    set_title(db, "t10", "below the cursor rewritten");
    set_title(db, "t500", "above the cursor rewritten");
    delete(db, ids[20]);
    delete(db, ids[550]);
    set_title(db, "fresh", "created during the build");
}

#[test]
fn writes_during_the_build_equal_a_rebuild() {
    let (_dir, _res, db) = setup();
    let ids = tickets(&db, 600);
    scenario(&db, &ids, |db| {
        create(db, "tickets", &["title", "body"]);
        assert!(db.index_step(INDEX_BATCH).unwrap());
        assert_eq!(documents(db, 0), 256);
    });
    db.build_pending_indexes().unwrap();
    assert_eq!(declared(&db).state, FulltextState::Ready);
    audit(&db).unwrap();

    let (_dir2, _res2, fresh) = setup();
    create(&fresh, "tickets", &["title", "body"]);
    let fresh_ids = tickets(&fresh, 600);
    assert_eq!(fresh_ids, ids);
    scenario(&fresh, &fresh_ids, |_| {});
    fresh.build_pending_indexes().unwrap();
    assert_eq!(keys(&db, 0), keys(&fresh, 0));
    assert_eq!(db.fulltext_stats(0), fresh.fulltext_stats(0));
}

#[test]
fn a_conflicting_batch_is_retried() {
    let (_dir, _res, db) = setup();
    let ids = tickets(&db, 10);
    create(&db, "tickets", &["title"]);
    let job = [&b"fulltext-build/"[..], &0u32.to_be_bytes()].concat();
    let mut batch = db.begin();
    build_batch(&mut batch, &job).unwrap();
    set_title(&db, "t3", "rewritten by a writer");
    assert!(matches!(batch.commit(), Err(TxnError::Conflict)));
    assert_eq!(documents(&db, 0), 1, "only the writer's document");
    assert!(db.index_step(INDEX_BATCH).unwrap());
    db.build_pending_indexes().unwrap();
    assert_eq!(declared(&db).state, FulltextState::Ready);
    assert_eq!(audit(&db).unwrap().documents, 10);
    let txn = db.begin();
    assert!(txn
        .get(Cf::Idx, &posting_key(0, "rewritten", ids[3]))
        .unwrap()
        .is_some());
    assert!(txn
        .get(Cf::Idx, &posting_key(0, "n3", ids[3]))
        .unwrap()
        .is_none());
}

#[test]
fn drop_removes_every_key_in_batches_and_the_job_survives_restart() {
    let (dir, resources, db) = setup();
    tickets(&db, 1_000);
    create(&db, "tickets", &["title"]);
    db.build_pending_indexes().unwrap();
    assert_eq!(audit(&db).unwrap().documents, 1_000);
    drop_named(&db, "tickets");
    assert!(db.index_step(INDEX_BATCH).unwrap());
    assert!(!keys(&db, 0).is_empty());
    let job = [&b"fulltext-drop/"[..], &0u32.to_be_bytes()].concat();
    assert!(db.begin().get(Cf::Meta, &job).unwrap().is_some());
    drop(db);
    let db = open_at(dir.path(), &resources);
    db.build_pending_indexes().unwrap();
    assert!(keys(&db, 0).is_empty());
    assert!(db.begin().get(Cf::Meta, &job).unwrap().is_none());
}

#[test]
fn the_build_resumes_after_restart() {
    let (dir, resources, db) = setup();
    tickets(&db, 600);
    create(&db, "tickets", &["title"]);
    assert!(db.index_step(INDEX_BATCH).unwrap());
    drop(db);
    let db = open_at(dir.path(), &resources);
    assert_eq!(documents(&db, 0), 256);
    db.build_pending_indexes().unwrap();
    assert_eq!(declared(&db).state, FulltextState::Ready);
    assert_eq!(audit(&db).unwrap().documents, 600);
}

#[test]
fn audit_reports_a_missing_or_extra_key() {
    let (_dir, _res, db) = setup();
    let ids = tickets(&db, 3);
    create(&db, "tickets", &["title"]);
    db.build_pending_indexes().unwrap();
    audit(&db).unwrap();

    let missing = posting_key(0, "number", ids[1]);
    let value = db.begin().get(Cf::Idx, &missing).unwrap().unwrap();
    let mut txn = db.begin();
    txn.delete(Cf::Idx, missing.clone());
    txn.commit().unwrap();
    let error = audit(&db).unwrap_err();
    assert!(error.contains("tickets"), "{error}");

    let mut txn = db.begin();
    txn.put(Cf::Idx, missing, value.clone());
    txn.put(Cf::Idx, posting_key(0, "absent", ids[2]), value);
    txn.commit().unwrap();
    let error = audit(&db).unwrap_err();
    assert!(error.contains("tickets"), "{error}");
}

#[test]
fn a_writer_holding_an_old_catalog_never_writes_into_a_reused_id() {
    let (_dir, _res, db) = setup();
    tickets(&db, 3);
    create(&db, "old", &["title"]);
    db.build_pending_indexes().unwrap();
    let stale = catalog(&db);
    // In flight across the drop: its catalog dependency conflicts.
    let mut in_flight = db.begin();
    graph::merge_node(&mut in_flight, &stale, "Ticket", "t1", &props("stale text")).unwrap();

    drop_named(&db, "old");
    db.build_pending_indexes().unwrap();
    create(&db, "new", &["body"]);
    assert_eq!(declared(&db).id, 0, "the id is reused after cleanup");
    assert!(matches!(in_flight.commit(), Err(TxnError::Conflict)));

    // Begun after the change: the transaction's catalog refuses the write.
    let mut late = db.begin();
    let error =
        graph::merge_node(&mut late, &stale, "Ticket", "t2", &props("stale text")).unwrap_err();
    assert!(matches!(error, GraphError::Catalog(_)), "{error}");
    drop(late);

    db.build_pending_indexes().unwrap();
    assert_eq!(keys(&db, 0), vec![], "no node has a body");
    audit(&db).unwrap();
}
