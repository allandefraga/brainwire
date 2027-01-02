//! An index in the form of v0.46 changes the store's format: an older version would miss rows
//! through it, and write nodes without its entries, which this one would then miss.
use brainwire_core::schema::GraphMapping;
use brainwire_core::value::Value;
use brainwire_store::catalog::{create_index, drop_index, IndexTarget};
use brainwire_store::db::{Database, Resources, StoreConfig, COLUMN_FAMILIES};
use brainwire_store::graph::{check_invariants, merge_node};
use std::collections::BTreeMap;
use std::path::Path;

fn open(path: &Path) -> Database {
    Database::open(path, &Resources::new(StoreConfig::for_tests())).unwrap()
}

fn mapping(indexed: &str) -> GraphMapping {
    let json = format!(
        r#"{{"version":"1","nodes":[{{"label":"Doc","properties":["body"],"indexed_fields":[{indexed}]}}],"edges":[]}}"#
    );
    serde_json::from_str(&json).unwrap()
}

fn body(text: String) -> BTreeMap<String, Value> {
    BTreeMap::from([("body".into(), Value::Str(text))])
}

/// A long text by a transaction and one by a bulk load.
fn write(db: &mut Database, name: &str) {
    let catalog = db.catalog().unwrap().unwrap();
    let mut load = db.bulk_loader(&catalog, &["Doc"], &[], 64 << 20).unwrap();
    load.node("Doc", name, &body("x".repeat(300)), None, false)
        .unwrap();
    let load = load.finish().unwrap();
    db.publish_bulk(load).unwrap();
    let mut txn = db.begin();
    merge_node(&mut txn, &catalog, "Doc", "more", &body("y".repeat(300))).unwrap();
    txn.commit().unwrap();
    check_invariants(db).unwrap();
}

/// Opens the store as a version that knows only the first column families does.
fn older_version(path: &Path) -> Result<(), String> {
    let opened = rocksdb::DB::open_cf(&rocksdb::Options::default(), path, COLUMN_FAMILIES);
    opened.map(drop).map_err(|error| error.to_string())
}

fn assert_refused(path: &Path) {
    let error = older_version(path).unwrap_err();
    assert!(error.contains("scalar_index_v3"), "{error}");
}

#[test]
fn a_store_without_such_an_index_stays_open_to_an_older_version() {
    // No index, and one in the form of before v0.46.
    for indexed in ["", r#""body""#] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(dir.path());
        db.apply_replica_ontology(&mapping(indexed)).unwrap();
        write(&mut db, "a");
        drop(db);
        older_version(dir.path()).unwrap();
        let db = open(dir.path());
        // Nor does a declaration that never commits.
        create_index(&mut db.begin(), "Doc", "other", None, false).unwrap();
        assert!(!db.has_extended_index_format());
        drop(db);
        older_version(dir.path()).unwrap();
    }
}

#[test]
fn a_declaration_that_loses_its_commit_leaves_the_store_open_to_an_older_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.apply_ontology(&mapping("")).unwrap();
    let catalog = db.catalog().unwrap().unwrap();
    let (mut loser, mut winner) = (db.begin(), db.begin());
    create_index(&mut loser, "Doc", "body", None, false).unwrap();
    for txn in [&mut loser, &mut winner] {
        merge_node(txn, &catalog, "Doc", "a", &body("a".into())).unwrap();
    }
    winner.commit().unwrap();
    loser.commit().unwrap_err();
    drop(db);
    older_version(dir.path()).unwrap();
}

/// As a build between v0.45 and v0.46 left it.
#[test]
fn a_store_with_such_an_index_and_no_marker_gets_it_when_it_is_opened() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    db.apply_ontology(&mapping(r#""body""#)).unwrap();
    drop(db);
    let options = rocksdb::Options::default();
    let families = rocksdb::DB::list_cf(&options, dir.path()).unwrap();
    let db = rocksdb::DB::open_cf(&options, dir.path(), families).unwrap();
    db.drop_cf("scalar_index_v3").unwrap();
    drop(db);
    older_version(dir.path()).unwrap();
    assert!(open(dir.path()).has_extended_index_format());
    assert_refused(dir.path());
}

#[test]
fn an_older_version_refuses_the_store_from_the_declaration_of_the_index_on() {
    for by_ontology in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        if by_ontology {
            db.apply_ontology(&mapping(r#""body""#)).unwrap();
        } else {
            db.apply_ontology(&mapping("")).unwrap();
            assert!(!db.has_extended_index_format());
            let mut txn = db.begin();
            create_index(&mut txn, "Doc", "body", Some("i"), false).unwrap();
            txn.commit().unwrap();
        }
        // Still empty, and not built.
        drop(db);
        assert_refused(dir.path());
        let mut db = open(dir.path());
        db.build_pending_indexes().unwrap();
        write(&mut db, "a");
        let copy = dir.path().with_extension("copy");
        db.checkpoint(&copy).unwrap();
        assert_refused(&copy);
        std::fs::remove_dir_all(&copy).unwrap();
        // This version keeps opening it after the index is gone, and the older one does not.
        let target = IndexTarget::Property {
            label: "Doc",
            property: "body",
        };
        let mut txn = db.begin();
        drop_index(&mut txn, target, false).unwrap();
        txn.commit().unwrap();
        db.build_pending_indexes().unwrap();
        drop(db);
        assert_refused(dir.path());
        assert!(open(dir.path()).has_extended_index_format());
    }
}
