//! The first vector index changes the store's format, and says so to older versions.
use brainwire_core::schema::{GraphMapping, VectorIndex};
use brainwire_core::vector::Similarity;
use brainwire_store::catalog::{drop_index, IndexTarget};
use brainwire_store::db::{Database, Resources, StoreConfig, COLUMN_FAMILIES};
use brainwire_store::graph::GraphError;
use brainwire_store::replicated_apply::{self, ApplyLimits, Batch, Mutation};
use brainwire_store::txn::Txn;
use brainwire_store::vector::create_vector_index;
use std::path::Path;

fn open(path: &Path) -> Database {
    Database::open(path, &Resources::new(StoreConfig::for_tests())).unwrap()
}

fn open_with_doc(path: &Path) -> Database {
    let db = open(path);
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Doc","properties":["embedding"]}],"edges":[]}"#,
    )
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    db
}

fn declare(txn: &mut Txn) -> Result<(), GraphError> {
    let index = VectorIndex {
        id: 0,
        name: "docs".into(),
        property: "embedding".into(),
        dimensions: 2,
        similarity: Similarity::Cosine,
        populating: true,
    };
    create_vector_index(txn, "Doc", index, false)
}

fn create(db: &Database) -> Result<(), GraphError> {
    let mut txn = db.begin();
    declare(&mut txn)?;
    txn.commit()?;
    db.build_pending_indexes()?;
    Ok(())
}

/// Opens the store as a version that knows only the first column families does.
fn opens_in_an_older_version(path: &Path) -> bool {
    rocksdb::DB::open_cf(&rocksdb::Options::default(), path, COLUMN_FAMILIES).is_ok()
}

#[test]
fn an_older_version_opens_the_store_only_without_a_vector_index() {
    let dir = tempfile::tempdir().unwrap();
    drop(open_with_doc(dir.path()));
    assert!(opens_in_an_older_version(dir.path()));
    let db = open(dir.path());
    // Nor does a declaration that never commits.
    declare(&mut db.begin()).unwrap();
    assert!(!db.has_vector_index_format());
    create(&db).unwrap();
    drop(db);
    assert!(!opens_in_an_older_version(dir.path()));
    // Still so after the index is gone; this version keeps opening it.
    let db = open(dir.path());
    let mut txn = db.begin();
    drop_index(&mut txn, IndexTarget::Name("docs"), false).unwrap();
    txn.commit().unwrap();
    db.build_pending_indexes().unwrap();
    drop(db);
    assert!(!opens_in_an_older_version(dir.path()));
    assert!(open(dir.path()).has_vector_index_format());
}

#[test]
fn a_replicated_store_and_a_vector_index_exclude_each_other() {
    let batch = Batch {
        version: 1,
        index: 1,
        mutations: vec![Mutation {
            cf: "meta".into(),
            key: b"test".to_vec(),
            value: Some(vec![1]),
        }],
    };
    let refused = "vector indexes require standalone storage";
    let dir = tempfile::tempdir().unwrap();
    let db = open_with_doc(dir.path());
    create(&db).unwrap();
    let error = replicated_apply::apply(&db, &batch, ApplyLimits::default()).unwrap_err();
    assert!(error.to_string().contains(refused), "{error}");
    let error = db.begin().prepare_replication(ApplyLimits::default());
    assert!(error.unwrap_err().to_string().contains(refused));

    let dir = tempfile::tempdir().unwrap();
    let replica = open_with_doc(dir.path());
    replicated_apply::apply(&replica, &batch, ApplyLimits::default()).unwrap();
    assert!(create(&replica).is_err());
    assert!(!replica.has_vector_index_format());
}
