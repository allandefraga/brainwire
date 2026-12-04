//! In-memory full-text corpus statistics (Task 4).

use std::collections::BTreeMap;
use std::sync::Barrier;

use brainwire_core::fulltext::MAX_FIELD_TOKENS;
use brainwire_core::ids::NodeId;
use brainwire_core::schema::{Catalog, FulltextIndex, GraphMapping};
use brainwire_core::value::Value;
use brainwire_store::catalog::{drop_index, IndexTarget};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::fulltext::{index_prefix, posting_key, recount, FieldStats, IndexStats};
use brainwire_store::graph;
use brainwire_store::replicated_apply::{
    applied_state, apply, ApplyError, ApplyLimits, Batch, Mutation,
};
use brainwire_store::txn::{Cf, TxnError};

const MAPPING: &str = r#"{"version":"1","nodes":[{"label":"Ticket",
    "properties":["title","body","priority"],
    "fulltext_fields":["title","body"]}]}"#;

fn mapping() -> GraphMapping {
    serde_json::from_str(MAPPING).unwrap()
}

fn open() -> (tempfile::TempDir, Resources, Database, Catalog) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(dir.path(), &resources).unwrap();
    let catalog = db.apply_ontology(&mapping()).unwrap();
    (dir, resources, db, catalog)
}

fn open_plain() -> (tempfile::TempDir, Resources, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(dir.path(), &resources).unwrap();
    (dir, resources, db)
}

fn index(catalog: &Catalog) -> FulltextIndex {
    catalog.node_type("Ticket").unwrap().fulltext[0].clone()
}

fn props(pairs: &[(&str, &str)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
        .collect()
}

fn write(db: &Database, catalog: &Catalog, id: &str, pairs: &[(&str, &str)]) {
    let mut txn = db.begin();
    graph::merge_node(&mut txn, catalog, "Ticket", id, &props(pairs)).unwrap();
    txn.commit().unwrap();
}

fn stats(documents: u64, truncated: u64, fields: [(u64, u64); 2]) -> IndexStats {
    IndexStats {
        documents,
        truncated,
        fields: fields
            .iter()
            .map(|&(documents, length)| FieldStats { documents, length })
            .collect(),
    }
}

fn assert_matches_recount(db: &Database, index: &FulltextIndex) {
    assert_eq!(
        db.fulltext_stats(index.id),
        recount(&db.begin(), index).unwrap()
    );
}

#[test]
fn commits_apply_and_rollbacks_discard() {
    let (_dir, _res, db, catalog) = open();
    let index = index(&catalog);
    let id = index.id;
    assert_eq!(db.fulltext_stats(id), stats(0, 0, [(0, 0), (0, 0)]));
    write(
        &db,
        &catalog,
        "a",
        &[("title", "one two"), ("body", "x y z")],
    );
    write(&db, &catalog, "b", &[("title", "three")]);
    write(&db, &catalog, "c", &[("body", "four five")]);
    // A node without text is not a document.
    write(&db, &catalog, "d", &[("priority", "high")]);
    assert_eq!(db.fulltext_stats(id), stats(3, 0, [(2, 3), (2, 5)]));

    // An edit adjusts only its own deltas.
    write(&db, &catalog, "a", &[("title", "one")]);
    assert_eq!(db.fulltext_stats(id), stats(3, 0, [(2, 2), (2, 5)]));
    // An unrelated change stages nothing.
    write(&db, &catalog, "a", &[("priority", "low")]);
    assert_eq!(db.fulltext_stats(id), stats(3, 0, [(2, 2), (2, 5)]));

    // A delete subtracts.
    let mut txn = db.begin();
    let c = graph::find_by_entity_id(&txn, "c", None).unwrap()[0];
    graph::detach_delete(&mut txn, c).unwrap();
    txn.commit().unwrap();
    assert_eq!(db.fulltext_stats(id), stats(2, 0, [(2, 2), (1, 3)]));
    assert_matches_recount(&db, &index);

    // A dropped transaction leaves the stats unchanged; its own reads see its writes.
    let before = db.fulltext_stats(id);
    let mut txn = db.begin();
    graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "e",
        &props(&[("title", "new doc")]),
    )
    .unwrap();
    assert_eq!(txn.fulltext_stats(id), stats(3, 0, [(3, 4), (1, 3)]));
    assert_eq!(db.fulltext_stats(id), before);
    drop(txn);
    assert_eq!(db.fulltext_stats(id), before);

    // A conflicting transaction leaves the stats unchanged.
    let mut first = db.begin();
    let mut second = db.begin();
    graph::merge_node(
        &mut first,
        &catalog,
        "Ticket",
        "b",
        &props(&[("title", "a b c")]),
    )
    .unwrap();
    graph::merge_node(
        &mut second,
        &catalog,
        "Ticket",
        "b",
        &props(&[("title", "q")]),
    )
    .unwrap();
    first.commit().unwrap();
    let after_first = db.fulltext_stats(id);
    assert_eq!(after_first, stats(2, 0, [(2, 4), (1, 3)]));
    assert!(matches!(second.commit(), Err(TxnError::Conflict)));
    assert_eq!(db.fulltext_stats(id), after_first);
    assert_matches_recount(&db, &index);
}

#[test]
fn truncated_count_matches_flagged_documents() {
    let (_dir, _res, db, catalog) = open();
    let index = index(&catalog);
    let long = "w ".repeat(MAX_FIELD_TOKENS + 1);
    write(&db, &catalog, "a", &[("body", &long)]);
    write(&db, &catalog, "b", &[("body", &long)]);
    write(&db, &catalog, "c", &[("body", "short")]);
    let max = MAX_FIELD_TOKENS as u64;
    assert_eq!(
        db.fulltext_stats(index.id),
        stats(3, 2, [(0, 0), (3, 2 * max + 1)])
    );
    write(&db, &catalog, "a", &[("body", "short again")]);
    assert_eq!(db.fulltext_stats(index.id).truncated, 1);
    assert_matches_recount(&db, &index);
}

#[test]
fn disjoint_concurrent_writers_never_conflict_and_stats_equal_a_recount() {
    let (_dir, _res, db, catalog) = open();
    let index = index(&catalog);
    let barrier = Barrier::new(8);
    std::thread::scope(|scope| {
        for thread in 0..8 {
            let (db, catalog, barrier) = (&db, &catalog, &barrier);
            scope.spawn(move || {
                barrier.wait();
                for n in 0..200 {
                    let title = "word ".repeat(1 + (thread * 200 + n) % 7);
                    let body = format!("thread {thread} doc {n}");
                    let mut txn = db.begin();
                    let pairs = [("title", title.as_str()), ("body", body.as_str())];
                    graph::merge_node(
                        &mut txn,
                        catalog,
                        "Ticket",
                        &format!("{thread}-{n}"),
                        &props(&pairs),
                    )
                    .unwrap();
                    txn.commit().expect("disjoint writers never conflict");
                }
            });
        }
    });
    let expected_title: u64 = (0..1600u64).map(|i| 1 + i % 7).sum();
    assert_eq!(
        db.fulltext_stats(index.id),
        stats(1600, 0, [(1600, expected_title), (1600, 1600 * 4)])
    );
    assert_matches_recount(&db, &index);
}

#[test]
fn stats_are_rebuilt_on_open_and_from_a_checkpoint() {
    let (dir, res, db, catalog) = open();
    let index = index(&catalog);
    let long = "w ".repeat(MAX_FIELD_TOKENS + 1);
    write(&db, &catalog, "a", &[("title", "one two"), ("body", &long)]);
    write(&db, &catalog, "b", &[("title", "three")]);
    let before = db.fulltext_stats(index.id);
    assert_eq!(before.documents, 2);
    let checkpoint = dir.path().with_extension("checkpoint");
    db.checkpoint_with_sequence(&checkpoint).unwrap();
    write(&db, &catalog, "c", &[("title", "after checkpoint")]);
    let latest = db.fulltext_stats(index.id);
    drop(db);

    let db = Database::open(dir.path(), &res).unwrap();
    assert_eq!(db.fulltext_stats(index.id), latest);
    assert_matches_recount(&db, &index);
    let copy = Database::open(&checkpoint, &res).unwrap();
    assert_eq!(copy.fulltext_stats(index.id), before);
    assert_matches_recount(&copy, &index);
    drop(copy);
    std::fs::remove_dir_all(&checkpoint).unwrap();
}

#[test]
fn replication_refuses_full_text_like_typed_properties() {
    let (_ldir, _lres, leader, catalog) = open();
    let (_fdir, _fres, follower) = open_plain();
    let limits = ApplyLimits::default();
    // A leader write maintaining an index cannot be prepared.
    let mut txn = leader.begin().with_replicated_ids();
    graph::merge_node(
        &mut txn,
        &catalog,
        "Ticket",
        "a",
        &props(&[("title", "one")]),
    )
    .unwrap();
    let error = txn.prepare_replication(limits).unwrap_err();
    assert!(error.to_string().contains("full-text"), "{error}");

    // Nor is a batch carrying a full-text key, declaration or catalog applied.
    let leader_catalog = leader.begin().get(Cf::Meta, b"catalog").unwrap().unwrap();
    let decl = leader
        .begin()
        .scan_prefix(Cf::Meta, b"fulltext-decl/")
        .unwrap()
        .remove(0);
    let posting = leader
        .begin()
        .scan_prefix(Cf::Idx, &index_prefix(index(&catalog).id))
        .unwrap();
    assert!(posting.is_empty(), "nothing was written");
    let mutation = |cf: &str, key: &[u8], value: &[u8]| Batch {
        version: 1,
        index: 1,
        mutations: vec![Mutation {
            cf: cf.into(),
            key: key.to_vec(),
            value: Some(value.to_vec()),
        }],
    };
    for batch in [
        mutation("idx", &posting_key(0, "one", NodeId(1)), b"x"),
        mutation("meta", &decl.0, &decl.1),
        mutation("meta", b"catalog", &leader_catalog),
    ] {
        let error = apply(&follower, &batch, limits).unwrap_err();
        assert!(
            matches!(error, ApplyError::Invalid(m) if m.contains("full-text")),
            "{error}"
        );
        assert_eq!(applied_state(&follower).unwrap(), None);
    }
}

#[test]
fn drop_removes_the_stats() {
    let (_dir, _res, db, catalog) = open();
    let index = index(&catalog);
    write(&db, &catalog, "a", &[("title", "one")]);
    assert_eq!(db.fulltext_stats(index.id).documents, 1);
    let mut txn = db.begin();
    drop_index(&mut txn, IndexTarget::Name(&index.name), false).unwrap();
    assert_eq!(txn.fulltext_stats(index.id), IndexStats::default());
    assert_eq!(db.fulltext_stats(index.id).documents, 1);
    txn.commit().unwrap();
    assert_eq!(db.fulltext_stats(index.id), IndexStats::default());
    // A writer holding the old catalog is refused, so the dropped id stays gone.
    let mut txn = db.begin();
    let stale = props(&[("title", "stale catalog")]);
    assert!(graph::merge_node(&mut txn, &catalog, "Ticket", "b", &stale).is_err());
    drop(txn);
    assert_eq!(db.fulltext_stats(index.id), IndexStats::default());
}
