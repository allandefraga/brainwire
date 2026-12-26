//! Dates, times and durations on disk: when a store takes the format, who may still open it, and
//! how a replica gets them.

use std::collections::BTreeMap;

use brainwire_core::schema::{Catalog, GraphMapping};
use brainwire_core::temporal::{parse, parse_duration, Kind};
use brainwire_core::value::Value;
use brainwire_store::db::{Database, Resources, StoreConfig, COLUMN_FAMILIES};
use brainwire_store::graph::{check_invariants, get_node, merge_edge, merge_node};
use brainwire_store::replicated_apply::{apply, ApplyError, ApplyLimits, Batch};

type Props = BTreeMap<String, Value>;

fn props(name: &str, value: Value) -> Props {
    BTreeMap::from([(name.to_string(), value)])
}

fn nested() -> Value {
    let read = |kind, text| Value::Temporal(parse(kind, text).unwrap());
    Value::List(vec![
        read(Kind::Date, "0001-01-01"),
        read(
            Kind::DateTime,
            "2026-10-25T02:30:00.123456789+01:00[Europe/Paris]",
        ),
        Value::Map(props(
            "took",
            Value::Temporal(parse_duration("P1M-2DT0.5S").unwrap()),
        )),
    ])
}

fn open(path: &std::path::Path) -> (Database, Catalog) {
    let db = Database::open(path, &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Item","properties":["at"],"indexed_fields":["at"]}],
            "edges":[{"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"}}]}"#,
    )
    .unwrap();
    // Its index takes no format of its own (`extended_index_format.rs`).
    let catalog = db.apply_replica_ontology(&mapping).unwrap();
    (db, catalog)
}

/// A server from before these values: it knows only the plain families.
fn older_server_opens(path: &std::path::Path) -> bool {
    rocksdb::DB::open_cf(&rocksdb::Options::default(), path, COLUMN_FAMILIES).is_ok()
}

#[test]
fn only_a_commit_with_a_temporal_value_turns_the_format_on() {
    let dir = tempfile::tempdir().unwrap();
    let (db, catalog) = open(dir.path());
    let mut txn = db.begin();
    let iso = Value::Str("2026-12-23".into());
    let a = merge_node(&mut txn, &catalog, "Item", "a", &props("at", iso)).unwrap();
    txn.commit().unwrap();
    let mut dropped = db.begin();
    merge_node(&mut dropped, &catalog, "Item", "a", &props("at", nested())).unwrap();
    drop(dropped);
    assert!(!db.has_temporal_format());
    drop(db);
    assert!(older_server_opens(dir.path()));

    // On a relationship, inside a list: the row that needs it may be of either kind.
    let (db, catalog) = open(dir.path());
    let mut txn = db.begin();
    merge_edge(&mut txn, &catalog, a, "NEXT", a, &props("log", nested())).unwrap();
    txn.commit().unwrap();
    assert!(db.has_temporal_format());
    drop(db);
    assert!(!older_server_opens(dir.path()));

    let (db, catalog) = open(dir.path());
    assert!(db.has_temporal_format());
    let mut txn = db.begin();
    merge_node(&mut txn, &catalog, "Item", "a", &props("at", nested())).unwrap();
    txn.commit().unwrap();
    drop(db);
    let (db, _) = open(dir.path());
    let node = get_node(&db.begin(), a).unwrap().unwrap();
    assert!(node.row.columns.values().any(|value| *value == nested()));
    check_invariants(&db).unwrap();
}

#[test]
fn a_replica_gets_them_in_a_batch_older_replicas_refuse() {
    let limits = ApplyLimits::default();
    let (leader_dir, replica_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (leader, catalog) = open(leader_dir.path());
    let (replica, _) = open(replica_dir.path());
    let day = Value::Temporal(parse(Kind::Date, "2026-12-23").unwrap());
    let mut last = None;
    for (value, version) in [
        (Value::Int(1), 1),
        (day.clone(), 2),
        (Value::Null, 1),
        (day, 2),
    ] {
        let mut txn = leader.begin().with_replicated_ids();
        last = Some(merge_node(&mut txn, &catalog, "Item", "a", &props("at", value)).unwrap());
        let batch = txn.prepare_replication(limits).unwrap().unwrap();
        assert_eq!(batch.version, version);
        let bytes = batch.canonical_bytes(limits).unwrap();
        assert_eq!(bytes[4], version);
        let received = Batch::from_canonical_bytes(&bytes, limits).unwrap();
        assert_eq!(received.canonical_bytes(limits).unwrap(), bytes);
        for db in [&leader, &replica] {
            apply(db, &received, limits).unwrap();
            check_invariants(db).unwrap();
        }
    }
    assert!(replica.has_temporal_format());
    let read = |db: &Database| get_node(&db.begin(), last.unwrap()).unwrap().unwrap().row;
    assert_eq!(read(&leader), read(&replica));
    let unknown = Batch {
        version: 3,
        index: 5,
        mutations: vec![],
    };
    assert!(matches!(
        apply(&replica, &unknown, limits),
        Err(ApplyError::UnsupportedVersion(3))
    ));
}
