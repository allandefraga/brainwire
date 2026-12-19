//! A write statement over many rows reads past the block cache; small writes and
//! queries keep filling it.
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

const NODES: i64 = 20_000;

fn run(db: &Database, query: &str) -> brainwire_cypher::QueryOutput {
    execute(db, query, &BTreeMap::new()).unwrap()
}

/// A flushed store of `NODES` nodes with 1 KiB bodies, and the shared resources.
fn flushed() -> (tempfile::TempDir, Resources, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig {
        cache_bytes: 256 << 20,
        ..StoreConfig::for_tests()
    });
    let db = Database::open(dir.path(), &resources).unwrap();
    let schema: GraphMapping =
        serde_json::from_str(r#"{"version":"1","nodes":[{"label":"Item"}],"edges":[]}"#).unwrap();
    db.apply_ontology(&schema).unwrap();
    for start in (0..NODES).step_by(5_000) {
        run(
            &db,
            &format!(
                "UNWIND range({start}, {}) AS i MERGE (n:Item {{entity_id: 'i' + toString(i)}}) SET n.body = '{}'",
                start + 4_999,
                "x".repeat(1024)
            ),
        );
    }
    db.flush_all().unwrap();
    (dir, resources, db)
}

fn merge(db: &Database, from: i64, to: i64) {
    run(
        db,
        &format!("UNWIND range({from}, {to}) AS i MERGE (n:Item {{entity_id: 'i' + toString(i)}}) SET n.seen = true"),
    );
}

#[test]
fn a_large_write_batch_leaves_the_cache_to_queries_and_a_small_one_does_not() {
    // The bodies compress to almost nothing, so cache usage is a poor gauge here (and
    // memtables share the cache); the data-block counters tell the two apart.
    let (_dir, resources, db) = flushed();
    let (h0, m0) = {
        let s = db.block_cache_stats();
        (s.data_hits, s.data_misses)
    };
    merge(&db, 0, NODES - 1);
    let s = db.block_cache_stats();
    let (bulk_hits, bulk_misses) = (s.data_hits - h0, s.data_misses - m0);
    // Every node and key was read once from disk and none was kept for a second read.
    assert!(
        bulk_misses > 10 * bulk_hits.max(1),
        "bulk: {bulk_hits} hits, {bulk_misses} misses"
    );

    // 900 rows is under the threshold: reads fill the cache like a query's, so the pk and
    // node blocks of neighbouring keys hit.
    let (_dir2, _resources2, db2) = flushed();
    let s = db2.block_cache_stats();
    let (h0, m0) = (s.data_hits, s.data_misses);
    for start in (0..NODES).step_by(900) {
        merge(&db2, start, (start + 899).min(NODES - 1));
    }
    let s = db2.block_cache_stats();
    let (small_hits, small_misses) = (s.data_hits - h0, s.data_misses - m0);
    assert!(
        small_hits > 5 * small_misses,
        "small: {small_hits} hits, {small_misses} misses"
    );

    // A query point read caches, and db.memory() reports the counters.
    let q = |db: &Database| {
        run(db, "CALL db.memory() YIELD blockCacheDataHits, blockCacheDataMisses, blockCacheUsageBytes, blockCacheCapacityBytes RETURN blockCacheDataHits, blockCacheDataMisses, blockCacheUsageBytes, blockCacheCapacityBytes").rows[0].clone()
    };
    let before_row = q(&db);
    let before_usage = resources.memory_usage().0;
    run(
        &db,
        "UNWIND range(0, 999) AS i MATCH (n:Item {entity_id: 'i' + toString(i)}) RETURN n.body",
    );
    assert!(
        resources.memory_usage().0 > before_usage,
        "a query read did not cache"
    );
    let after_row = q(&db);
    let n = |row: &[Out], i: usize| match &row[i] {
        Out::Value(Value::Int(n)) => *n,
        other => panic!("{other:?}"),
    };
    assert!(
        n(&after_row, 1) > n(&before_row, 1),
        "no new data-block misses"
    );
    assert_eq!(n(&after_row, 3), 256 << 20);
    assert!(n(&after_row, 2) > 0);
}
