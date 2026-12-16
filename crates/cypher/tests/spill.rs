//! Aggregations and DISTINCT that outgrow the query budget spill to disk and return exactly
//! the rows an in-memory run returns, in the same order.
use brainwire_cypher::{
    configure_spill, spill_bytes, spill_files_created, ExecError, ExecutionLimits, Out,
    QueryMemoryPool, QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::{
    collections::BTreeMap, path::PathBuf, sync::Arc, sync::Mutex, sync::Once, time::Duration,
};

const SMALL: usize = 4 << 20;
/// Tests share one spill directory; run them one at a time so each sees only its files.
static SERIAL: Mutex<()> = Mutex::new(());

fn spill_dir() -> PathBuf {
    static ONCE: Once = Once::new();
    let dir = std::env::temp_dir().join(format!("brainwire-spill-test-{}", std::process::id()));
    ONCE.call_once(|| configure_spill(dir.clone(), 4 << 30).unwrap());
    dir
}

fn store() -> (
    std::sync::MutexGuard<'static, ()>,
    tempfile::TempDir,
    Database,
) {
    let guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    (guard, directory, db)
}

fn run(
    db: &Database,
    budget: usize,
    timeout: Option<Duration>,
    query: &str,
) -> Result<Vec<Vec<Out>>, ExecError> {
    spill_dir();
    let limits = ExecutionLimits {
        memory_bytes: budget,
        timeout,
    };
    let pool = Arc::new(QueryMemoryPool::new(budget));
    let mut tx = QueryTransaction::begin_with_pool(db, limits, Arc::clone(&pool))?;
    let rows = tx.run(query, &BTreeMap::new()).map(|output| output.rows);
    drop(tx);
    assert!(
        pool.usage().peak_bytes <= budget,
        "{query}: memory ceiling exceeded"
    );
    assert_eq!(pool.usage().reserved_bytes, 0, "{query}");
    rows
}

fn no_files_left() {
    let left: Vec<_> = std::fs::read_dir(spill_dir())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(left.is_empty(), "spill files left: {left:?}");
}

fn same_as_in_memory(db: &Database, budget: usize, query: &str) {
    let expected = run(db, 1 << 30, None, query).unwrap();
    let before = spill_bytes();
    let files = spill_files_created();
    let spilled = run(db, budget, None, query).unwrap_or_else(|e| panic!("{query}: {e}"));
    assert!(!expected.is_empty(), "{query}");
    assert_eq!(spilled, expected, "{query}");
    assert_eq!(spill_bytes(), before);
    assert!(spill_files_created() > files, "{query}: did not spill");
}

#[test]
fn spilled_aggregates_match_in_memory() {
    let (_serial, _directory, db) = store();
    // Without spill space these are refused at the small budget.
    for query in [
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 40000 AS k, count(*) AS c, sum(i) AS s, min(i) AS lo, max(toString(i)) AS hi, avg(i) AS a ORDER BY hi DESC, k SKIP 2 LIMIT 20",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 500 AS k, collect(i)[0..3] AS some ORDER BY k DESC LIMIT 5",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 50000 AS k, count(*) AS c ORDER BY c DESC, k LIMIT 5",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 70001 AS k, sum(i) AS s ORDER BY s DESC SKIP 3 LIMIT 7",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 500 AS k, count(DISTINCT i % 7) AS d, collect(DISTINCT i % 3) AS c, percentileDisc(i, 0.5) AS p, stDev(i) AS sd",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i WITH i % 60000 AS k, count(*) AS c WHERE k % 100 = 0 RETURN k, c",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN DISTINCT i % 150000 AS k ORDER BY k DESC LIMIT 10",
        "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i WITH DISTINCT i % 170000 AS k WHERE k % 50 = 0 RETURN k SKIP 5 LIMIT 3000",
    ] {
        same_as_in_memory(&db, SMALL, query);
    }
    no_files_left();
}

#[test]
fn spilled_parallel_label_scan_matches_in_memory() {
    let (_serial, _directory, db) = store();
    db.apply_ontology(
        &serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
            .unwrap(),
    )
    .unwrap();
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run(
        "UNWIND range(1, 60000) AS i CREATE (:Customer {entity_id: 'c' + i, name: 'n' + (i % 3000), \
         segment: i % 11})",
        &BTreeMap::new(),
    )
    .unwrap();
    tx.commit().unwrap();
    for query in [
        "MATCH (c:Customer) RETURN c.name AS k, count(c) AS n, count(c.missing) AS absent, collect(c.entity_id)[0..2] AS ids ORDER BY k LIMIT 10",
        "MATCH (c:Customer) RETURN c.name AS name, count(*) AS n, collect(c.entity_id)[0..2] AS s ORDER BY name LIMIT 10",
        "MATCH (c:Customer) RETURN c.name AS name, count(*) AS n, min(c.segment) AS m \
         ORDER BY m DESC, name LIMIT 5",
    ] {
        same_as_in_memory(&db, 4 << 20, query);
    }
    no_files_left();
}

#[test]
fn a_spilling_query_stays_bounded_by_its_deadline_and_leaves_no_files() {
    let (_serial, _directory, db) = store();
    let error = run(
        &db,
        SMALL,
        Some(Duration::from_millis(50)),
        "UNWIND range(0, 9999) AS a UNWIND range(1, 5000) AS b WITH a * 500 + b AS i RETURN i AS k, count(*) AS c ORDER BY c DESC LIMIT 5",
    )
    .unwrap_err();
    assert!(matches!(error, ExecError::TimedOut), "{error}");
    no_files_left();
    // A result too large for the budget is still refused, and leaves nothing behind.
    let error = run(
        &db,
        SMALL,
        None,
        "UNWIND range(0, 599) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 7 AS k, collect(i) AS all",
    )
    .unwrap_err();
    assert!(matches!(error, ExecError::MemoryLimit { .. }), "{error}");
    no_files_left();
}
