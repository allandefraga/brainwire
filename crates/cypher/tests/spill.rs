//! Aggregations, DISTINCT and sorts that outgrow the query budget spill to disk and return
//! exactly the rows an in-memory run returns, in the same order.
use brainwire_core::{acl::ReadVisibility, value::Value};
use brainwire_cypher::{
    configure_spill, execute, spill_bytes, spill_files_created, ExecError, ExecutionLimits,
    LazyRun, Out, QueryAccess, QueryMemoryPool, QueryTransaction, RunOutput,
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

/// Runs `query` as a client does: rows come one by one if the result is on disk.
fn streamed(
    db: &Database,
    budget: usize,
    timeout: Option<Duration>,
    reader: Option<&str>,
    query: &str,
    mut row: impl FnMut(Vec<Out>) -> bool,
) -> Result<(), ExecError> {
    spill_dir();
    let limits = ExecutionLimits {
        memory_bytes: budget,
        timeout,
    };
    let pool = Arc::new(QueryMemoryPool::new(budget));
    let mut tx = QueryTransaction::begin_with_pool(db, limits, Arc::clone(&pool))?;
    if let Some(reader) = reader {
        tx = tx.with_read_visibility(ReadVisibility {
            principals: vec![reader.into()],
            ..Default::default()
        })?;
    }
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let run = tx.run_lazy_with_access(
        query,
        &BTreeMap::new(),
        access,
        &mut |_| true,
        &mut |values, _| row(values),
    )?;
    match run {
        LazyRun::Streamed => {}
        LazyRun::Output(RunOutput::Ready(output)) => {
            output.rows.into_iter().all(&mut row);
        }
        LazyRun::Output(RunOutput::Stream(mut rows)) => {
            while rows.remaining() > 0 {
                tx.fetch(&mut rows, 1000)?.into_iter().all(&mut row);
            }
        }
    }
    drop(tx);
    assert!(pool.usage().peak_bytes <= budget, "{query}");
    assert_eq!(pool.usage().reserved_bytes, 0, "{query}");
    Ok(())
}

fn same_when_streamed(db: &Database, budget: usize, reader: Option<&str>, query: &str) {
    let collect = |budget| {
        let mut rows = vec![];
        streamed(db, budget, None, reader, query, |row| {
            rows.push(row);
            true
        })
        .unwrap_or_else(|e| panic!("{query}: {e}"));
        rows
    };
    let expected = collect(1 << 30);
    let files = spill_files_created();
    assert!(!expected.is_empty(), "{query}");
    assert!(collect(budget) == expected, "{query}: rows differ");
    assert!(spill_files_created() > files, "{query}: did not spill");
}

#[test]
fn results_larger_than_the_budget_are_sorted_and_streamed_from_disk() {
    let (_serial, _directory, db) = store();
    const ROWS: &str = "UNWIND range(0, 399) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i ";
    for tail in [
        // Ties keep the order of the scan.
        "RETURN i % 10 AS k, i ORDER BY k DESC",
        "RETURN toString(i) AS s, i * 2 AS n ORDER BY s SKIP 70000",
        "RETURN i ORDER BY i % 1000, i DESC SKIP 10 LIMIT 120000",
        "RETURN DISTINCT i % 150000 AS k",
        "RETURN i % 100000 AS k, count(*) AS c, collect(i) AS all",
        "RETURN i % 100000 AS k, max(i) AS m ORDER BY m DESC",
        // The sort is not the last step.
        "WITH i ORDER BY i % 7, i WHERE i % 2 = 0 RETURN i, i + 1 AS next",
        "WITH i ORDER BY i % 7, i UNWIND [i, -i] AS x RETURN x",
        "WITH i ORDER BY i % 7, i WITH i % 3000 AS k, collect(i)[0..4] AS first RETURN k, first",
        "RETURN i LIMIT 150000",
    ] {
        same_when_streamed(&db, SMALL, None, &format!("{ROWS}{tail}"));
    }
    // So little memory that the runs need more than one merge pass.
    same_when_streamed(
        &db,
        2 << 20,
        None,
        &format!("{ROWS}RETURN i % 10 AS k, i ORDER BY k DESC"),
    );
    no_files_left();
}

/// A budget too small for the merge buffers still serves a small top-k, in memory.
/// Lists that each fit, and not together: one at a time is in memory.
#[test]
fn grouped_lists_larger_than_the_budget_together_are_read_one_by_one() {
    let (_serial, _directory, db) = store();
    let mut groups = 0;
    streamed(
        &db,
        4_000_000,
        None,
        None,
        "UNWIND range(0, 249) AS a UNWIND range(0, 249) AS b \
         WITH a * 250 + b AS i RETURN i % 50 AS k, collect(i) AS ids",
        |row| {
            let [Out::Value(Value::Int(k)), Out::Value(Value::List(ids))] = row.as_slice() else {
                panic!("{row:?}");
            };
            assert_eq!(*k, groups);
            let expected: Vec<_> = (0..1250).map(|n| Value::Int(n * 50 + k)).collect();
            assert_eq!(*ids, expected);
            groups += 1;
            true
        },
    )
    .unwrap();
    assert_eq!(groups, 50);
    no_files_left();
}

#[test]
fn a_small_top_k_drops_rows_instead_of_spilling_them() {
    let (_serial, _directory, db) = store();
    let query = "UNWIND range(0, 99) AS a UNWIND range(1, 100) AS b \
                 RETURN toString(a * 100 + b) AS s ORDER BY s DESC LIMIT 2";
    let expected = run(&db, 1 << 30, None, query).unwrap();
    let files = spill_files_created();
    assert_eq!(run(&db, 64 << 10, None, query).unwrap(), expected);
    assert_eq!(spill_files_created(), files);
}

#[test]
fn a_sort_on_disk_keeps_the_readers_rows_only() {
    let (_serial, _directory, db) = store();
    db.apply_ontology(
        &serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
            .unwrap(),
    )
    .unwrap();
    let run = |query: &str| execute(&db, query, &BTreeMap::new()).unwrap();
    run("UNWIND range(1, 60000) AS i CREATE (:Customer {entity_id: 'c' + i, name: 'n' + (i % 3000)})");
    for (from, to, reader) in [(1, 20000, "ana"), (20001, 40000, "rui")] {
        let entries: Vec<String> = (from..=to)
            .map(|i| format!("{{label:'Customer',entityId:'c{i}',allow:['{reader}'],deny:[]}}"))
            .collect();
        for entries in entries.chunks(500) {
            run(&format!(
                "CALL db.setNodeAcls([{}]) YIELD updated RETURN updated",
                entries.join(",")
            ));
        }
    }
    let query = "MATCH (c:Customer) RETURN c, c.name AS name ORDER BY name";
    same_when_streamed(&db, SMALL, Some("ana"), query);
    let mut rows = 0;
    streamed(&db, SMALL, None, Some("ana"), query, |row| {
        let Out::Node(node) = &row[0] else {
            panic!("{row:?}")
        };
        let brainwire_core::value::Value::Str(id) = &node.props["entity_id"] else {
            panic!("{row:?}")
        };
        assert!(id[1..].parse::<u32>().unwrap() <= 20000, "{id}");
        rows += 1;
        true
    })
    .unwrap();
    assert_eq!(rows, 20000);
    no_files_left();
}

#[test]
fn a_sort_that_is_stopped_or_times_out_leaves_no_files() {
    let (_serial, _directory, db) = store();
    let query = "UNWIND range(0, 1999) AS a UNWIND range(1, 500) AS b RETURN a * 500 + b AS i ORDER BY i % 10";
    let mut rows = 0;
    streamed(&db, SMALL, None, None, query, |_| {
        rows += 1;
        assert!(spill_bytes() > 0, "the result is read from disk");
        rows < 5
    })
    .unwrap();
    assert_eq!(rows, 5);
    no_files_left();
    let error = streamed(
        &db,
        SMALL,
        Some(Duration::from_millis(50)),
        None,
        query,
        |_| true,
    )
    .unwrap_err();
    assert!(matches!(error, ExecError::TimedOut), "{error}");
    assert_eq!(spill_bytes(), 0);
    no_files_left();
}

/// Groups of several megabytes go to disk in pieces.
#[test]
fn spilled_groups_of_megabytes_match_in_memory() {
    let (_serial, _directory, db) = store();
    let rows = "UNWIND range(0, 199) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i WITH i, toString(i) + '-0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789' AS s";
    for returns in [
        "WITH i % 3 AS k, collect(s) AS l, count(DISTINCT i % 20000) AS d RETURN k, size(l) AS n, l[0] AS first, l[30000] AS later, d",
        "RETURN i % 4 AS k, collect(DISTINCT s)[20000..20003] AS c, min(s) AS lo, avg(i) AS a",
        "RETURN i % 4 AS k, count(DISTINCT s) AS n, max(DISTINCT s) AS hi, sum(i) AS t",
        "WITH i, s ORDER BY i % 7 RETURN i % 2 AS k, stDev(i) AS sd, percentileDisc(i, 0.9) AS p, collect(s)[7] AS c",
    ] {
        same_as_in_memory(&db, 4 * SMALL, &format!("{rows} {returns}"));
    }
    no_files_left();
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
fn lists_of_parallel_workers_are_counted_once_when_they_merge() {
    let (_serial, _directory, db) = store();
    db.apply_ontology(
        &serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
            .unwrap(),
    )
    .unwrap();
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run(
        "UNWIND range(1, 60000) AS i CREATE (:Customer {entity_id: 'customer-' + i, segment: i % 50})",
        &BTreeMap::new(),
    )
    .unwrap();
    tx.commit().unwrap();
    // One list of about 27 MB. The result holds it twice for a moment; its merge must not add to that.
    let long = "x".repeat(400);
    let lists = [
        format!("MATCH (c:Customer) RETURN size(collect('{long}' + c.entity_id)) AS n"),
        format!(
            "MATCH (c:Customer) WITH c.segment AS k, collect('{long}' + c.entity_id) AS ids \
             RETURN k, size(ids) AS n, ids[0] AS first, ids[-1] AS last ORDER BY k"
        ),
    ];
    for query in &lists {
        let expected = run(&db, 1 << 30, None, query).unwrap();
        assert_eq!(run(&db, 56 << 20, None, query).unwrap(), expected);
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
    // One list larger than the budget is still refused, by name, and leaves nothing behind.
    let error = run(
        &db,
        SMALL,
        None,
        "UNWIND range(0, 599) AS a UNWIND range(1, 500) AS b WITH a * 500 + b AS i RETURN i % 7 AS k, collect(i) AS all",
    )
    .unwrap_err();
    assert!(matches!(error, ExecError::ListTooLarge { .. }), "{error}");
    no_files_left();
}

#[test]
fn where_a_sum_of_floats_spills_does_not_show_the_hidden_nodes() {
    // Enough of them for the label to be shared out.
    let answers = [0, 60000].map(|hidden| {
        let (_serial, _directory, db) = store();
        db.apply_ontology(
            &serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap(),
        )
        .unwrap();
        let run = |query: &str| execute(&db, query, &BTreeMap::new()).unwrap();
        run("UNWIND range(1, 3000) AS i CREATE (:Customer {entity_id: 'c' + i, segment: i % 11})");
        let entries: Vec<String> = (1..=3000)
            .map(|i| format!("{{label:'Customer',entityId:'c{i}',allow:['ana'],deny:[]}}"))
            .collect();
        for entries in entries.chunks(500) {
            run(&format!(
                "CALL db.setNodeAcls([{}]) YIELD updated RETURN updated",
                entries.join(",")
            ));
        }
        if hidden > 0 {
            run(&format!(
                "UNWIND range(1, {hidden}) AS i CREATE (:Customer {{entity_id: 'h' + i, segment: 1}})"
            ));
        }
        ["sum", "avg"].map(|adds| {
            let query = format!(
                "MATCH (c:Customer) UNWIND range(1, 250) AS i WITH c, \
                 {adds}(1.0 / (i + c.segment)) AS s, count(DISTINCT i) AS n \
                 RETURN c.entity_id AS id, s, n ORDER BY id"
            );
            let before = spill_files_created();
            let mut rows = vec![];
            streamed(&db, SMALL, None, Some("ana"), &query, |row| {
                rows.push(format!("{row:?}"));
                true
            })
            .unwrap();
            assert!(spill_files_created() > before);
            assert_eq!(rows.len(), 3000);
            rows
        })
    });
    assert_eq!(answers[0], answers[1]);
    no_files_left();
}
