//! Queries queue for memory instead of failing (docs/query-allocation-guards.md).
use brainwire_core::acl::NodeAcl;
use brainwire_core::value::Value;
use brainwire_cypher::{
    ExecError, ExecutionLimits, Out, QueryAccess, QueryMemoryPool, QueryTransaction, ReadVisibility,
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{find_by_entity_id, set_node_acl};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const POOL: usize = 8 << 20;
/// Holds several times an eighth of the pool before it answers.
const HEAVY: &str = "UNWIND range(1, 20000) AS i WITH collect(i) AS ids RETURN size(ids)";

/// Nodes of the visibility test that its reader sees.
const VISIBLE: i64 = 3_000;

struct Fixture {
    _dir: tempfile::TempDir,
    db: Database,
    pool: Arc<QueryMemoryPool>,
}
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping = r#"{"version":"1","nodes":[{"label":"T"}],"edges":[]}"#;
    db.apply_ontology(&serde_json::from_str(mapping).unwrap())
        .unwrap();
    let pool = Arc::new(QueryMemoryPool::new(POOL));
    pool.set_admission_wait(Duration::from_secs(60));
    Fixture {
        _dir: dir,
        db,
        pool,
    }
}
impl Fixture {
    fn begin(&self, timeout: Option<Duration>) -> QueryTransaction<'_> {
        let limits = ExecutionLimits {
            memory_bytes: POOL,
            timeout,
        };
        QueryTransaction::begin_with_pool(&self.db, limits, Arc::clone(&self.pool)).unwrap()
    }
    fn read(&self, query: &str) -> i64 {
        let out = self
            .begin(None)
            .run(query, &BTreeMap::new())
            .unwrap_or_else(|error| panic!("{query}: {error}"));
        int(&out.rows[0][0])
    }
    /// An open transaction that holds about `bytes` of the pool.
    fn hold(&self, bytes: usize) -> QueryTransaction<'_> {
        let mut open = self.begin(None);
        let text = BTreeMap::from([("t".into(), Value::Str("x".repeat(bytes / 4)))]);
        open.run("RETURN size($t)", &text).unwrap();
        open
    }
}
fn int(out: &Out) -> i64 {
    match out {
        Out::Value(Value::Int(n)) => *n,
        other => panic!("{other:?}"),
    }
}
fn until(what: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(30);
    while !what() {
        assert!(Instant::now() < end, "timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn many_heavy_reads_at_once_are_all_answered_beside_light_reads_and_a_writer() {
    let f = fixture();
    // What one of them needs: the twenty below are far more than the pool.
    assert_eq!(f.read(HEAVY), 20_000);
    assert!(f.pool.usage().peak_bytes > POOL / 8);
    let done = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for index in 0..20 {
            let (f, done) = (&f, &done);
            scope.spawn(move || {
                // Different texts: none is known to be heavy before it runs.
                let query = format!("{HEAVY} + {index}");
                for _ in 0..2 {
                    assert_eq!(f.read(&query), 20_000 + index);
                }
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        let f = &f;
        scope.spawn(move || {
            // Holds more than a heavy share and never needs a slot: a write.
            for index in 0..10 {
                let mut write = f.begin(None);
                write
                    .run(
                        "UNWIND range(1, 2000) AS i CREATE (:T {entity_id: $b + toString(i)})",
                        &BTreeMap::from([("b".into(), Value::Str(format!("{index}-")))]),
                    )
                    .unwrap();
                write.commit().unwrap();
            }
        });
        scope.spawn(move || {
            for _ in 0..200 {
                assert_eq!(f.read("RETURN 1"), 1);
            }
        });
    });
    assert_eq!(done.load(Ordering::SeqCst), 20);
    assert_eq!(f.read("MATCH (n:T) RETURN count(n)"), 20_000);
    let usage = f.pool.usage();
    assert_eq!(
        (usage.reserved_bytes, usage.waits_refused, usage.waiting),
        (0, 0, 0)
    );
}

#[test]
fn light_reads_pass_heavy_ones_that_wait_and_a_client_that_leaves_ends_its_wait() {
    let f = fixture();
    f.read(HEAVY);
    // Room for light queries only.
    let holder = f.hold(POOL * 9 / 10);
    let held = f.pool.usage().reserved_bytes;
    assert!(held > POOL / 2 + POOL / 4, "{held}");
    let gone = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let (f, left) = (&f, Arc::clone(&gone));
        let leaves = scope.spawn(move || {
            let mut query = f.begin(None);
            query.watch_client(left);
            query.run(HEAVY, &BTreeMap::new()).is_err()
        });
        until(|| f.pool.usage().waiting == 1);
        let stays = scope.spawn(move || f.read(HEAVY));
        until(|| f.pool.usage().waiting == 2);
        // A heavy query that waits holds nothing.
        assert_eq!(f.pool.usage().reserved_bytes, held);
        for _ in 0..50 {
            assert_eq!(f.read("RETURN 1"), 1);
        }
        let asked = Instant::now();
        gone.store(true, Ordering::Release);
        assert!(leaves.join().unwrap());
        assert!(asked.elapsed() < Duration::from_secs(2));
        assert!(!stays.is_finished());
        drop(holder);
        assert_eq!(stays.join().unwrap(), 20_000);
    });
    let usage = f.pool.usage();
    assert_eq!((usage.reserved_bytes, usage.waits_refused), (0, 1));
    assert!(usage.longest_wait_millis > 0);
}

#[test]
fn time_in_line_is_not_execution_time_but_counts_for_the_clients_own_deadline() {
    let f = fixture();
    f.read(HEAVY);
    let holder = f.hold(POOL * 9 / 10);
    std::thread::scope(|scope| {
        let f = &f;
        let waits = scope.spawn(move || {
            f.begin(Some(Duration::from_secs(5)))
                .run(HEAVY, &BTreeMap::new())
                .is_ok()
        });
        let started = Instant::now();
        let mut own = f
            .begin(None)
            .with_deadline(started + Duration::from_millis(200));
        assert!(matches!(
            own.run(HEAVY, &BTreeMap::new()),
            Err(ExecError::TimedOut)
        ));
        assert!(started.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_secs(6));
        drop(holder);
        assert!(waits.join().unwrap());
    });
}

#[test]
fn a_read_that_sent_a_row_is_never_run_again() {
    let f = fixture();
    let (mut columns, mut rows) = (0, vec![]);
    let holders = [f.hold(POOL / 4), f.hold(POOL / 4)];
    // Streams more than the pool; each row is seen once, in order, and the columns once.
    f.begin(None)
        .run_lazy_with_access(
            "UNWIND range(0, 199) AS a UNWIND range(1, 250) AS b \
             RETURN a * 250 + b AS i, 'a fairly long text for every row' AS t",
            &BTreeMap::new(),
            QueryAccess::UNRESTRICTED,
            &mut |_| {
                columns += 1;
                true
            },
            &mut |row, _| {
                rows.push(int(&row[0]));
                true
            },
        )
        .unwrap();
    assert_eq!(columns, 1);
    assert!(rows.iter().enumerate().all(|(i, v)| *v == i as i64 + 1));
    drop(holders);
}

#[test]
fn a_heavy_read_that_waits_for_slow_ones_does_not_hold_up_the_others() {
    let f = fixture();
    // Needs almost the whole pool, in one list.
    const ALL: &str = "UNWIND range(0, 99) AS a UNWIND range(1, 600) AS b \
                       WITH collect(a * b) AS ids RETURN size(ids)";
    assert_eq!(f.read(ALL), 60_000);
    let peak = f.pool.usage().peak_bytes;
    assert!(peak > POOL / 4 * 3, "{peak}");
    // Never waits itself, like a result that a slow client reads: not everybody is stuck.
    let holder = f.hold(POOL / 3);
    std::thread::scope(|scope| {
        let f = &f;
        let heavy = scope.spawn(move || f.read(&format!("{ALL} + 1")));
        until(|| f.pool.usage().waiting == 1);
        let asked = Instant::now();
        assert_eq!(f.read("RETURN 1"), 1);
        assert!(asked.elapsed() < Duration::from_secs(10));
        assert!(!heavy.is_finished());
        drop(holder);
        assert_eq!(heavy.join().unwrap(), 60_001);
    });
    assert_eq!(f.pool.usage().waits_refused, 0);
}

/// What managed transactions of the drivers do: `execute_read`, `begin_transaction(READ)`.
#[test]
fn heavy_reads_of_read_transactions_wait_for_a_slot_holding_nothing() {
    let f = fixture();
    f.read(HEAVY);
    // The second half has run a query before.
    let opened = [false, true].repeat(4).into_iter().map(|later| {
        let mut open = f.begin(None).read_only();
        if later {
            open.run("RETURN 1", &BTreeMap::new()).unwrap();
            // As the server does once the result is pulled.
            open.results_released();
        }
        open
    });
    let opened: Vec<_> = opened.collect();
    let kept = f.pool.usage().reserved_bytes;
    let holder = f.hold(POOL * 9 / 10);
    let held = f.pool.usage().reserved_bytes - kept;
    std::thread::scope(|scope| {
        for mut open in opened {
            scope.spawn(move || {
                let out = open.run(HEAVY, &BTreeMap::new()).unwrap();
                assert_eq!(int(&out.rows[0][0]), 20_000);
                open.commit().unwrap();
            });
        }
        until(|| f.pool.usage().waiting == 8);
        assert_eq!(f.pool.usage().reserved_bytes, held);
        drop(holder);
    });
    let usage = f.pool.usage();
    assert_eq!((usage.reserved_bytes, usage.waits_refused), (0, 0));
}

#[test]
fn a_read_after_a_write_keeps_its_memory_and_runs_once() {
    let f = fixture();
    f.read(HEAVY);
    for read_after_read in [false, true] {
        let mut open = f.begin(None);
        let first = if read_after_read {
            "RETURN 1"
        } else {
            "CREATE (:T {entity_id: 'staged'})"
        };
        open.run(first, &BTreeMap::new()).unwrap();
        let holder = f.hold(POOL * 9 / 10);
        let held = f.pool.usage().reserved_bytes;
        std::thread::scope(|scope| {
            let waits = scope.spawn(move || {
                let out = open.run(HEAVY, &BTreeMap::new()).unwrap();
                assert_eq!(int(&out.rows[0][0]), 20_000);
                open.commit().unwrap()
            });
            until(|| f.pool.usage().waiting == 1);
            // It kept its work so far and waits with it, in no line for a slot.
            assert!(f.pool.usage().reserved_bytes > held);
            drop(holder);
            assert_eq!(waits.join().unwrap().is_some(), !read_after_read);
        });
    }
    assert_eq!(f.read("MATCH (n:T) RETURN count(n)"), 1);
    assert_eq!(f.pool.usage().waits_refused, 0);
}

#[test]
fn a_read_that_starts_again_keeps_its_readers_visibility_and_snapshot() {
    let f = fixture();
    let name = "x".repeat(300);
    let make = |from: i64, to: i64| {
        let rows = BTreeMap::from([
            ("a".into(), Value::Int(from)),
            ("b".into(), Value::Int(to)),
            ("x".into(), Value::Str(name.clone())),
        ]);
        let mut write = f.begin(None);
        write
            .run(
                "UNWIND range($a, $b) AS i CREATE (:T {entity_id: $x + toString(i)})",
                &rows,
            )
            .unwrap();
        write.commit().unwrap();
    };
    (0..4).for_each(|i| make(i * 1000, i * 1000 + 999));
    let ty = f.db.catalog().unwrap().unwrap().node_type("T").unwrap().id;
    let mut acl = f.db.begin();
    for i in 0..4000 {
        let id = find_by_entity_id(&acl, &format!("{name}{i}"), Some(ty)).unwrap()[0];
        let who = if i % 4 == 0 { "bob" } else { "alice" };
        let readers = NodeAcl {
            allow: vec![who.into()],
            ..NodeAcl::default()
        };
        set_node_acl(&mut acl, id, &readers).unwrap();
    }
    acl.commit().unwrap();
    let start = std::sync::Barrier::new(9);
    std::thread::scope(|scope| {
        for index in 0..8 {
            let (f, start) = (&f, &start);
            scope.spawn(move || {
                let mut open = f
                    .begin(None)
                    .read_only()
                    .with_read_visibility(ReadVisibility {
                        principals: vec!["alice".into()],
                        ..ReadVisibility::default()
                    })
                    .unwrap();
                start.wait();
                // An unknown text each: it starts, holds too much and gives way.
                let query = format!(
                    "MATCH (n:T) WITH collect(n.entity_id) AS ids RETURN size(ids) + {index}"
                );
                for _ in 0..2 {
                    let out = open.run(&query, &BTreeMap::new()).unwrap();
                    assert_eq!(int(&out.rows[0][0]), VISIBLE + index);
                }
            });
        }
        start.wait();
        // Not in their snapshots.
        make(9000, 9100);
    });
    assert!(f.pool.usage().waits > 0);
    assert_eq!(f.pool.usage().waits_refused, 0);
}

/// A caller may keep a result while it runs the next query: its memory stays counted.
#[test]
fn results_kept_across_runs_stay_counted_until_released() {
    let f = fixture();
    let mut write = f.begin(None);
    write
        .run(
            "UNWIND range(1, 3000) AS i CREATE (:T {entity_id: toString(i)})",
            &BTreeMap::new(),
        )
        .unwrap();
    write.commit().unwrap();
    let mut open = f.begin(None).read_only();
    let kept = open
        .run_streaming_with_access(
            "MATCH (n:T) RETURN n",
            &BTreeMap::new(),
            QueryAccess::UNRESTRICTED,
        )
        .unwrap();
    let held = f.pool.usage().reserved_bytes;
    let list = open.run(HEAVY, &BTreeMap::new()).unwrap();
    assert!(f.pool.usage().reserved_bytes >= held);
    // Both results are still here: nothing may be released.
    assert!(held > 3000 * 8, "{held}");
    drop((kept, list));
    open.results_released();
    assert_eq!(f.pool.usage().reserved_bytes, 0);
    assert_eq!(f.read(HEAVY), 20_000);
}

/// Together these need several times the pool. The first statement of a transaction was not
/// answered yet, so one that must give way throws its changes away and writes them again.
#[test]
fn many_large_writes_at_once_are_all_written_once() {
    let f = fixture();
    const ROWS: i64 = 3_000;
    let mut seed = f.begin(None);
    seed.run("CREATE (:T {entity_id: 'sum', n: 0})", &BTreeMap::new())
        .unwrap();
    seed.commit().unwrap();
    let write = |own: i64| {
        let query = "MERGE (s:T {entity_id: 'sum'}) SET s.n = s.n + 1 WITH s \
                     UNWIND range(1, $rows) AS i \
                     MERGE (t:T {entity_id: toString($own) + '-' + toString(i)}) SET t.n = $own \
                     RETURN count(t)";
        let params = BTreeMap::from([
            ("rows".into(), Value::Int(ROWS)),
            ("own".into(), Value::Int(own)),
        ]);
        loop {
            let mut tx = f.begin(None).taking_turns();
            let out = tx.run(query, &params).unwrap();
            assert_eq!(int(&out.rows[0][0]), ROWS);
            match tx.commit() {
                Ok(_) => break,
                Err(ExecError::Conflict) => {}
                Err(error) => panic!("{error}"),
            }
        }
    };
    write(0);
    assert!(f.pool.usage().peak_bytes > POOL / 3, "too small to matter");
    std::thread::scope(|scope| {
        for own in 1..=12 {
            let write = &write;
            scope.spawn(move || write(own));
        }
    });
    assert_eq!(f.read("MATCH (s:T {entity_id: 'sum'}) RETURN s.n"), 13);
    assert_eq!(f.read("MATCH (t:T) RETURN count(t)"), 13 * ROWS + 1);
    let usage = f.pool.usage();
    assert_eq!((usage.reserved_bytes, usage.waits_refused), (0, 0));
}

/// The client has the answer of its first statement, so the second runs once.
#[test]
fn a_later_write_of_a_transaction_that_must_give_way_is_refused() {
    let mut f = fixture();
    f.pool = Arc::new(QueryMemoryPool::new(POOL));
    f.pool.set_admission_wait(Duration::from_millis(300));
    let _holder = f.hold(POOL * 9 / 10);
    let mut tx = f.begin(None).taking_turns();
    tx.run("CREATE (:T {entity_id: 'first'})", &BTreeMap::new())
        .unwrap();
    let error = tx
        .run(
            "UNWIND range(1, 20000) AS i CREATE (:T {entity_id: toString(i)})",
            &BTreeMap::new(),
        )
        .unwrap_err();
    assert!(
        matches!(error, ExecError::MemoryPoolExhausted { .. }),
        "{error}"
    );
}
