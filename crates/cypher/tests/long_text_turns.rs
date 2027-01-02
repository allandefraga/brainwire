//! A statement with a long text stands in the queue of heavy statements like any other: nothing
//! is refused that the same statement with a short text would not be.
use brainwire_core::value::Value;
use brainwire_cypher::{
    configure_spill, ExecError, ExecutionLimits, QueryMemoryPool, QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

const POOL: usize = 16 << 20;
const DISTINCT: &str =
    "UNWIND range(1, 25000) AS i WITH DISTINCT 'value ' + toString(i) AS v RETURN count(v)";
const COLLECT: &str = "UNWIND range(1, 25000) AS i WITH collect(i) AS all RETURN size(all)";
/// A write runs once, so these hold little: many that hold much are refused with any text.
const WRITE: &str = "UNWIND range(1, 100) AS i CREATE (n:T {entity_id: randomUUID()}) \
                     RETURN count(n)";

/// Spilling is set once for the process, so these run one at a time and each says what it needs.
static ALONE: Mutex<()> = Mutex::new(());

struct Fixture {
    _dir: tempfile::TempDir,
    db: Database,
    pool: Arc<QueryMemoryPool>,
}
fn fixture(patience: u64) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping = r#"{"version":"1","nodes":[{"label":"T"}],"edges":[]}"#;
    db.apply_ontology(&serde_json::from_str(mapping).unwrap())
        .unwrap();
    let pool = Arc::new(QueryMemoryPool::new(POOL));
    pool.set_admission_wait(Duration::from_secs(patience));
    Fixture {
        _dir: dir,
        db,
        pool,
    }
}
impl Fixture {
    fn begin(&self) -> QueryTransaction<'_> {
        let limits = ExecutionLimits {
            memory_bytes: POOL,
            timeout: None,
        };
        QueryTransaction::begin_with_pool(&self.db, limits, Arc::clone(&self.pool)).unwrap()
    }
    fn run(&self, text: &str) -> Result<(), ExecError> {
        let mut tx = self.begin();
        tx.run(text, &BTreeMap::new())?;
        tx.commit().map(|_| ())
    }
    /// Every text at once, each `rounds` times: what was refused.
    fn crowd(&self, texts: &[String], rounds: usize) -> Vec<String> {
        let refused = Mutex::new(vec![]);
        std::thread::scope(|scope| {
            for (client, text) in texts.iter().enumerate() {
                let refused = &refused;
                scope.spawn(move || {
                    for _ in 0..rounds {
                        if let Err(error) = self.run(text) {
                            refused.lock().unwrap().push(format!("{client}: {error}"));
                        }
                    }
                });
            }
        });
        let usage = self.pool.usage();
        assert_eq!((usage.reserved_bytes, usage.waiting), (0, 0));
        refused.into_inner().unwrap()
    }
    /// An open transaction that holds about `bytes` of the pool.
    fn hold(&self, bytes: usize) -> QueryTransaction<'_> {
        let mut open = self.begin();
        let text = BTreeMap::from([("t".into(), Value::Str("x".repeat(bytes / 4)))]);
        open.run("RETURN size($t)", &text).unwrap();
        open
    }
}
/// `statement` with a list of literals that makes its text `tokens` longer.
fn long(statement: &str, tokens: usize) -> String {
    match tokens {
        0 => statement.into(),
        _ => format!(
            "{statement} + 0 * size([{}1000])",
            "1000,".repeat(tokens / 2)
        ),
    }
}
fn crowds(spill: &str) {
    let mut wrong = vec![];
    for (name, statement) in [
        ("DISTINCT", DISTINCT),
        ("collect", COLLECT),
        ("write", WRITE),
    ] {
        for (clients, tokens) in [
            (24, 0),
            // Texts whose trees take just under a sixty-fourth of the pool, over it, and a tenth.
            (24, 2_000),
            (24, 3_000),
            (24, 14_000),
            (90, 3_000),
        ] {
            let f = fixture(120);
            let started = Instant::now();
            let refused = f.crowd(&vec![long(statement, tokens); clients], 1);
            let line = format!(
                "{name}, spill {spill}, {clients} clients, {tokens} tokens: {} refused, {:?}",
                refused.len(),
                started.elapsed()
            );
            eprintln!("{line}");
            if let Some(first) = refused.first() {
                wrong.push(format!("{line}; {first}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
fn spilling() {
    static ONCE: Once = Once::new();
    let dir = std::env::temp_dir().join(format!("brainwire-long-text-{}", std::process::id()));
    ONCE.call_once(|| configure_spill(dir, 4 << 30).unwrap());
}

#[test]
fn a_crowd_of_long_texts_is_answered_as_one_of_short_texts() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    crowds("off");
    spilling();
    crowds("on");
}

/// Statements of every size together: long and short texts, heavy and light.
#[test]
fn long_and_short_texts_mix() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let f = fixture(120);
    let texts: Vec<_> = (0..36)
        .map(|client| {
            let statement = [DISTINCT, COLLECT, "RETURN 1", WRITE][client % 4];
            // The hash of the text is what makes it known, so each client has its own.
            let text = long(statement, [0, 2_000, 10_000][client / 4 % 3]);
            format!("{text} + {client} AS answer")
        })
        .collect();
    assert_eq!(f.crowd(&texts, 3), Vec::<String>::new());
}

/// Columns take more than their tokens told: what is missing is not waited for with the rest in
/// hand either.
#[test]
fn a_crowd_of_texts_with_thousands_of_columns_is_answered() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let f = fixture(120);
    let wide = format!("RETURN 1{}", ",1".repeat(3_000));
    assert_eq!(f.crowd(&vec![wide; 48], 3), Vec::<String>::new());
}

/// One text that needs most of the pool, while another transaction keeps the room it needs: the
/// small ones behind it go on, and it runs once there is room.
#[test]
fn a_huge_text_that_cannot_fit_yet_lets_small_ones_pass_and_is_not_starved() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let f = fixture(120);
    let huge = long("RETURN 1", 60_000);
    f.run(&huge).unwrap();
    // Large enough that a few of them always leave it too little room, and no heavy statements.
    let small = long("RETURN 1", 9_000);
    let holder = f.hold(POOL / 2);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let waits = scope.spawn(|| f.run(&huge));
        while f.pool.usage().waiting == 0 {
            assert!(!waits.is_finished(), "it did not wait");
            std::thread::sleep(Duration::from_millis(1));
        }
        let started = Instant::now();
        for _ in 0..20 {
            f.run(&small).unwrap();
        }
        assert!(started.elapsed() < Duration::from_secs(4));
        assert!(!waits.is_finished());
        // Now only the small ones are in its way, and there are always some.
        let (f, small, stop) = (&f, &small, &stop);
        for _ in 0..24 {
            scope.spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    f.run(small).unwrap();
                }
            });
        }
        // They are all at it before the room is there, or it could slip in ahead of them.
        std::thread::sleep(Duration::from_millis(500));
        drop(holder);
        let started = Instant::now();
        while !waits.is_finished() && started.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(5));
        }
        stop.store(true, Ordering::Relaxed);
        assert!(started.elapsed() < Duration::from_secs(60), "starved");
        waits.join().unwrap().unwrap();
    });
}

/// The client's own deadline, a cancellation and a closed connection end the wait of a long text,
/// whether it waits for its tree or for its turn as a heavy statement.
#[test]
fn a_long_text_that_waits_ends_with_its_deadline_and_with_its_client() {
    let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
    let f = fixture(60);
    let heavy = long(COLLECT, 3_000);
    f.run(&heavy).unwrap();
    let _holder = f.hold(POOL * 9 / 10);
    for text in [long("RETURN 1", 15_000), heavy] {
        let started = Instant::now();
        let mut own = f
            .begin()
            .with_deadline(started + Duration::from_millis(300));
        let error = own.run(&text, &BTreeMap::new()).unwrap_err();
        assert!(matches!(error, ExecError::TimedOut), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5));

        let flag = Arc::new(AtomicBool::new(false));
        for lazy in [false, true] {
            flag.store(false, Ordering::Release);
            let started = Instant::now();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(300));
                    flag.store(true, Ordering::Release);
                });
                let mut tx = f.begin();
                let params = BTreeMap::new();
                if lazy {
                    let access = brainwire_cypher::QueryAccess::UNRESTRICTED;
                    let ran = tx.run_lazy_leased_with_access(
                        &text,
                        &params,
                        access,
                        &mut |_| true,
                        Arc::clone(&flag),
                        &mut |_, _, _| true,
                    );
                    assert!(ran.is_err());
                } else {
                    tx.watch_client(Arc::clone(&flag));
                    assert!(tx.run(&text, &params).is_err());
                }
            });
            assert!(started.elapsed() < Duration::from_secs(5), "{lazy}");
        }
    }
}
