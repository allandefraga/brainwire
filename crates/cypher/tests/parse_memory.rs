//! The memory of a query text: its tokens and its tree are charged before they are built.
use brainwire_core::value::Value;
use brainwire_cypher::{ExecError, ExecutionLimits, QueryMemoryPool, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

mod peak;
use peak::measured;

/// The tests measure the whole process, so one runs at a time.
static ALONE: Mutex<()> = Mutex::new(());

/// Texts of about `bytes`, each of another shape of tokens and tree.
fn texts(bytes: usize) -> Vec<(&'static str, String)> {
    let repeated = |head: &str, one: &str, tail: &str| {
        let one = one.repeat((bytes / one.len()).max(1));
        format!("{head}{one}{tail}")
    };
    vec![
        ("numbers", repeated("RETURN size([", "1,", "1])")),
        ("sums", repeated("RETURN 1", "+1", "")),
        ("ands", repeated("RETURN true", " AND true", "")),
        ("parameters", repeated("WITH [", "$p,", "1] AS a RETURN 1")),
        (
            "filters",
            repeated("MATCH (n) WHERE ", "n.a=1 OR ", "n.b=2 RETURN n"),
        ),
        (
            "ids",
            repeated(
                "MATCH (n) WHERE n.id IN [",
                "'0193-ab12-77c1-0001',",
                "'x'] RETURN count(n)",
            ),
        ),
        (
            "rows",
            repeated(
                "UNWIND [",
                "{id:123,name:'Maria Silva',city:'Recife'},",
                "{}] AS r RETURN count(r)",
            ),
        ),
        (
            "creates",
            repeated("", "CREATE (:T {entity_id:'abc',name:'Maria'}) ", ""),
        ),
        ("nulls", repeated("RETURN size([", "null,", "null])")),
        ("lists", repeated("RETURN size([", "[],", "[]])")),
        ("maps", repeated("RETURN size([", "{a:1,b:'x'},", "{}])")),
        ("small maps", repeated("RETURN size([", "{a:1},", "{}])")),
        ("names", repeated("WITH 1 AS a RETURN size([", "a,", "a])")),
        ("negatives", repeated("RETURN size([", "-1,", "1])")),
        ("calls", repeated("RETURN size([", "size([]),", "1])")),
        (
            "properties",
            repeated("MATCH (n) RETURN size([", "n.a,", "1])"),
        ),
        ("comparisons", repeated("RETURN size([", "1<2<3,", "1])")),
        (
            "cases",
            repeated("RETURN size([", "CASE WHEN true THEN 1 END,", "1])"),
        ),
        (
            "subqueries",
            repeated("RETURN size([", "EXISTS{(a)},", "1])"),
        ),
        ("patterns", repeated("MATCH ", "(),", "() RETURN 1")),
        ("path", repeated("MATCH ()", "--()", " RETURN 1")),
        ("alternatives", repeated("MATCH (n:A", "|A", ") RETURN 1")),
        ("columns", repeated("RETURN 1", ",1", "")),
        ("clauses", repeated("", "WITH 1 AS a ", "RETURN a")),
        (
            "unions",
            repeated("RETURN 1 AS a", " UNION RETURN 1 AS a", ""),
        ),
        ("one text", repeated("RETURN size('", "x", "')")),
        ("one name", {
            let name = "x".repeat(bytes / 3);
            format!("WITH 1 AS {name} RETURN {name} AS a, {name} AS b")
        }),
        ("a long name and many labels", {
            let name = "x".repeat(bytes / 2);
            format!("MATCH ({name}:A{}) RETURN 1", "|A".repeat(bytes / 4))
        }),
    ]
}

/// What a large text takes, parsed and planned, stays inside its limit whatever its shape. Without
/// the charge a text took up to 200 times its length.
#[test]
fn no_shape_of_text_takes_more_than_the_limit() {
    let _alone = ALONE.lock().unwrap();
    // A test build recurses once per clause, with frames far larger than a release build has.
    let large = std::thread::Builder::new().stack_size(2 << 30);
    large.spawn(every_shape).unwrap().join().unwrap();
}

fn every_shape() {
    const LIMIT: usize = 24 << 20;
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let pool = Arc::new(QueryMemoryPool::new(LIMIT));
    let mut wrong = Vec::new();
    // Far over the limit, near it, and well inside.
    for bytes in [1 << 20, 256 << 10, 64 << 10, 16 << 10] {
        for (shape, text) in texts(bytes) {
            let limits = ExecutionLimits {
                memory_bytes: LIMIT,
                timeout: None,
            };
            let mut tx = QueryTransaction::begin_with_pool(&db, limits, pool.clone()).unwrap();
            let (result, peak) = measured(|| tx.run(&text, &BTreeMap::new()).map(|_| ()));
            if peak > LIMIT + (4 << 20) {
                wrong.push(format!("{shape} of {bytes}: {peak} bytes"));
            }
            // A path takes the square of its hops, and that name the product of name and labels.
            let square = ["path", "a long name and many labels"].contains(&shape);
            if bytes == 16 << 10 && !square && matches!(result, Err(ExecError::MemoryLimit { .. }))
            {
                wrong.push(format!("{shape} of {bytes}: refused"));
            }
            drop(tx);
            assert_eq!(pool.usage().reserved_bytes, 0, "{shape}");
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The tree keeps its place while the statement runs, beside what the statement itself takes.
#[test]
fn a_parsed_text_holds_its_memory_until_it_is_dropped() {
    let _alone = ALONE.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let pool = Arc::new(QueryMemoryPool::new(64 << 20));
    let limits = ExecutionLimits {
        memory_bytes: 64 << 20,
        timeout: None,
    };
    let tx = QueryTransaction::begin_with_pool(&db, limits, pool.clone()).unwrap();
    // What people write asks for nothing.
    drop(tx.parse("MATCH (n) RETURN n LIMIT 1").unwrap());
    assert_eq!(pool.usage().peak_bytes, 0);
    let text = format!("RETURN size([{}1])", "1,".repeat(50_000));
    let (parsed, took) = measured(|| tx.parse(&text).unwrap());
    let held = pool.usage().reserved_bytes;
    assert!(
        held > 1 << 20 && held + (64 << 10) >= took / 2,
        "{held} {took}"
    );
    // The tokens gave theirs back.
    assert!(pool.usage().peak_bytes > held);
    drop(parsed);
    assert_eq!(pool.usage().reserved_bytes, 0);
}

/// Another statement's memory is waited for or answered with an error that drivers retry; a text
/// that can never fit, or is longer than any text may be, is refused for good.
#[test]
fn a_busy_pool_is_retried_and_a_text_too_long_is_not() {
    let _alone = ALONE.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let pool = Arc::new(QueryMemoryPool::new(32 << 20));
    let limits = ExecutionLimits {
        memory_bytes: 32 << 20,
        timeout: None,
    };
    let begin = || QueryTransaction::begin_with_pool(&db, limits, pool.clone()).unwrap();
    let text = format!("RETURN size([{}1])", "1,".repeat(40_000));
    let mut large = begin();
    let params = BTreeMap::from([("s".to_string(), Value::Str("x".repeat(7 << 20)))]);
    large.run("RETURN size($s) > 0", &params).unwrap();
    let busy = begin().run(&text, &BTreeMap::new()).unwrap_err();
    assert!(
        matches!(busy, ExecError::MemoryPoolExhausted { .. }),
        "{busy}"
    );
    // One that can never fit does not even wait for the others: it says so at once.
    let never = format!("RETURN size([{}1])", "1,".repeat(500_000));
    let refused = begin().run(&never, &BTreeMap::new()).unwrap_err();
    assert!(
        matches!(refused, ExecError::MemoryLimit { .. }),
        "{refused}"
    );
    drop(large);
    begin().run(&text, &BTreeMap::new()).unwrap();
    let never = format!("RETURN size([{}1])", "1,".repeat(500_000));
    let never = begin().run(&never, &BTreeMap::new()).unwrap_err();
    assert!(matches!(never, ExecError::MemoryLimit { .. }), "{never}");
    let long = format!("RETURN size('{}')", "x".repeat(17 << 20));
    let long = begin().run(&long, &BTreeMap::new()).unwrap_err();
    assert!(
        matches!(&long, ExecError::Syntax(e) if e.message.contains("parameters")),
        "{long}"
    );
}

/// Many long texts at once stand in line and all run: none waits for ever with half of its memory
/// in hand, and a short query does not wait behind them.
#[test]
fn long_texts_at_once_take_turns() {
    let _alone = ALONE.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    // Trees of half of the pool; of a share that four of them would nearly fill, with nothing
    // left for what the statements do; and a few in a small pool.
    for (numbers, memory) in [
        (140_000, 64 << 20),
        (60_000, 64 << 20),
        (36_000, 64 << 20),
        (7_000, 4 << 20),
    ] {
        let pool = Arc::new(QueryMemoryPool::new(memory));
        pool.set_admission_wait(std::time::Duration::from_secs(600));
        let limits = ExecutionLimits {
            memory_bytes: memory,
            timeout: None,
        };
        let run = |text: &str| {
            let mut tx = QueryTransaction::begin_with_pool(&db, limits, pool.clone()).unwrap();
            tx.run(text, &BTreeMap::new()).map(|_| ())
        };
        let long = format!("RETURN size([{}1])", "1,".repeat(numbers));
        let started = std::time::Instant::now();
        let refused = AtomicUsize::new(0);
        let many = || {
            for _ in 0..3 {
                refused.fetch_add(usize::from(run(&long).is_err()), Relaxed);
            }
        };
        std::thread::scope(|scope| {
            let all: Vec<_> = (0..12).map(|_| scope.spawn(many)).collect();
            while all.iter().any(|one| !one.is_finished()) {
                run("RETURN 1").unwrap();
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        });
        assert_eq!(pool.usage().reserved_bytes, 0);
        let (took, refused) = (started.elapsed(), refused.into_inner());
        assert!(took.as_secs() < 300, "{numbers} numbers: {took:?}");
        assert_eq!(refused, 0, "{numbers} numbers");
        eprintln!("{numbers}: {took:?}, {refused} refused");
    }
}
