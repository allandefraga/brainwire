//! A statement never holds more than its memory limit and a little: whatever a function, an
//! operator or an aggregation builds is charged before it is allocated, not after.
use brainwire_core::value::Value;
use brainwire_cypher::{ExecError, ExecutionLimits, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

struct Peak;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(bytes: usize) {
    let live = LIVE.fetch_add(bytes, Relaxed) + bytes;
    PEAK.fetch_max(live, Relaxed);
}

unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new: usize) -> *mut u8 {
        // Both copies may exist for a moment.
        grew(new);
        let moved = unsafe { System.realloc(ptr, layout, new) };
        LIVE.fetch_sub(layout.size(), Relaxed);
        moved
    }
}

#[global_allocator]
static ALLOCATOR: Peak = Peak;

/// The parameters `query` names: all that is sent is charged.
fn named(params: &BTreeMap<String, Value>, query: &str) -> BTreeMap<String, Value> {
    let named = |name: &str| query.contains(&format!("${name}"));
    params
        .iter()
        .filter(|(name, _)| named(name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

const LIMIT: usize = 16 << 20;
/// The engine's own buffers, and one more copy of an argument on its way in.
const SLACK: usize = 3 << 20;

#[test]
fn no_statement_holds_more_than_its_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mib = |c: &str, n: usize| Value::Str(c.repeat((n << 20) / c.len()));
    let params = BTreeMap::from([
        ("one".to_string(), mib("a", 1)),
        ("two".into(), mib("a", 2)),
        ("two_ab".into(), mib("ab", 2)),
        ("quotes".into(), mib("\"", 2)),
        ("controls".into(), mib("\u{1}", 1)),
        ("part".into(), Value::Str("a".repeat(32_000))),
        (
            "nested".into(),
            Value::Str("(".repeat(60) + ".*" + &")".repeat(60)),
        ),
        (
            "ints".into(),
            Value::List((0..60_000).map(Value::Int).collect()),
        ),
    ]);
    let run = |query: &str| {
        let limits = ExecutionLimits {
            memory_bytes: LIMIT,
            timeout: None,
        };
        let mut tx = QueryTransaction::begin_with_limits(&db, limits).unwrap();
        let params = named(&params, query);
        let before = LIVE.load(Relaxed);
        PEAK.store(before, Relaxed);
        let result = tx.run(query, &params).map(|result| result.rows.len());
        (result, PEAK.load(Relaxed) - before)
    };
    run("RETURN size($one)").0.unwrap();
    let mut wrong = Vec::new();
    // Each of these would build far more than the limit.
    for query in [
        "RETURN size(string.join([x IN range(1, 1000) | 'a'], $part))",
        "RETURN size(string.join([x IN range(1, 1000) | $part], ''))",
        "RETURN size(toJSON([$quotes, $quotes, $quotes]))",
        "RETURN size(toJSON([$controls, $controls]))",
        "RETURN size(string.matchRegEx($one, $nested))",
        "RETURN size(string.replaceRegEx($part, 'a', $part))",
        "RETURN size(replace($part, 'a', $part))",
        "RETURN size($two + $two + $two + $two + $two)",
        "RETURN size($two || $two || $two || $two)",
        "RETURN size(reduce(s = $one, x IN range(1, 20) | s + s))",
        "RETURN size(split($two_ab, 'b'))",
        "RETURN size(toStringList($ints + $ints + $ints + $ints))",
        "RETURN size(reduce(l = $ints, x IN range(1, 20) | l + l))",
        "RETURN size(range(1, 100000000))",
        "WITH $two AS s RETURN reverse(s), toUpper(s), substring(s, 1), left(s, 2000000), btrim(s, 'b'), trim(s)",
        "UNWIND range(1, 100) AS x RETURN size(collect($one))",
        "UNWIND range(1, 100) AS x RETURN x % 50, max($one + toString(x))",
        "RETURN datetime($two + $two)",
    ] {
        let (result, peak) = run(query);
        if peak > LIMIT + SLACK {
            wrong.push(format!("{query}: held {peak} bytes"));
        }
        match result {
            Err(ExecError::MemoryLimit { .. }) => {}
            other if query.contains("datetime") => drop(other),
            other => wrong.push(format!("{query}: not refused, {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What a statement builds is charged once: a value that fits beside its arguments still runs.
#[test]
fn a_value_that_fits_is_not_charged_twice() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let params = BTreeMap::from([
        ("one".to_string(), Value::Str("a".repeat(1 << 20))),
        (
            "ints".into(),
            Value::List((0..30_000).map(Value::Int).collect()),
        ),
    ]);
    // Limits just above what each statement needed when its value was charged after it was
    // built; `min` and `max` now also count the value they hold.
    for (query, limit) in [
        ("RETURN size(toJSON($one))", 8_390_000),
        ("RETURN size(string.join([$one], ','))", 10_487_000),
        ("RETURN size($one + 'b')", 6_293_000),
        ("RETURN size($one || 'b')", 6_293_000),
        ("RETURN size(reverse($one))", 6_293_000),
        ("RETURN size(trim($one))", 6_293_000),
        ("RETURN size(toString($one))", 6_293_000),
        ("RETURN size(string.matchRegEx($one, '(a+)'))", 13_634_000),
        ("RETURN size(list.sort($ints))", 6_722_000),
        ("RETURN size(list.dedup($ints))", 6_722_000),
        ("RETURN size(list.insert($ints, 1, 1))", 6_722_000),
        ("RETURN size(toStringList($ints))", 7_000_000),
        ("RETURN size($ints + 1)", 6_722_000),
        ("RETURN size(tail($ints))", 6_721_000),
        (
            "UNWIND range(1, 100) AS x RETURN size(max($one + toString(x)))",
            8_391_000,
        ),
    ] {
        let limits = ExecutionLimits {
            memory_bytes: limit,
            timeout: None,
        };
        let mut tx = QueryTransaction::begin_with_limits(&db, limits).unwrap();
        let result = tx.run(query, &named(&params, query));
        assert!(result.is_ok(), "{query}: {:?}", result.err());
    }
}
