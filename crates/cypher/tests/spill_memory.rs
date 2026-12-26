//! A group that goes to disk is written and read back in pieces: beside the statement's limit there
//! is never a second copy of it.
use brainwire_cypher::{configure_spill, ExecError, ExecutionLimits, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

mod peak;

#[test]
fn a_long_list_on_its_way_to_disk_is_not_copied_in_memory() {
    const LIMIT: usize = 16 << 20;
    let dir = tempfile::tempdir().unwrap();
    configure_spill(dir.path().join("spill"), 4 << 30).unwrap();
    let store = dir.path().join("store");
    let db = Database::open(&store, &Resources::new(StoreConfig::for_tests())).unwrap();
    let limits = ExecutionLimits {
        memory_bytes: LIMIT,
        timeout: None,
    };
    let text = "y".repeat(200);
    let run = |returns: &str| {
        let query = format!(
            "UNWIND range(1, 150000) AS i WITH i, toString(i) + '{text}' AS s RETURN {returns}"
        );
        let mut tx = QueryTransaction::begin_with_limits(&db, limits).unwrap();
        let (result, peak) = peak::measured(|| tx.run(&query, &BTreeMap::new()).map(|_| ()));
        assert!(peak < LIMIT + (6 << 20), "{returns}: {peak}");
        result
    };
    // All of it in one list does not fit, and says so; in twenty it does.
    let refused = run("size(collect(s))").unwrap_err();
    assert!(
        matches!(refused, ExecError::ListTooLarge { .. }),
        "{refused}"
    );
    run("i % 20 AS k, size(collect(s)) AS n").unwrap();
    run("i % 20 AS k, count(DISTINCT s) AS n").unwrap();
}
