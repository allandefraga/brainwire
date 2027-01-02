//! `CALL { ... } IN TRANSACTIONS`: what each batch commits, what a failed one leaves, and where
//! the form is refused.
use brainwire_core::{acl::ReadVisibility, schema::GraphMapping, value::Value};
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P","properties":["n"]}, {"label":"Q","properties":["n"]}],
        "edges": [{"type":"T","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn text(rows: Vec<Vec<Out>>) -> Vec<String> {
    let one = |out: &Out| match out {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::Int(n)) => n.to_string(),
        Out::Value(Value::Bool(b)) => b.to_string(),
        Out::Value(Value::Null) => "null".into(),
        other => format!("{other:?}"),
    };
    rows.iter()
        .map(|row| row.iter().map(one).collect::<Vec<_>>().join(" "))
        .collect()
}

fn check(db: &Database, query: &str, expected: &[&str]) {
    let rows = execute(db, query, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows;
    assert_eq!(text(rows), expected, "{query}");
}

fn fails(db: &Database, query: &str) -> ExecError {
    execute(db, query, &BTreeMap::new()).expect_err(query)
}

/// Commits `query` makes.
fn commits(db: &Database, query: &str, expected: &[&str]) -> u64 {
    let before = db.commit_sequence().unwrap();
    check(db, query, expected);
    db.commit_sequence().unwrap() - before
}

const TEN: &str = "UNWIND range(1, 10) AS i CALL { WITH i";

#[test]
fn every_batch_is_a_commit_of_its_own() {
    let (_dir, db) = open();
    let load = format!("{TEN} CREATE (:P {{entity_id: toString(i), n: i}}) }} IN TRANSACTIONS");
    // Ids are reserved in commits too, so this one only has a least number.
    assert!(commits(&db, &format!("{load} OF 4 ROWS"), &[]) >= 3);
    // What follows reads every batch, and rows keep their order.
    assert_eq!(
        commits(
            &db,
            "MATCH (a:P) WITH a ORDER BY a.n CALL { WITH a SET a.n = a.n * 2 RETURN a.n AS m } IN TRANSACTIONS OF 5 ROWS RETURN sum(m), collect(a.n)[9] AS last, count(*) AS rows",
            &["110 20 10"],
        ),
        2
    );
    check(
        &db,
        "UNWIND [1, 2, 3] AS i CALL { WITH i CREATE (q:Q {entity_id: 'q' + toString(i), n: i}) RETURN q } IN TRANSACTIONS OF 1 ROW RETURN q.n",
        &["1", "2", "3"],
    );
    // The default size, a parameter, and batches that write nothing.
    assert_eq!(
        commits(
            &db,
            "UNWIND range(1, 1001) AS i CALL { WITH i MERGE (q:Q {entity_id: 'q1'}) SET q.n = i } IN TRANSACTIONS RETURN count(*) AS n",
            &["1001"],
        ),
        2
    );
    let size = BTreeMap::from([("size".to_string(), Value::Int(3))]);
    let before = db.commit_sequence().unwrap();
    execute(
        &db,
        "MATCH (a:P) CALL { WITH a DETACH DELETE a } IN TRANSACTIONS OF $size ROWS",
        &size,
    )
    .unwrap();
    assert_eq!(db.commit_sequence().unwrap() - before, 4);
    assert_eq!(
        commits(
            &db,
            "MATCH (a:P) CALL { WITH a SET a.n = 0 } IN TRANSACTIONS RETURN count(*) AS n",
            &["0"],
        ),
        0
    );
}

#[test]
fn a_batch_that_fails_leaves_the_others_as_the_query_says() {
    // Rows 5 and 6 share a batch; 6 divides by zero.
    let body = "CREATE (p:P {entity_id: toString(i), n: 100 / (i - 6)}) RETURN p.n AS n } IN TRANSACTIONS OF 2 ROWS";
    let made = "MATCH (p:P) RETURN count(p) AS n";
    let (_dir, db) = open();
    fails(&db, &format!("{TEN} {body} RETURN i, n"));
    check(&db, made, &["4"]);
    let (_dir, db) = open();
    check(
        &db,
        &format!("{TEN} {body} ON ERROR CONTINUE REPORT STATUS AS s RETURN i, n, s.started, s.committed, s.errorMessage IS NULL"),
        &[
            "1 -20 true true true",
            "2 -25 true true true",
            "3 -33 true true true",
            "4 -50 true true true",
            "5 null true false false",
            "6 null true false false",
            "7 100 true true true",
            "8 50 true true true",
            "9 33 true true true",
            "10 25 true true true",
        ],
    );
    check(&db, made, &["8"]);
    let (_dir, db) = open();
    check(
        &db,
        &format!("{TEN} {body} REPORT STATUS AS s ON ERROR BREAK WITH s WHERE NOT s.committed RETURN s.started AS started, count(*) AS n ORDER BY n"),
        &["true 2", "false 4"],
    );
    check(&db, made, &["4"]);
    // A refused delete is an error like any other.
    execute(
        &db,
        "MATCH (a:P {entity_id: '1'}), (b:P {entity_id: '2'}) CREATE (a)-[:T]->(b)",
        &BTreeMap::new(),
    )
    .unwrap();
    check(
        &db,
        "MATCH (p:P) CALL { WITH p DELETE p } IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE RETURN count(*) AS n",
        &["4"],
    );
    check(&db, made, &["2"]);
}

/// The memory of a query is that of one batch, not of the whole change.
#[test]
fn a_change_too_large_for_one_transaction_fits_in_batches() {
    let (_dir, db) = open();
    let limits = ExecutionLimits {
        memory_bytes: 4 << 20,
        ..ExecutionLimits::default()
    };
    let run = |query: &str| execute_with_limits(&db, query, &BTreeMap::new(), limits);
    let load =
        "UNWIND range(1, 30000) AS i CALL { WITH i CREATE (:P {entity_id: toString(i), n: i}) }";
    assert!(matches!(run(load), Err(ExecError::MemoryLimit { .. })));
    run(&format!("{load} IN TRANSACTIONS OF 200 ROWS")).unwrap();
    check(&db, "MATCH (p:P) RETURN count(p) AS n", &["30000"]);
    let gone = "MATCH (p:P) CALL { WITH p DETACH DELETE p }";
    assert!(matches!(run(gone), Err(ExecError::MemoryLimit { .. })));
    run(&format!("{gone} IN TRANSACTIONS OF 200 ROWS")).unwrap();
    check(&db, "MATCH (p:P) RETURN count(p) AS n", &["0"]);
}

/// The execution timeout is for one batch, so a long change that moves on is not cut.
#[test]
fn the_timeout_counts_for_each_batch() {
    let (_dir, db) = open();
    let run = |rows: u32, of: u32, timeout: Duration| {
        let query = format!("UNWIND range(1, {rows}) AS i CALL {{ WITH i MERGE (p:P {{entity_id: toString(i)}}) SET p.n = i }} IN TRANSACTIONS OF {of} ROWS");
        let limits = ExecutionLimits {
            timeout: Some(timeout),
            ..ExecutionLimits::default()
        };
        execute_with_limits(&db, &query, &BTreeMap::new(), limits)
    };
    // The whole query runs past a limit that no batch of it reaches, on a fast machine too.
    let limit = Duration::from_secs(1);
    let mut rows = 20_000;
    loop {
        let started = Instant::now();
        run(rows, 200, limit).unwrap();
        if started.elapsed() > limit {
            break;
        }
        rows *= 2;
    }
    let one_batch = run(rows, rows, Duration::from_millis(1));
    assert!(matches!(one_batch, Err(ExecError::TimedOut)));
}

/// Other writers of the same nodes only make a batch run again: nothing is lost or repeated.
#[test]
fn batches_and_other_writers_share_the_nodes() {
    let (_dir, db) = open();
    execute(
        &db,
        "UNWIND range(1, 20) AS i CREATE (:P {entity_id: toString(i), n: 0})",
        &BTreeMap::new(),
    )
    .unwrap();
    let add = "MATCH (p:P) CALL { WITH p SET p.n = p.n + 1 } IN TRANSACTIONS OF 2 ROWS";
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    (0..30)
                        .filter(|_| execute(&db, add, &BTreeMap::new()).is_ok())
                        .count()
                })
            })
            .collect();
        let whole: usize = workers.into_iter().map(|w| w.join().unwrap()).sum();
        let rows = execute(
            &db,
            "MATCH (p:P) RETURN min(p.n), max(p.n)",
            &BTreeMap::new(),
        )
        .unwrap();
        // A query that gave up kept the batches before it, so a node may have a few more.
        let [Out::Value(Value::Int(low)), Out::Value(Value::Int(high))] = rows.rows[0][..] else {
            panic!("{:?}", rows.rows);
        };
        assert!(
            low as usize >= whole && high <= 90,
            "{whole} whole runs, {low}..{high}"
        );
        assert!(whole > 60, "only {whole} of 90 went through");
    });
}

/// An index made or dropped while the batches run does not end them: the next batch goes on with
/// it, keeps its entries, and so does what the query reads after the batches.
#[test]
fn an_index_made_or_dropped_meanwhile_does_not_stop_the_batches() {
    let (_dir, db) = open();
    let run = |query: &str| execute(&db, query, &BTreeMap::new()).unwrap();
    run("UNWIND range(1, 600) AS i CREATE (:P {entity_id: toString(i), n: i}), (:Q {entity_id: toString(i), n: i})");
    run("CREATE INDEX p_n FOR (p:P) ON (p.n)");
    while db.index_step(1000).unwrap() {}
    // Finds each node by the index that goes away, and writes the property of the one that comes.
    let move_all = "UNWIND range(1, 600) AS i CALL { WITH i MATCH (p:P {n: i}) MATCH (q:Q {entity_id: p.entity_id}) \
                    SET q.n = -i } IN TRANSACTIONS OF 5 ROWS \
                    WITH count(*) AS done MATCH (p:P {n: 7}) MATCH (q:Q {n: -7}) RETURN p.entity_id, q.entity_id";
    std::thread::scope(|scope| {
        let work = scope.spawn(|| execute(&db, move_all, &BTreeMap::new()));
        let start = db.commit_sequence().unwrap();
        while db.commit_sequence().unwrap() < start + 20 && !work.is_finished() {
            std::thread::yield_now();
        }
        run("CREATE INDEX q_n FOR (q:Q) ON (q.n)");
        run("DROP INDEX p_n");
        while db.index_step(1000).unwrap() {}
        assert!(
            !work.is_finished(),
            "the change came too late to say anything"
        );
        assert_eq!(text(work.join().unwrap().unwrap().rows), ["7 7"]);
    });
    while db.index_step(1000).unwrap() {}
    let online = "SHOW INDEXES YIELD name, state WHERE name = 'q_n' RETURN state";
    assert_eq!(text(run(online).rows), ["scalar_equality_ready"]);
    // By the index, and by reading every node.
    check(
        &db,
        "UNWIND range(1, 600) AS i MATCH (q:Q {n: -i}) RETURN count(q) AS n",
        &["600"],
    );
    check(
        &db,
        "UNWIND range(1, 600) AS i MATCH (q:Q {n: i}) RETURN count(q) AS n",
        &["0"],
    );
    check(
        &db,
        "MATCH (q:Q) WHERE q.n + 0 < 0 RETURN count(q) AS n",
        &["600"],
    );
}

#[test]
fn the_form_is_refused_where_it_cannot_commit() {
    let (_dir, db) = open();
    let query = "UNWIND [1] AS i CALL { WITH i CREATE (:Q {entity_id: 'x'}) } IN TRANSACTIONS";
    let run = |mut tx: QueryTransaction<'_>| tx.run(query, &BTreeMap::new()).unwrap_err();
    let explicit = run(QueryTransaction::begin(&db).unwrap());
    assert!(matches!(explicit, ExecError::Forbidden(m) if m.contains("outside an explicit")));
    let governed = QueryTransaction::begin(&db)
        .unwrap()
        .autocommit()
        .with_read_visibility(ReadVisibility {
            allow_all: true,
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(run(governed), ExecError::Forbidden(_)));
    for (query, message) in [
        ("CREATE (:Q {entity_id: 'x'}) WITH 1 AS i CALL { WITH i CREATE (:Q {entity_id: 'y'}) } IN TRANSACTIONS", "cannot follow a write"),
        ("CALL { UNWIND [1] AS i CALL { WITH i CREATE (:Q {entity_id: 'y'}) } IN TRANSACTIONS } RETURN 1 AS x", "another subquery"),
        ("UNWIND [1] AS i CALL { WITH i RETURN 1 AS x } IN TRANSACTIONS OF 0 ROWS RETURN x", "positive integer"),
        ("UNWIND [1] AS i CALL { WITH i RETURN 1 AS x } IN TRANSACTIONS OF i ROWS RETURN x", "unknown variable i"),
        ("UNWIND [1] AS i CALL { WITH i RETURN 1 AS x } IN TRANSACTIONS REPORT STATUS AS s RETURN x", "needs ON ERROR"),
        ("UNWIND [1] AS i CALL { WITH i RETURN 1 AS x } IN TRANSACTIONS ON ERROR BREAK REPORT STATUS AS i RETURN x", "already bound"),
    ] {
        let error = fails(&db, query).to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
    check(&db, "MATCH (q:Q) RETURN count(q) AS n", &["0"]);
}
