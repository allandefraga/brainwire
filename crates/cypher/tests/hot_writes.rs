//! Writers of the same nodes take turns on the server (`QueryTransaction::taking_turns`):
//! nothing is lost, what a client reads is what is committed, and nobody waits for ever.

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecError, Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::sync::Barrier;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"A","properties":["n"]}, {"label":"T","properties":["n"]}],
        "edges": [{"type":"DID","from":{"label":"A"},"to":{"label":"T"}}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    run(
        &db,
        "CREATE (:A {entity_id:'a', n:0}), (:A {entity_id:'b', n:0})",
    );
    (dir, db)
}

fn ints(rows: Vec<Vec<Out>>) -> Vec<i64> {
    let one = |out| match out {
        Out::Value(Value::Int(n)) => n,
        other => panic!("{other:?}"),
    };
    rows.into_iter().flatten().map(one).collect()
}

fn run(db: &Database, query: &str) -> Vec<i64> {
    ints(execute(db, query, &BTreeMap::new()).unwrap().rows)
}

fn begin(db: &Database) -> QueryTransaction<'_> {
    QueryTransaction::begin(db).unwrap().taking_turns()
}

fn stage(tx: &mut QueryTransaction<'_>, query: &str) -> Vec<i64> {
    ints(tx.run(query, &BTreeMap::new()).unwrap().rows)
}

const ADD: &str = "MATCH (c:A {entity_id:'a'}) SET c.n = c.n + 1 RETURN c.n";

/// Every increment stands, and every value a client read is the one its commit wrote: with
/// no value read twice, the committed ones are exactly 1..=N.
#[test]
fn a_counter_adds_up_and_answers_match_commits() {
    let (_dir, db) = setup();
    let (writers, rounds) = (12, 20);
    let start = Barrier::new(writers);
    let mut seen: Vec<i64> = std::thread::scope(|scope| {
        let work = |_| {
            scope.spawn(|| {
                start.wait();
                let mut seen = vec![];
                while seen.len() < rounds {
                    let mut tx = begin(&db);
                    let answer = stage(&mut tx, ADD);
                    match tx.commit() {
                        Ok(_) => seen.extend(answer),
                        // Only after a pause of the whole machine: the claim was lost.
                        Err(ExecError::Conflict) => {}
                        Err(error) => panic!("{error}"),
                    }
                }
                seen
            })
        };
        let threads: Vec<_> = (0..writers).map(work).collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect()
    });
    seen.sort_unstable();
    let all = (writers * rounds) as i64;
    assert_eq!(seen, (1..=all).collect::<Vec<_>>());
    assert_eq!(run(&db, "MATCH (c:A {entity_id:'a'}) RETURN c.n"), [all]);
}

#[test]
fn a_first_statement_reads_what_was_committed_since_begin() {
    let (_dir, db) = setup();
    let mut late = begin(&db);
    run(&db, ADD);
    // It lost before it wrote: today's answer would be 1, and a conflict at COMMIT.
    assert_eq!(stage(&mut late, ADD), [2]);
    late.commit().unwrap();
    assert_eq!(run(&db, "MATCH (c:A {entity_id:'a'}) RETURN c.n"), [2]);
}

#[test]
fn a_statement_answered_before_is_never_run_again() {
    let (_dir, db) = setup();
    let mut tx = begin(&db);
    assert_eq!(
        stage(&mut tx, "MATCH (c:A {entity_id:'a'}) RETURN c.n"),
        [0]
    );
    run(&db, ADD);
    // The client read 0: its transaction keeps that snapshot, and loses.
    assert_eq!(stage(&mut tx, ADD), [1]);
    assert!(matches!(tx.commit(), Err(ExecError::Conflict)));
}

/// A relationship or a node made by both at once: one makes it, the other finds it.
#[test]
fn merges_of_the_same_things_meet() {
    let (_dir, db) = setup();
    let start = Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                for round in 0..10 {
                    let merge = format!(
                        "MATCH (a:A {{entity_id:'a'}}) MERGE (t:T {{entity_id:'t{round}'}}) \
                         MERGE (a)-[:DID]->(t)"
                    );
                    loop {
                        let mut tx = begin(&db);
                        stage(&mut tx, &merge);
                        match tx.commit() {
                            Ok(_) => break,
                            Err(ExecError::Conflict) => {}
                            Err(error) => panic!("{error}"),
                        }
                    }
                }
            });
        }
    });
    assert_eq!(run(&db, "MATCH (t:T) RETURN count(t)"), [10]);
    assert_eq!(run(&db, "MATCH (:A)-[r:DID]->(:T) RETURN count(r)"), [10]);
}

#[test]
fn an_idle_holder_does_not_keep_others_out() {
    let (_dir, db) = setup();
    let mut idle = begin(&db);
    assert_eq!(stage(&mut idle, ADD), [1]);
    // Ends, though the first client never says another word.
    let mut next = begin(&db);
    assert_eq!(stage(&mut next, ADD), [1]);
    next.commit().unwrap();
    assert!(matches!(idle.commit(), Err(ExecError::Conflict)));
    assert_eq!(run(&db, "MATCH (c:A {entity_id:'a'}) RETURN c.n"), [1]);
}

#[test]
fn a_transaction_that_ends_or_disappears_lets_the_next_one_in() {
    let (_dir, db) = setup();
    for rolls_back in [true, false] {
        let mut left = begin(&db);
        stage(&mut left, ADD);
        if rolls_back {
            left.rollback();
        }
        drop(left);
        let mut next = begin(&db);
        stage(&mut next, "MATCH (c:A {entity_id:'a'}) SET c.n = 7");
        next.commit().unwrap();
        run(&db, "MATCH (c:A {entity_id:'a'}) SET c.n = 0");
    }
    let mut failed = begin(&db);
    stage(&mut failed, ADD);
    failed.run("RETURN 1 +", &BTreeMap::new()).unwrap_err();
    let mut next = begin(&db);
    assert_eq!(stage(&mut next, ADD), [1]);
    next.commit().unwrap();
}

#[test]
fn opposite_orders_end() {
    let (_dir, db) = setup();
    let set = |id: &str| format!("MATCH (c:A {{entity_id:'{id}'}}) SET c.n = c.n + 1");
    // One statement after the other: the second ones never wait, and the first commit wins.
    let (mut one, mut two) = (begin(&db), begin(&db));
    stage(&mut one, &set("a"));
    stage(&mut two, &set("b"));
    stage(&mut one, &set("b"));
    stage(&mut two, &set("a"));
    one.commit().unwrap();
    assert!(matches!(two.commit(), Err(ExecError::Conflict)));
    // Both in one statement.
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        for (x, y) in [("a", "b"), ("b", "a")] {
            let (start, db) = (&start, &db);
            scope.spawn(move || {
                let both = format!(
                    "UNWIND ['{x}', '{y}'] AS id MATCH (c:A {{entity_id: id}}) SET c.n = c.n + 1"
                );
                start.wait();
                let mut done = 0;
                while done < 50 {
                    let mut tx = begin(db);
                    stage(&mut tx, &both);
                    match tx.commit() {
                        Ok(_) => done += 1,
                        Err(ExecError::Conflict) => {}
                        Err(error) => panic!("{error}"),
                    }
                }
            });
        }
    });
    let values = "MATCH (c:A) RETURN c.n ORDER BY c.entity_id";
    assert_eq!(run(&db, values), [101, 101]);
}

/// The client's own time ends the wait, whoever holds the node.
#[test]
fn a_deadline_ends_the_wait() {
    let (_dir, db) = setup();
    let mut holder = begin(&db);
    stage(&mut holder, ADD);
    let soon = std::time::Instant::now() + std::time::Duration::from_millis(100);
    let mut waiter = begin(&db).with_deadline(soon);
    let error = waiter.run(ADD, &BTreeMap::new()).unwrap_err();
    assert!(matches!(error, ExecError::TimedOut), "{error}");
    holder.commit().unwrap();
}

#[test]
fn batches_in_transactions_take_turns_too() {
    let (_dir, db) = setup();
    let mut idle = begin(&db);
    stage(&mut idle, ADD);
    let batches = "UNWIND range(1, 4) AS i CALL { WITH i MATCH (c:A {entity_id:'a'}) \
                   SET c.n = c.n + i } IN TRANSACTIONS OF 1 ROW";
    let mut tx = begin(&db).autocommit();
    stage(&mut tx, batches);
    tx.commit().unwrap();
    assert!(matches!(idle.commit(), Err(ExecError::Conflict)));
    assert_eq!(run(&db, "MATCH (c:A {entity_id:'a'}) RETURN c.n"), [10]);
}

/// The index job marks its index ready between the start of a transaction and its first
/// statement: neither a schema change nor a write loses to it.
#[test]
fn a_schema_change_and_a_write_do_not_lose_to_the_index_job() {
    let (_dir, db) = setup();
    for (i, query) in [
        "CALL db.createLabel('L')",
        "CREATE (:A {entity_id:'c', n:1})",
        "CALL db.setNodeAcl({label:'A', entityId:'a', allow:['user:x']}) \
         YIELD updated RETURN 1",
    ]
    .into_iter()
    .enumerate()
    {
        let mut late = begin(&db);
        run(&db, &format!("CREATE INDEX i{i} FOR (c:A) ON (c.f{i})"));
        db.build_pending_indexes().unwrap();
        stage(&mut late, query);
        late.commit().unwrap();
    }
    let ready =
        "CALL db.indexes() YIELD state WHERE state = 'scalar_equality_ready' RETURN count(*)";
    assert_eq!(run(&db, ready), [3]);
    assert_eq!(run(&db, "MATCH (c:A) RETURN count(c)"), [3]);
}

/// Two changes of one node's permissions: the second waits, and neither is refused.
#[test]
fn permission_changes_take_turns() {
    let (_dir, db) = setup();
    let acl = |who| format!("CALL db.setNodeAcls([{{label:'A', entityId:'a', allow:['{who}']}}])");
    let mut first = begin(&db);
    first.run(&acl("user:x"), &BTreeMap::new()).unwrap();
    std::thread::scope(|scope| {
        let second = scope.spawn(|| {
            let mut tx = begin(&db);
            tx.run(&acl("user:y"), &BTreeMap::new()).unwrap();
            tx.commit()
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        first.commit().unwrap();
        second.join().unwrap().unwrap();
    });
}
