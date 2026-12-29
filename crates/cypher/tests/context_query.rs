//! `db.context.query`: seeds from the indexes, the walk from them, and its bounds.
use std::collections::BTreeMap;
use std::sync::{atomic::AtomicBool, Arc};
use std::time::{Duration, Instant};

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryAccess, QueryMemoryPool,
    QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

const MAPPING: &str = r#"{"version":"1",
 "nodes":[{"label":"Ticket","properties":["text","v"]},{"label":"Order","properties":["text"]},
          {"label":"Supplier","properties":["text"]},{"label":"Person","properties":["text"]}],
 "edges":[{"type":"ABOUT","from":{"label":"Ticket"},"to":{"label":"Order"}},
          {"type":"FROM","from":{"label":"Order"},"to":{"label":"Supplier"}},
          {"type":"APPROVED","from":{"label":"Person"},"to":{"label":"Supplier"}},
          {"type":"KNOWS","from":{"label":"Person"},"to":{"label":"Person"}}]}"#;

fn empty() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn run(db: &Database, query: &str) -> Vec<Vec<Out>> {
    let out = execute(db, query, &BTreeMap::new());
    out.unwrap_or_else(|e| panic!("{query}: {e}")).rows
}

/// A late delivery, the order it is about, its supplier and who approved that one. Only the
/// ticket and the person share a word with the question; a second supplier shares none.
fn chain() -> (tempfile::TempDir, Database) {
    let (dir, db) = empty();
    run(
        &db,
        "CREATE (t:Ticket {entity_id: 't', text: 'late delivery', v: [1.0, 0.0]}),
                (o:Order {entity_id: 'o', text: 'number 17'}),
                (s:Supplier {entity_id: 's', text: 'Norvik'}),
                (p:Person {entity_id: 'p', text: 'Ada'}),
                (q:Person {entity_id: 'q', text: 'Bruno'}),
                (x:Ticket {entity_id: 'x', text: 'paint walls', v: [0.0, 1.0]}),
                (z:Supplier {entity_id: 'z', text: 'Altena'}),
                (t)-[:ABOUT]->(o)-[:FROM]->(s)<-[:APPROVED]-(p), (q)-[:APPROVED]->(z)",
    );
    index(&db);
    (dir, db)
}

fn index(db: &Database) {
    for ddl in [
        "CREATE FULLTEXT INDEX tickets FOR (n:Ticket) ON EACH [n.text]",
        "CREATE FULLTEXT INDEX people FOR (n:Person) ON EACH [n.text]",
        "CREATE VECTOR INDEX near FOR (n:Ticket) ON (n.v) OPTIONS \
         {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
    ] {
        run(db, ddl);
    }
    db.build_pending_indexes().unwrap();
}

fn cell(out: &Out) -> String {
    match out {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::List(items)) => {
            let items = items.iter().map(|v| cell(&Out::Value(v.clone())));
            items.collect::<Vec<_>>().join(">")
        }
        other => format!("{other:?}"),
    }
}

/// `node: path of ids` of each record, in order, and the caps of the call.
fn ask(db: &Database, options: &str) -> (Vec<String>, String) {
    let rows = run(
        db,
        &format!(
            "CALL db.context.query({options}) YIELD node, score, via, capped \
             RETURN node.entity_id, [n IN nodes(via) | n.entity_id], capped, score"
        ),
    );
    let scores: Vec<f64> = rows
        .iter()
        .map(|row| match row[3] {
            Out::Value(Value::Float(score)) => score,
            ref other => panic!("{other:?}"),
        })
        .collect();
    assert!(scores.is_sorted_by(|a, b| a >= b), "{scores:?}");
    assert!(scores.iter().sum::<f64>() <= 1.0 + 1e-9 && scores.iter().all(|s| *s > 0.0));
    let capped = rows.first().map(|row| cell(&row[2])).unwrap_or_default();
    let found = rows
        .iter()
        .map(|row| format!("{}: {}", cell(&row[0]), cell(&row[1])));
    (found.collect(), capped)
}

fn error(db: &Database, options: &str) -> String {
    let query = format!("CALL db.context.query({options}) YIELD node RETURN node");
    let answer = execute(db, &query, &BTreeMap::new());
    let message = answer.expect_err(&query).to_string();
    message.replace("semantic error: ", "")
}

#[test]
fn a_record_that_shares_no_word_with_the_question_is_found_with_its_path() {
    let (_dir, db) = chain();
    let (found, capped) = ask(
        &db,
        "{text: 'Who approved the supplier of the late delivery?'}",
    );
    assert_eq!(capped, "");
    let mut sorted = found.clone();
    sorted.sort();
    assert_eq!(sorted, ["o: t>o", "p: t>o>s>p", "s: t>o>s", "t: t"]);
    // The relationships of the path, whichever way each one points.
    let types = run(
        &db,
        "CALL db.context.query({text: 'late'}) YIELD node, via WHERE node.entity_id = 'p' \
         RETURN [r IN relationships(via) | type(r)], length(via)",
    );
    assert_eq!(cell(&types[0][0]), "ABOUT>FROM>APPROVED");
    // Fewer hops, a shorter walk.
    let (found, _) = ask(&db, "{text: 'late', maxHops: 1}");
    assert_eq!(found.len(), 2);
    assert_eq!(ask(&db, "{text: 'late', maxHops: 0}").0, ["t: t"]);
}

#[test]
fn text_vector_or_both() {
    let (_dir, db) = chain();
    let ids = |options: &str| {
        let (mut found, _) = ask(&db, options);
        found.sort();
        found.join(" ")
    };
    let late = "o: t>o p: t>o>s>p s: t>o>s t: t";
    assert_eq!(ids("{text: 'late'}"), late);
    // Every vector is some distance away: both tickets are seeds.
    assert_eq!(ids("{vector: [1.0, 0.0]}"), format!("{late} x: x"));
    assert_eq!(
        ids("{text: 'Bruno', vector: [0.0, 1.0]}"),
        "o: t>o p: t>o>s>p q: q s: t>o>s t: t x: x z: q>z"
    );
    // The indexes named, and null for what is not there.
    assert_eq!(
        ids("{text: 'late Ada', indexes: ['people'], vector: null}"),
        "o: p>s>o p: p s: p>s t: p>s>o>t"
    );
    // Plain words: nothing in a question is search syntax.
    assert_eq!(ids("{text: '(late?) \"AND +x -late* foo:bar'}"), late);
    // The arguments may come from the row.
    let rows = run(
        &db,
        "UNWIND ['late', 'Bruno', 'nothing'] AS q CALL db.context.query({text: q, limit: 1}) \
         YIELD node RETURN q, node.entity_id",
    );
    let rows: Vec<_> = rows.iter().map(|r| (cell(&r[0]), cell(&r[1]))).collect();
    assert_eq!(rows.len(), 2, "{rows:?}");
}

#[test]
fn labels_filter_what_is_returned_and_not_the_walk() {
    let (_dir, db) = chain();
    let (found, _) = ask(&db, "{text: 'late', labels: ['Person']}");
    assert_eq!(found, ["p: t>o>s>p"]);
    // The limits count the records returned.
    let (found, capped) = ask(
        &db,
        "{text: 'late', labels: ['Person', 'Supplier'], limit: 2}",
    );
    assert_eq!((found.len(), capped.as_str()), (2, ""));
    let size = "{entity_id: 'p', text: 'Ada'}".len();
    let tight = format!(
        "{{text: 'late', labels: ['Person'], maxBytes: {}}}",
        size + 4
    );
    assert_eq!(ask(&db, &tight), (vec!["p: t>o>s>p".into()], "".into()));
    assert!(ask(&db, "{text: 'late', labels: []}").0.is_empty());
    assert_eq!(
        error(&db, "{text: 'late', labels: ['Nobody']}"),
        "unknown label Nobody"
    );
}

#[test]
fn no_index_no_match_and_wrong_options() {
    let (_dir, db) = empty();
    run(
        &db,
        "CREATE (:Ticket {entity_id: 't', text: 'late', v: [1.0, 0.0]})",
    );
    assert!(error(&db, "{text: 'late'}").starts_with("text needs a full-text index"));
    assert!(error(&db, "{vector: [1.0, 0.0]}").starts_with("vector needs a vector index"));
    index(&db);
    assert!(ask(&db, "{text: 'nothing like it'}").0.is_empty());
    for (options, message) in [
        ("{}", "db.context.query needs text, vector or both"),
        (
            "{text: null}",
            "db.context.query needs text, vector or both",
        ),
        ("{text: 7}", "text must be a string"),
        ("{text: '?!'}", "text has no word to search for"),
        (
            "{text: 'late', top: 3}",
            "unknown option top for db.context.query",
        ),
        (
            "{text: 'late', limit: -1}",
            "limit must be an integer between 0 and 1000",
        ),
        (
            "{text: 'late', indexes: ['no']}",
            "no full-text or vector index named no",
        ),
        (
            "{text: 'late', indexes: ['near']}",
            "text needs a full-text index",
        ),
        (
            "{vector: [1.0]}",
            "vector needs a vector index with as many dimensions",
        ),
        (
            "{vector: [1.0], indexes: ['near']}",
            "index near has 2 dimensions, the query vector has 1",
        ),
        (
            "{text: 'late', maxBytes: 3}",
            "no record fits in maxBytes (3)",
        ),
        ("'late'", "db.context.query takes one map of options"),
    ] {
        let got = error(&db, options);
        assert!(got.starts_with(message), "{options}: {got}");
    }
}

#[test]
fn cycles_self_loops_and_parallel_relationships() {
    let (_dir, db) = empty();
    run(
        &db,
        "CREATE (a:Person {entity_id: 'a', text: 'Ada'}), (b:Person {entity_id: 'b'}),
                (c:Person {entity_id: 'c'}), (d:Person {entity_id: 'd'}),
                (a)-[:KNOWS]->(b)-[:KNOWS]->(c)-[:KNOWS]->(a), (a)-[:KNOWS]->(a),
                (c)-[:KNOWS]->(c), (a)-[:KNOWS]->(d)",
    );
    index(&db);
    let (mut found, capped) = ask(&db, "{text: 'Ada', maxHops: 10}");
    let once = ask(&db, "{text: 'Ada', maxHops: 10}");
    found.sort();
    assert_eq!(found, ["a: a", "b: a>b", "c: a>c", "d: a>d"]);
    assert_eq!(capped, "");
    // A relationship repeated between the same two nodes changes nothing.
    run(
        &db,
        "MATCH (a:Person {entity_id: 'a'}), (d:Person {entity_id: 'd'}) CREATE (a)-[:KNOWS]->(d)",
    );
    assert_eq!(ask(&db, "{text: 'Ada', maxHops: 10}"), once);
}

/// A supplier with 100,000 orders and one approval.
#[test]
fn a_hub_is_read_in_part_and_its_rare_relationship_is_kept() {
    let (_dir, db) = chain();
    run(
        &db,
        "MATCH (s:Supplier {entity_id: 's'}) UNWIND range(1, 100000) AS i \
         CREATE (:Order {entity_id: 'h' + i, text: 'bulk'})-[:FROM]->(s)",
    );
    let started = Instant::now();
    let (found, capped) = ask(&db, "{text: 'late'}");
    let took = started.elapsed();
    assert_eq!(capped, "maxPerType");
    assert_eq!(found.len(), 20);
    let place = |id: &str| found.iter().position(|r| r.starts_with(id));
    assert!(place("p:").unwrap() < 4, "{found:?}");
    // Reading all of the hub takes seconds in a debug build.
    assert!(took < Duration::from_secs(5), "{took:?}");
    // With room for more, the cap still bounds what is read.
    let (all, _) = ask(&db, "{text: 'late', limit: 1000, maxPerType: 50}");
    assert!((50..=54).contains(&all.len()), "{}", all.len());
    // The other cap: how many nodes have their relationships read.
    let (few, capped) = ask(&db, "{text: 'late', maxNodes: 1}");
    assert_eq!((few.len(), capped.as_str()), (2, "maxNodes"));
}

#[test]
fn limit_and_max_bytes_end_the_list() {
    let (_dir, db) = chain();
    let (all, _) = ask(&db, "{text: 'late'}");
    let (two, capped) = ask(&db, "{text: 'late', limit: 2}");
    assert_eq!((&two[..], capped.as_str()), (&all[..2], ""));
    assert!(ask(&db, "{text: 'late', limit: 0}").0.is_empty());
    let (some, capped) = ask(&db, "{text: 'late', maxBytes: 80}");
    assert_eq!(
        (&some[..], capped.as_str()),
        (&all[..some.len()], "maxBytes")
    );
    assert!((1..4).contains(&some.len()));
    // One that could never fit is passed over, and said.
    run(
        &db,
        "MATCH (o:Order {entity_id: 'o'}) SET o.text = reduce(s = 'x', i IN range(1, 14) | s + s)",
    );
    let (rest, capped) = ask(&db, "{text: 'late', maxBytes: 1000}");
    assert_eq!((rest.len(), capped.as_str()), (3, "maxBytes"));
    assert!(!rest.iter().any(|r| r.starts_with("o:")));
}

#[test]
fn the_same_question_has_the_same_answer() {
    let (_dir, db) = chain();
    // Forty records alike: only the tie-break orders them.
    run(
        &db,
        "UNWIND range(1, 40) AS i CREATE (:Ticket {entity_id: 'k' + i, text: 'late', v: [1.0, 0.0]})",
    );
    let options = "{text: 'late delivery', vector: [1.0, 0.0], limit: 50}";
    let first = ask(&db, options);
    for _ in 0..5 {
        assert_eq!(ask(&db, options), first);
    }
}

#[test]
fn memory_deadline_and_cancellation() {
    let (_dir, db) = chain();
    run(
        &db,
        "MATCH (s:Supplier {entity_id: 's'}) UNWIND range(1, 20000) AS i \
         CREATE (:Order {entity_id: 'h' + i, text: 'bulk'})-[:FROM]->(s)",
    );
    let query =
        "CALL db.context.query({text: 'late', maxPerType: 10000}) YIELD node RETURN count(*)";
    let limits = |memory_bytes| ExecutionLimits {
        memory_bytes,
        timeout: None,
    };
    let none = BTreeMap::new();
    execute_with_limits(&db, query, &none, limits(64 << 20)).unwrap();
    let refused = execute_with_limits(&db, query, &none, limits(2 << 20));
    assert!(
        matches!(refused, Err(ExecError::MemoryLimit { .. })),
        "{refused:?}"
    );

    let pool = Arc::new(QueryMemoryPool::new(64 << 20));
    let begin =
        || QueryTransaction::begin_with_pool(&db, limits(64 << 20), Arc::clone(&pool)).unwrap();
    let mut late = begin().with_deadline(Instant::now());
    assert!(matches!(late.run(query, &none), Err(ExecError::TimedOut)));
    drop(late);
    let mut gone = begin();
    let read = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let cancelled = gone.run_lazy_leased_with_access(
        query,
        &none,
        read,
        &mut |_| true,
        Arc::new(AtomicBool::new(true)),
        &mut |_, _, _| true,
    );
    assert!(matches!(cancelled, Err(ExecError::TimedOut)));
    drop(gone);
    assert_eq!(pool.usage().reserved_bytes, 0);
}
