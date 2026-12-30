//! `EXISTS { }`, `COUNT { }`, `COLLECT { }`, pattern comprehensions, `CALL { }` and
//! `shortestPath`: their rows, their scopes, their plans, their limits, and what a governed
//! reader gets from each of them.
use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryAccess, QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

fn open(edges: serde_json::Value) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P","properties":["n"]}, {"label":"Q","properties":["n"]}],
        "edges": edges
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn edge_types() -> serde_json::Value {
    serde_json::json!([
        {"type":"T","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]},
        {"type":"U","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]}
    ])
}

fn link(db: &Database, a: &str, ty: &str, b: &str, source: &str) {
    run(db, &format!("MATCH (a:P {{entity_id:'{a}'}}), (b:P {{entity_id:'{b}'}}) CREATE (a)-[:{ty} {{w:1, acl_sources:['{source}']}}]->(b)"));
}

/// p1 -T-> p2 -T-> p4, p1 -T-> p3 -T-> p4, p4 -U-> p5; p6 is alone.
fn setup() -> (tempfile::TempDir, Database) {
    let (dir, db) = open(edge_types());
    for n in 1..=6 {
        run(&db, &format!("CREATE (:P {{entity_id:'p{n}', n:{n}}})"));
    }
    for (a, ty, b) in [
        ("p1", "T", "p2"),
        ("p1", "T", "p3"),
        ("p2", "T", "p4"),
        ("p3", "T", "p4"),
        ("p4", "U", "p5"),
    ] {
        link(&db, a, ty, b, "open");
    }
    (dir, db)
}

fn run(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
}

fn fails(db: &Database, query: &str) -> String {
    match execute(db, query, &BTreeMap::new()) {
        Ok(out) => panic!("{query}: {:?}", out.rows),
        Err(e) => e.to_string(),
    }
}

/// Rows as text: `1 [2, 3] null true`.
fn text(rows: Vec<Vec<Out>>) -> Vec<String> {
    fn value(v: &Value) -> String {
        match v {
            Value::Null => "null".into(),
            Value::Bool(b) => b.to_string(),
            Value::Int(n) => n.to_string(),
            Value::Float(f) => f.to_string(),
            Value::Str(s) => s.clone(),
            Value::List(l) => format!("[{}]", l.iter().map(value).collect::<Vec<_>>().join(", ")),
            other => format!("{other:?}"),
        }
    }
    fn out(o: &Out) -> String {
        match o {
            Out::Value(v) => value(v),
            Out::List(l) => format!("[{}]", l.iter().map(out).collect::<Vec<_>>().join(", ")),
            other => format!("{other:?}"),
        }
    }
    rows.iter()
        .map(|r| r.iter().map(out).collect::<Vec<_>>().join(" "))
        .collect()
}

#[track_caller]
fn check(db: &Database, query: &str, expected: &[&str]) {
    assert_eq!(text(run(db, query)), expected, "{query}");
}

#[test]
fn exists_and_count_subqueries_read_the_outer_row() {
    let (_dir, db) = setup();
    for q in [
        "MATCH (a:P) WHERE EXISTS { (a)-[:T]->() } RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WHERE EXISTS { MATCH (a)-[:T]->(b) } RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WHERE exists { MATCH (a)-[:T]->(b:P) WHERE b.n > a.n RETURN b } RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WITH a, EXISTS { (a)-[:T]->() } AS e WHERE e RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WHERE COUNT { (a)-[:T]->() } > 0 RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WHERE NOT NOT EXISTS { (a)-[:T]->() } RETURN a.n ORDER BY a.n",
        "MATCH (a:P) WHERE EXISTS { MATCH (a)-[:U]->() RETURN 1 AS x UNION MATCH (a)-[:T]->() RETURN 1 AS x } AND a.n < 4 RETURN a.n ORDER BY a.n",
    ] {
        check(&db, q, &["1", "2", "3"]);
    }
    check(
        &db,
        "MATCH (a:P) RETURN a.n, COUNT { (a)-[:T]->() } AS out, count { (a)<--() } AS back ORDER BY a.n",
        &["1 2 0", "2 1 1", "3 1 1", "4 0 2", "5 0 1", "6 0 0"],
    );
    // Two patterns, a filter on the outer row, no match at all.
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COUNT { (a)-->(b), (b)-->(c) WHERE c.n > a.n } AS n, EXISTS { (a)-[:U]->() } AS e",
        &["2 false"],
    );
    // The clauses inside: grouping, DISTINCT, ORDER BY and LIMIT.
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COUNT { MATCH (a)-->()-->(c) RETURN DISTINCT c } AS d, EXISTS { MATCH (a)-->(b) WITH count(b) AS n WHERE n > 2 RETURN n } AS e, COUNT { MATCH (b:P) RETURN b ORDER BY b.n LIMIT 4 } AS l",
        &["1 false 4"],
    );
    // An anti-join over a list, and list locals.
    check(
        &db,
        "UNWIND [1, 6, 9] AS k WITH k WHERE NOT EXISTS { MATCH (a:P) WHERE a.n = k } RETURN k",
        &["9"],
    );
    check(
        &db,
        "RETURN [k IN [1, 6, 9] WHERE EXISTS { (:P {n: k}) } | COUNT { (:P {n: k})-->() }] AS l, any(k IN [8, 9] WHERE EXISTS { (:P {n: k}) }) AS a, reduce(s = 0, k IN [1, 4] | s + COUNT { (:P {n: k})-->() }) AS r",
        &["[2, 0] false 3"],
    );
    check(
        &db,
        "RETURN any(k IN [1, 9] WHERE EXISTS { (:P {n: k}) }) AS a, [(:P {n: 1})-->(b) | [i IN [1, 2] | COUNT { (b)-->() } * i]] AS l",
        &["true [[1, 2], [1, 2]]"],
    );
    // Aggregates over a subquery, and a subquery that groups.
    check(
        &db,
        "MATCH (a:P) RETURN sum(COUNT { (a)-->() }) AS s, max(COUNT { (a)-->() }) AS m",
        &["5 2"],
    );
    check(
        &db,
        "MATCH (a:P) RETURN COUNT { (a)-->() } AS out, count(*) AS n ORDER BY COUNT { (a)-->() }",
        &["0 2", "1 3", "2 1"],
    );
}

#[test]
fn an_unmatched_outer_node_matches_nothing_inside() {
    let (_dir, db) = setup();
    check(
        &db,
        "MATCH (a:P {n:6}) OPTIONAL MATCH (a)-->(b) RETURN EXISTS { (b)-->() } AS e, COUNT { (b) } AS c, [(b)-->(x) | x.n] AS l, shortestPath((a)-[*]->(b)) AS p",
        &["false 0 [] null"],
    );
    check(
        &db,
        "MATCH (a:P {n:6}) OPTIONAL MATCH (a)-->(b) CALL { WITH b MATCH (b)-->(c) RETURN count(c) AS n } RETURN n",
        &["0"],
    );
}

#[test]
fn subqueries_nest_and_see_every_outer_variable() {
    let (_dir, db) = setup();
    check(
        &db,
        "MATCH (a:P) WHERE EXISTS { (a)-[:T]->(b) WHERE EXISTS { (b)-->(c) WHERE COUNT { (a)-->() } = 2 AND c.n = 4 } } RETURN a.n",
        &["1"],
    );
    // An inner WITH hides nothing of the outer row, and cannot rename over it.
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COUNT { MATCH (a)-->(b) WITH b ORDER BY b.n LIMIT 1 MATCH (a)-->(b)-->(c) WHERE a.n = 1 RETURN c } AS n",
        &["1"],
    );
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COLLECT { MATCH (a)-->(b) WITH count(b) AS n WHERE n > a.n RETURN n + a.n } AS n",
        &["[3]"],
    );
    check(
        &db,
        "MATCH (a:P) WHERE a.n < 4 RETURN a.n, COUNT { MATCH (b:P) WITH DISTINCT b.n AS m WHERE m > a.n + 1 RETURN m } AS d, COUNT { MATCH (b:P) WITH b.n AS m ORDER BY m LIMIT 4 WITH m WHERE m > a.n RETURN m } AS l, COLLECT { MATCH (b:P) WITH b.n AS m ORDER BY abs(m - a.n), m LIMIT 2 MATCH (a) RETURN m + a.n } AS c, COUNT { MATCH (b:P) WITH b.n AS m WHERE m = a.n RETURN a } AS e ORDER BY a.n",
        &["1 4 3 [2, 3] 1", "2 3 2 [4, 3] 1", "3 2 1 [6, 5] 1"],
    );
    // Grouped rows do not carry the outer variable: sorting them by it is refused.
    let error = fails(
        &db,
        "MATCH (a:P) RETURN COLLECT { MATCH (b:P) WITH b.n AS m, count(*) AS k ORDER BY m * a.n LIMIT 1 RETURN m } AS l",
    );
    assert!(error.contains('a'), "{error}");
    let error = fails(
        &db,
        "MATCH (a:P) RETURN EXISTS { MATCH (b:P) WITH b.n AS a RETURN a } AS e",
    );
    assert!(error.contains("a hides a variable"), "{error}");
    // What a subquery binds stays inside.
    let error = fails(&db, "MATCH (a:P) WHERE EXISTS { (a)-->(b) } RETURN b");
    assert!(error.contains('b'), "{error}");
    // The same name in two subqueries is two variables.
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COUNT { (a)-->(b) } + COUNT { (b:P) } AS n",
        &["8"],
    );
}

#[test]
fn names_like_the_keywords_still_work_as_variables_and_functions() {
    let (_dir, db) = setup();
    check(
        &db,
        "MATCH (count:P {n:1}) RETURN count(count) AS c",
        &["1"],
    );
    check(
        &db,
        "MATCH (a:P {n:1}) WHERE exists((a)-->()) AND exists(a.n) RETURN a.n",
        &["1"],
    );
    let map = text(run(&db, "MATCH (count:P {n:1}) RETURN count {.n} AS m"));
    assert!(map[0].contains('n'), "{map:?}");
    let map = text(run(&db, "MATCH (count:P {n:1}) RETURN count {n: 2} AS m"));
    assert!(map[0].contains('2'), "{map:?}");
}

#[test]
fn collect_and_pattern_comprehensions_build_lists() {
    let (_dir, db) = setup();
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN COLLECT { MATCH (a)-->(b) RETURN b.n ORDER BY b.n DESC } AS l",
        &["[3, 2]"],
    );
    check(
        &db,
        "MATCH (a:P) RETURN a.n, [(a)-[:T]->(b) | b.n] AS l ORDER BY a.n",
        &["1 [2, 3]", "2 [4]", "3 [4]", "4 []", "5 []", "6 []"],
    );
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN [p = (a)-[:T*1..2]->(b) WHERE b.n > 3 | length(p)] AS l, [(a)-[r]->(b) WHERE b.n = 2 | type(r) + toString(b.n)] AS t",
        &["[2, 2] [T2]"],
    );
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN [(a)-->(b) | [(b)-->(c) | c.n + a.n]] AS l, size([(a)-->(b) | b]) AS s",
        &["[[5], [5]] 2"],
    );
    // Lists that only look like a pattern.
    check(
        &db,
        "WITH 1 AS a, 2 AS b RETURN [(a) - (b)] AS x, [(a), (b)] AS y, [x IN [1, 2] | (x)] AS z, [(a) = 1] AS e",
        &["[-1] [1, 2] [1, 2] [true]"],
    );
    let error = fails(&db, "MATCH (a:P) RETURN [(a)-->(b) | count(b)] AS l");
    assert!(error.contains("cannot aggregate"), "{error}");
    let error = fails(
        &db,
        "MATCH (a:P) RETURN COLLECT { MATCH (a)-->(b) RETURN b, a.n } AS l",
    );
    assert!(error.contains("one column"), "{error}");
}

#[test]
fn call_subqueries_join_their_rows_to_the_outer_row() {
    let (_dir, db) = setup();
    for call in [
        "CALL { WITH a MATCH (a)-->(b) RETURN b.n AS m }",
        "CALL (a) { MATCH (a)-->(b) RETURN b.n AS m }",
        "CALL (*) { MATCH (a)-->(b) RETURN b.n AS m }",
        "CALL { WITH * MATCH (a)-->(b) RETURN b.n AS m }",
    ] {
        // An outer row without results is gone.
        check(
            &db,
            &format!("MATCH (a:P) {call} RETURN a.n, m ORDER BY a.n, m"),
            &["1 2", "1 3", "2 4", "3 4", "4 5"],
        );
    }
    // Grouping always has its row; ORDER BY and LIMIT are per outer row.
    check(
        &db,
        "MATCH (a:P) CALL { WITH a MATCH (a)-->(b) RETURN count(b) AS c } RETURN a.n, c ORDER BY a.n",
        &["1 2", "2 1", "3 1", "4 1", "5 0", "6 0"],
    );
    check(
        &db,
        "MATCH (a:P) CALL { WITH a MATCH (a)-->(b) RETURN b ORDER BY b.n DESC LIMIT 1 } RETURN a.n, b.n ORDER BY a.n",
        &["1 3", "2 4", "3 4", "4 5"],
    );
    // UNION per outer row, distinct or not, each branch with its own import.
    let union = |all: &str| {
        format!("MATCH (a:P) WHERE a.n < 3 CALL {{ WITH a MATCH (a)-->(b) RETURN b.n > 0 AS v UNION{all} WITH a RETURN true AS v }} RETURN a.n, count(v) AS n ORDER BY a.n")
    };
    check(&db, &union(""), &["1 1", "2 1"]);
    check(&db, &union(" ALL"), &["1 3", "2 2"]);
    // Alone, first, twice, nested, and before an aggregate.
    check(
        &db,
        "CALL { MATCH (a:P) RETURN count(a) AS c } RETURN c",
        &["6"],
    );
    check(
        &db,
        "UNWIND [1, 2] AS x CALL { WITH x CALL { WITH x RETURN x * 10 AS y } RETURN y + 1 AS z } RETURN x, z",
        &["1 11", "2 21"],
    );
    check(
        &db,
        "MATCH (a:P) CALL { WITH a MATCH (a)-->(b) RETURN b } CALL { WITH b MATCH (b)-->(c) RETURN c } RETURN sum(c.n) AS s",
        &["18"],
    );
    // What is not imported is a new variable.
    check(
        &db,
        "MATCH (a:P {n:1}) CALL { MATCH (a:P) RETURN count(a) AS c } RETURN c",
        &["6"],
    );
    // A returned node is the start of the next pattern.
    check(
        &db,
        "CALL { MATCH (a:P {n:1}) RETURN a } MATCH (a)-->(b) RETURN b.n ORDER BY b.n",
        &["2", "3"],
    );
    // A leading WITH that reads nothing outside is an ordinary WITH.
    check(
        &db,
        "CALL { WITH 1 AS x RETURN x + 1 AS y } RETURN y",
        &["2"],
    );
    // A write outside, a subquery read before it.
    run(
        &db,
        "MATCH (a:P {n:1}) CALL { WITH a MATCH (a)-->(b) RETURN count(b) AS c } SET a.n = 100 + c",
    );
    check(&db, "MATCH (a:P {entity_id:'p1'}) RETURN a.n", &["102"]);
    // The value reads the merged node and the relationship just written.
    check(
        &db,
        "MATCH (b:P {n:6}) MERGE (a:P {entity_id:'p1'}) MERGE (a)-[:T]->(b) SET a.n = COUNT { (a)-->() } RETURN a.n",
        &["3"],
    );
    check(
        &db,
        "MERGE (a:P {entity_id:'p1'}) SET a.n = COUNT { (a)-->() } + 1 RETURN a.n",
        &["4"],
    );
}

#[test]
fn subquery_mistakes_are_client_errors() {
    let (_dir, db) = setup();
    for (query, message) in [
        (
            "MATCH (a:P) CALL { WITH a MATCH (a)-->(b) } RETURN a",
            "RETURN",
        ),
        (
            "MATCH (a:P) CALL { WITH a RETURN a } RETURN a",
            "already declared",
        ),
        (
            "MATCH (a:P) CALL { WITH a AS b RETURN b } RETURN b",
            "can only name",
        ),
        (
            "MATCH (a:P) CALL { WITH a WHERE a.n > 1 RETURN 1 AS x } RETURN x",
            "can only name",
        ),
        (
            "MATCH (a:P) CALL (zz) { RETURN 1 AS x } RETURN x",
            "unknown variable zz",
        ),
        (
            "MATCH (a:P) CALL { CALL db.createLabel('X') RETURN 1 AS x } RETURN a",
            "must be the only clause",
        ),
        (
            "CALL { CALL db.checkpoint('x') YIELD path RETURN path } RETURN path",
            "checkpoint",
        ),
        (
            "MATCH (a:P) RETURN COUNT { CALL { WITH a SET a.n = 0 } RETURN a } AS e",
            "no writes",
        ),
        (
            "MATCH (a:P) FOREACH (x IN [1] | RETURN x)",
            "FOREACH only takes",
        ),
        (
            "MATCH (a:P) FOREACH (x IN [1] | ) RETURN a",
            "expected a write",
        ),
        (
            "MATCH (a:P) CALL { WITH a SET a.n = 1 UNION WITH a RETURN 1 AS x } RETURN a",
            "same column names",
        ),
        (
            "MATCH (a:P) RETURN EXISTS { CREATE (b:P {entity_id:'x'}) } AS e",
            "no writes",
        ),
        (
            "MATCH (a:P) RETURN a LIMIT COUNT { (a) }",
            "row-independent",
        ),
        (
            "MATCH (a:P) RETURN COUNT { (a)-->(b) WHERE zz.n = 1 } AS c",
            "zz",
        ),
        (
            "MATCH (a:P) RETURN count(*) + COUNT { (a)-->() } AS c",
            "aggregate",
        ),
        (
            "CALL { RETURN 1 AS x UNION RETURN 2 AS y } RETURN x",
            "same column names",
        ),
        ("MATCH (a:P) RETURN EXISTS { (a)-->() AS e", "expected"),
    ] {
        let error = fails(&db, query);
        assert!(error.contains(message), "{query}: {error}");
    }
    check(&db, "MATCH (a:P) RETURN count(*) AS n", &["6"]);
}

/// Each run reads what the ones before it wrote, a run without RETURN keeps its row, and what a
/// run bound stays inside.
#[test]
fn call_subqueries_write_once_per_row() {
    let (_dir, db) = setup();
    for (query, rows) in [
        (
            "MATCH (a:P) WHERE a.n < 3 CALL { WITH a CREATE (b:Q {entity_id: 'q' + toString(a.n), n: a.n * 10}), (a)-[:U {w: 9}]->(a) RETURN b } RETURN a.n, b.n ORDER BY a.n",
            &["1 10", "2 20"][..],
        ),
        // Runs in turn: the third row finds what the first created.
        (
            "UNWIND [7, 8, 7] AS i CALL { WITH i MERGE (c:Q {entity_id: 'm' + toString(i)}) ON CREATE SET c.n = 1 ON MATCH SET c.n = c.n + 1 RETURN c.n AS n } RETURN i, n",
            &["7 1", "8 1", "7 2"],
        ),
        (
            "UNWIND [1, 2, 3] AS i CALL { MATCH (c:Q) WITH count(c) AS n CREATE (:Q {entity_id: 'c' + toString(n)}) RETURN n } RETURN i, n",
            &["1 4", "2 5", "3 6"],
        ),
        // No RETURN: the row goes on, once, whatever happened inside.
        (
            "MATCH (a:P) CALL { WITH a UNWIND [1, 2] AS x SET a.n = a.n + x } RETURN sum(a.n) AS s",
            &["39"],
        ),
        (
            "MATCH (a:P {entity_id:'p6'}) CALL (a) { MATCH (a)-[:U]->(b) SET b.n = 0 } RETURN count(*) AS n",
            &["1"],
        ),
        // The imports come back after grouping.
        (
            "MATCH (a:P {entity_id:'p1'}) CALL (a) { MATCH (a)-[:T]->(b:P) WITH count(b) AS c SET a.n = c RETURN c } RETURN a.n, c",
            &["2 2"],
        ),
        (
            "MATCH (a:P) WHERE a.entity_id < 'p3' CALL { WITH a WITH a WHERE a.entity_id = 'p1' SET a.n = 50 RETURN 'one' AS k UNION WITH a WITH a WHERE a.entity_id <> 'p1' SET a.n = 60 RETURN 'other' AS k } RETURN a.n, k ORDER BY k",
            &["50 one", "60 other"],
        ),
        (
            "UNWIND [1, 2] AS i CALL { WITH i UNWIND [1, 1] AS j CREATE (:Q {entity_id: 'u' + toString(COUNT { (:Q) })}) RETURN i AS x UNION WITH i RETURN i AS x } RETURN x",
            &["1", "2"],
        ),
        // Nested, and a delete.
        (
            "CALL { MATCH (a:P {entity_id:'p4'}) CALL { WITH a MATCH (a)-[r:U]->() DELETE r } RETURN a } RETURN COUNT { (a)-->() } AS n",
            &["0"],
        ),
        ("CALL { CREATE (:Q {entity_id: 'alone'}) } RETURN 1 AS x", &["1"]),
        ("CALL { CALL db.labels() YIELD label RETURN count(label) AS n } RETURN n", &["2"]),
    ] {
        check(&db, query, rows);
    }
    run(&db, "MATCH (q:Q) CALL { WITH q DETACH DELETE q }");
    check(&db, "MATCH (q:Q) RETURN count(q) AS n", &["0"]);
}

#[test]
fn foreach_writes_for_each_element() {
    let (_dir, db) = setup();
    for (query, rows) in [
        (
            "UNWIND [1, 2] AS x FOREACH (y IN [1, 2] | CREATE (:Q {entity_id: toString(x) + toString(y), n: x * y})) RETURN x",
            &["1", "2"][..],
        ),
        ("MATCH (q:Q) RETURN sum(q.n) AS s", &["9"]),
        // The usual way to write only on a condition.
        (
            "MATCH (a:P) FOREACH (_ IN CASE WHEN a.n > 4 THEN [1] ELSE [] END | SET a.n = 0) RETURN count(*) AS rows, sum(a.n) AS s",
            &["6 10"],
        ),
        (
            "MATCH p = (:P {entity_id:'p1'})-[:T]->(:P {entity_id:'p2'})-[:T]->(:P) FOREACH (n IN nodes(p) | SET n.n = 100) RETURN count(*) AS n",
            &["1"],
        ),
        ("MATCH (a:P {n: 100}) RETURN count(a) AS n", &["3"]),
        (
            "MATCH (a:P {entity_id:'p1'}) FOREACH (x IN [1, 2] | FOREACH (y IN [10] | SET a.n = a.n + x * y) SET a.n = a.n + 1) RETURN a.n",
            &["132"],
        ),
        (
            "MATCH (a:P {entity_id:'p1'}) FOREACH (x IN null | SET a.n = 0) RETURN a.n",
            &["132"],
        ),
    ] {
        check(&db, query, rows);
    }
}

/// A write is refused wherever it stands, before anything runs.
#[test]
fn nested_writes_need_the_right_to_write() {
    let (_dir, db) = setup();
    for query in [
        "MATCH (a:P) CALL { WITH a SET a.n = 0 } RETURN a",
        "MATCH (a:P) CALL { WITH a CALL { WITH a DETACH DELETE a } } RETURN a",
        "MATCH (a:P) FOREACH (x IN [1] | SET a.n = 0)",
        "RETURN 1 AS x UNION CALL { CREATE (:Q {entity_id: 'x'}) RETURN 1 AS x } RETURN x",
    ] {
        let mut reader = QueryTransaction::begin(&db).unwrap();
        let access = QueryAccess {
            write: false,
            ..QueryAccess::UNRESTRICTED
        };
        let error = reader
            .run_with_access(query, &BTreeMap::new(), access)
            .unwrap_err();
        assert!(matches!(error, ExecError::Forbidden(_)), "{query}: {error}");
        // A row policy, even an open one, only reads.
        for policy in [
            ReadVisibility {
                allow_all: true,
                ..Default::default()
            },
            ReadVisibility::default(),
        ] {
            let mut governed = QueryTransaction::begin(&db)
                .unwrap()
                .with_read_visibility(policy)
                .unwrap();
            let error = governed.run(query, &BTreeMap::new()).unwrap_err();
            assert!(matches!(error, ExecError::Forbidden(_)), "{query}: {error}");
        }
    }
    check(&db, "MATCH (a:P) RETURN sum(a.n) AS s", &["21"]);
}

#[test]
fn shortest_paths_between_bound_nodes() {
    let (_dir, db) = setup();
    let ends = "MATCH (a:P {n:1}), (b:P {n:5})";
    check(
        &db,
        &format!("{ends} RETURN length(shortestPath((a)-[*]->(b))) AS l, [x IN nodes(shortestPath((a)-[:T|U*..5]->(b))) | x.n][2] AS n, size(relationships(shortestPath((b)<-[*]-(a)))) AS r"),
        &["3 4 3"],
    );
    // Bounds, types, direction, no path.
    check(
        &db,
        &format!("{ends} RETURN shortestPath((a)-[*..2]->(b)) AS short, shortestPath((a)-[:T*]->(b)) AS typed, shortestPath((a)<-[*]-(b)) AS back, shortestPath((a)-[:NOPE*]->(b)) AS unknown, length(shortestPath((b)-[*]-(a))) AS any, shortestPath((a)-[]->(b)) AS one"),
        &["null null null null 3 null"],
    );
    // Every shortest path, and only those.
    for q in [
        "MATCH (a:P {n:1}), (b:P {n:5}) MATCH p = allShortestPaths((a)-[*]->(b)) RETURN [x IN nodes(p) | x.n] AS l ORDER BY l",
        "MATCH p = allShortestPaths((:P {n:1})-[:T|U|T*]->(:P {n:5})) RETURN [x IN nodes(p) | x.n] AS l ORDER BY l",
        "MATCH (a:P {n:1}), (b:P {n:5}) UNWIND allShortestPaths((a)-[*]->(b)) AS p RETURN [x IN nodes(p) | x.n] AS l ORDER BY l",
    ] {
        check(&db, q, &["[1, 2, 4, 5]", "[1, 3, 4, 5]"]);
    }
    check(
        &db,
        "MATCH p = shortestPath((a:P {n:1})-[r*]->(b:P)) RETURN b.n, length(p), size(r) ORDER BY b.n",
        &["2 1 1", "3 1 1", "4 2 2", "5 3 3"],
    );
    // A node and itself: no path, but the empty one when zero is allowed.
    check(
        &db,
        "MATCH (a:P {n:1}) RETURN shortestPath((a)-[*]-(a)) AS p, length(shortestPath((a)-[*0..]->(a))) AS z",
        &["null 0"],
    );
    // OPTIONAL MATCH keeps the row.
    check(
        &db,
        "MATCH (a:P {n:1}), (b:P {n:6}) OPTIONAL MATCH p = shortestPath((a)-[*]-(b)) RETURN p IS NULL AS e",
        &["true"],
    );
    // Parallel relationships are different paths.
    link(&db, "p4", "T", "p5", "open");
    check(
        &db,
        "MATCH p = allShortestPaths((:P {n:4})-[*]->(:P {n:5})) RETURN type(relationships(p)[0]) AS t ORDER BY t",
        &["T", "U"],
    );
    for (query, message) in [
        (
            "MATCH (a:P) RETURN shortestPath((a)-[*2..]->(a)) AS p",
            "minimum length",
        ),
        (
            "MATCH (a:P) RETURN shortestPath((a)-->()-->(a)) AS p",
            "one relationship",
        ),
        (
            "MATCH (a:P) RETURN shortestPath((a)-[*]->(b)) AS p",
            "both nodes bound",
        ),
        (
            "MATCH p = shortestPath((a:P)-[*]->(b:P)) WHERE length(p) > 2 RETURN p",
            "WHERE on p",
        ),
        ("CREATE shortestPath((a:P)-[:T]->(b:P))", "shortestPath"),
    ] {
        let error = fails(&db, query);
        assert!(error.contains(message), "{query}: {error}");
    }
}

/// A subquery that starts at an outer node reads that node's relationships, not a label.
#[test]
fn correlated_subqueries_are_anchored_on_the_bound_node() {
    let (_dir, db) = setup();
    for query in [
        "MATCH (a:P {entity_id:'p1'}) WHERE EXISTS { (b:P)<-[:T]-(a:P) } RETURN a.n",
        "MATCH (a:P {entity_id:'p1'}) RETURN COUNT { (b:P)<-[:T]-(a:P) } AS c",
        "MATCH (a:P {entity_id:'p1'}) RETURN [(b:P)<-[:T]-(a) | b.n] AS l",
        "MATCH (a:P {entity_id:'p1'}) CALL { WITH a MATCH (b:P)<-[:T]-(a:P) RETURN b } RETURN b.n",
        "MATCH (a:P {entity_id:'p1'}) MATCH (b:P {entity_id:'p5'}) RETURN shortestPath((a)-[*]->(b)) AS p",
    ] {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let plan = tx.run(&format!("EXPLAIN {query}"), &BTreeMap::new());
        let plan = text(plan.unwrap().rows);
        assert!(plan.iter().any(|r| r.contains("Subquery")), "{plan:?}");
        let bound = plan.iter().filter(|r| r.contains("Bound")).count();
        assert!(bound >= 1, "{query}: {plan:?}");
        assert!(!plan.iter().any(|r| r.contains("Scan")), "{query}: {plan:?}");
    }
}

#[test]
fn deep_nesting_is_a_clear_error() {
    let (_dir, db) = setup();
    let nested = |depth: usize| {
        let mut q = String::from("RETURN 1 AS x");
        for _ in 0..depth {
            q = format!("MATCH (:P {{n:1}}) WHERE EXISTS {{ {q} }} RETURN 1 AS x");
        }
        q
    };
    check(&db, &nested(8), &["1"]);
    let error = fails(&db, &nested(9));
    assert!(error.contains("nested deeper than 8"), "{error}");
    let mut call = String::from("RETURN 1 AS x");
    for _ in 0..200 {
        call = format!("CALL {{ {call} }} RETURN x");
    }
    assert!(fails(&db, &call).contains("nested deeper"));
    // Long expressions inside a subquery count for the expression around it.
    let long = vec!["1"; 600].join(" + ");
    let q = format!("RETURN COUNT {{ MATCH (a:P) WHERE a.n < {long} }} + {long} AS n");
    assert!(fails(&db, &q).contains("nested deeper than 1024"), "depth");
    // Brackets that could be a pattern comprehension parse in linear time.
    let start = Instant::now();
    let q = format!("RETURN {}1{} AS x", "[(".repeat(25), ")]".repeat(25));
    run(&db, &q);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn memory_and_the_deadline_apply_inside_and_are_given_back() {
    let (_dir, db) = setup();
    let run = |query: &str, bytes: usize, timeout: Option<Duration>| {
        execute_with_limits(
            &db,
            query,
            &BTreeMap::new(),
            ExecutionLimits {
                memory_bytes: bytes,
                timeout,
            },
        )
    };
    for query in [
        "RETURN size(COLLECT { UNWIND range(1, 200000) AS x RETURN x }) AS n",
        "RETURN COUNT { UNWIND range(1, 200000) AS x RETURN DISTINCT x } AS n",
        "CALL { UNWIND range(1, 200000) AS x WITH x ORDER BY x RETURN collect(x) AS l } RETURN size(l) AS n",
    ] {
        let out = run(query, 1 << 20, None);
        assert!(
            matches!(out, Err(ExecError::MemoryLimit { .. })),
            "{query}: {out:?}"
        );
    }
    // 3000 rows that each sort and group 300 values fit where one row does.
    for query in [
        "UNWIND range(1, 3000) AS i RETURN sum(COUNT { UNWIND range(1, 300) AS x WITH DISTINCT x ORDER BY x RETURN x }) AS n",
        "UNWIND range(1, 3000) AS i CALL { WITH i UNWIND range(1, 300) AS x RETURN count(DISTINCT x + i) AS c } RETURN sum(c) AS n",
        "UNWIND range(1, 3000) AS i CALL { WITH i UNWIND range(1, 300) AS x RETURN x AS c UNION RETURN 1 AS c } RETURN count(c) AS n",
        "UNWIND range(1, 3000) AS i RETURN sum(size(COLLECT { UNWIND range(1, 300) AS x RETURN x })) AS n",
    ] {
        let out = run(query, 2 << 20, None).unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(text(out.rows), ["900000"], "{query}");
    }
    let forever = "RETURN COUNT { UNWIND range(1, 100000) AS x UNWIND range(1, 100000) AS y WITH x, y WHERE x < 0 RETURN x } AS n";
    let start = Instant::now();
    let out = run(forever, usize::MAX, Some(Duration::from_millis(200)));
    assert!(matches!(out, Err(ExecError::TimedOut)), "{out:?}");
    assert!(start.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_parallel_scan_with_subqueries_equals_the_sequential_rows() {
    let (_dir, db) = open(edge_types());
    // Above the parallel threshold (50k), in batches.
    for start in (0..60_000).step_by(10_000) {
        run(
            &db,
            &format!(
                "UNWIND range({start}, {}) AS i CREATE (:P {{entity_id: 'p' + toString(i), n: i}})",
                start + 9_999
            ),
        );
    }
    run(&db, "MATCH (a:P {entity_id:'p7'}) UNWIND range(100, 199) AS i MATCH (b:P {entity_id:'p' + toString(i)}) CREATE (b)-[:T {w:1}]->(a)");
    // The label scan inside is whole in every worker: 60 000 nodes, not a share of them.
    check(
        &db,
        "MATCH (a:P) WHERE EXISTS { (a)-[:T]->(b) WHERE b.n = 7 } RETURN count(*) AS n, sum(a.n) AS s",
        &["100 14950"],
    );
    check(
        &db,
        "MATCH (a:P) WHERE a.n % 20000 = 0 RETURN sum(COUNT { (:P) }) AS n",
        &["180000"],
    );
    check(
        &db,
        "MATCH (a:P) CALL { WITH a MATCH (a)-[:T]->(b) RETURN b.n AS m } RETURN m, count(*) AS n",
        &["7 100"],
    );
    let rows = run(&db, "MATCH (a:P) WHERE EXISTS { (a)-[:T]->() } RETURN a.n");
    let expected: Vec<String> = (100..200).map(|n| n.to_string()).collect();
    assert_eq!(text(rows), expected);
}

fn read(db: &Database, query: &str, visibility: &ReadVisibility) -> Vec<String> {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(visibility.clone())
        .unwrap();
    let access = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let rows = tx
        .run_with_access(query, &BTreeMap::new(), access)
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows;
    text(rows)
}

/// Every construct, under every kind of reader. The graph is p1 -> p2 -> p4 and
/// p1 -> p3 -> p4 -> p5, `ana` may read all but p2, which names her in its deny list; p3
/// comes from connector c2, the others from c1; p4 -> p5 comes from table `secret`.
#[test]
fn every_subquery_judges_every_node_and_relationship() {
    let (_dir, db) = open(edge_types());
    for n in 1..=5 {
        run(&db, &format!("CREATE (:P {{entity_id:'p{n}', n:{n}}})"));
        let deny = if n == 2 { "['ana']" } else { "[]" };
        let connector = if n == 3 { "c2" } else { "c1" };
        run(&db, &format!("CALL db.setNodeAcl({{label:'P',entityId:'p{n}',allow:['ana','bob'],deny:{deny},connectorIds:['{connector}'],sources:['open']}}) YIELD updated RETURN updated"));
    }
    for (a, b, source) in [
        ("p1", "p2", "open"),
        ("p1", "p3", "open"),
        ("p2", "p4", "open"),
        ("p3", "p4", "open"),
        ("p4", "p5", "secret"),
    ] {
        link(&db, a, "T", b, source);
    }
    let reader = |principal: &str, connectors: &[&str]| ReadVisibility {
        principals: vec![principal.into()],
        allowed_connectors: Some(connectors.iter().map(|c| c.to_string()).collect()),
        table_scope: Some(TableScope {
            names: vec!["secret".into()],
            allow: false,
        }),
        ..Default::default()
    };
    let nobody = reader("eve", &["c1", "c2"]);
    let ana = reader("ana", &["c1", "c2"]);
    let ana_c1 = reader("ana", &["c1"]);
    let bob = reader("bob", &["c1", "c2"]);
    let all = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    // Per query: what allow_all, bob (all nodes, not the secret edge), ana (p2 denied),
    // ana on connector c1 only (p3 hidden too: nothing in the middle is left) and nobody get.
    let from1 = "MATCH (a:P {entity_id:'p1'})";
    let to = |n: u8| format!("MATCH (a:P {{entity_id:'p1'}}), (b:P {{entity_id:'p{n}'}})");
    let cases: Vec<(String, [&[&str]; 5])> = vec![
        (
            format!("{from1} RETURN COUNT {{ (a)-->() }} AS n, EXISTS {{ (a)-->({{n:2}}) }} AS e"),
            [&["2 true"], &["2 true"], &["1 false"], &["0 false"], &[]],
        ),
        (
            format!("{from1} RETURN COUNT {{ (a)-[*]->(b) }} AS n, EXISTS {{ (a)-->()-->(c) }} AS e"),
            [&["6 true"], &["4 true"], &["2 true"], &["0 false"], &[]],
        ),
        (
            "RETURN COUNT { (:P) } AS n, COUNT { ()-->() } AS e".into(),
            [&["5 5"], &["5 4"], &["4 2"], &["3 0"], &["0 0"]],
        ),
        (
            format!("{from1} RETURN [(a)-->(b) | b.n] AS l, COLLECT {{ MATCH (a)-->()-->(c) RETURN c.n }} AS c"),
            [&["[2, 3] [4, 4]"], &["[2, 3] [4, 4]"], &["[3] [4]"], &["[] []"], &[]],
        ),
        (
            format!("{from1} CALL {{ WITH a MATCH (a)-->(b) RETURN count(b) AS c, max(b.n) AS m }} RETURN c, m"),
            [&["2 3"], &["2 3"], &["1 3"], &["0 null"], &[]],
        ),
        (
            "MATCH (a:P) WHERE NOT EXISTS { (a)-->() } CALL (a) { RETURN a.n AS n } RETURN n ORDER BY n".into(),
            [&["5"], &["4", "5"], &["4", "5"], &["1", "4", "5"], &[]],
        ),
        (
            format!("{} RETURN length(shortestPath((a)-[*]->(b))) AS l, size(allShortestPaths((a)-[*]-(b))) AS n", to(4)),
            [&["2 2"], &["2 2"], &["2 1"], &["null 0"], &[]],
        ),
        (
            format!("{} MATCH p = allShortestPaths((a)-[*]->(b)) RETURN [x IN nodes(p) | x.n] AS l ORDER BY l", to(4)),
            [
                &["[1, 2, 4]", "[1, 3, 4]"],
                &["[1, 2, 4]", "[1, 3, 4]"],
                &["[1, 3, 4]"],
                &[],
                &[],
            ],
        ),
        // The last relationship is hidden, both its nodes are not.
        (
            format!("{} RETURN shortestPath((a)-[*]->(b)) IS NULL AS none", to(5)),
            [&["false"], &["true"], &["true"], &["true"], &[]],
        ),
        // A hidden end is no end.
        (
            format!("{} RETURN length(shortestPath((a)-[*]->(b))) AS l", to(2)),
            [&["1"], &["1"], &[], &[], &[]],
        ),
        (
            "MATCH p = shortestPath((a:P {n:1})-[*]->(b:P)) RETURN b.n, length(p) ORDER BY b.n".into(),
            [
                &["2 1", "3 1", "4 2", "5 3"],
                &["2 1", "3 1", "4 2"],
                &["3 1", "4 2"],
                &[],
                &[],
            ],
        ),
    ];
    for (query, expected) in &cases {
        for (name, visibility, rows) in [
            ("allow_all", &all, expected[0]),
            ("bob", &bob, expected[1]),
            ("ana", &ana, expected[2]),
            ("ana on c1", &ana_c1, expected[3]),
            ("nobody", &nobody, expected[4]),
        ] {
            assert_eq!(read(&db, query, visibility), rows, "{name}: {query}");
        }
    }
}

/// `[(a)--(b:A|B) | ...]` says what a `MATCH` with the same labels does, to every reader.
#[test]
fn a_pattern_comprehension_takes_label_alternatives() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let schema = r#"{"version":"1","nodes":[{"label":"A","properties":["n"]},
        {"label":"B","properties":["n"]},{"label":"C","properties":["n"]}],"edges":[
        {"type":"T","from":{"label":"A"},"to":{"label":"B"}},
        {"type":"T","from":{"label":"B"},"to":{"label":"C"}},
        {"type":"T","from":{"label":"C"},"to":{"label":"A"}}]}"#;
    db.apply_ontology(&serde_json::from_str(schema).unwrap())
        .unwrap();
    for (label, next) in [("A", "B"), ("B", "C"), ("C", "A")] {
        for i in 0..7 {
            run(
                &db,
                &format!("MERGE (:{label} {{entity_id: '{label}{i}', n: {i}}})"),
            );
            run(
                &db,
                &format!("MERGE (:{next} {{entity_id: '{next}{i}', n: {i}}})"),
            );
        }
    }
    for (from, to, step) in [("A", "B", 3), ("B", "C", 2), ("C", "A", 5), ("A", "B", 1)] {
        for i in 0..7 {
            let j = (i * step + 1) % 7;
            run(&db, &format!("MATCH (a:{from} {{entity_id: '{from}{i}'}}), (b:{to} {{entity_id: '{to}{j}'}}) MERGE (a)-[:T]->(b)"));
        }
    }
    for label in ["A", "B", "C"] {
        for i in 0..7 {
            let reader = if i % 3 == 0 { "bob" } else { "ana" };
            run(&db, &format!("CALL db.setNodeAcl({{label: '{label}', entityId: '{label}{i}', allow: ['{reader}'], deny: []}}) YIELD updated RETURN updated"));
        }
    }
    let policy = ReadVisibility {
        principals: vec!["ana".into()],
        ..Default::default()
    };
    for (pattern, where_) in [
        ("(a)--(b:A|B)", ""),
        ("(a)-->(b:A|B)", " WHERE b.n > 2"),
        ("(a)<--(b:C|A)", " WHERE b.n = 1 OR b.n > a.n"),
        ("(a)-->(:A|B)-->(b:C|B)", ""),
        ("(a)-[:T*1..2]->(b:A|C)", ""),
        ("(a:A|B)--(b:C)", ""),
        ("(a)--(b:A|Missing)", ""),
    ] {
        let list = format!("[{pattern}{where_} | b.entity_id]");
        let query = format!(
            "MATCH (a) WITH a, {list} AS found, {{in: [{list}]}} AS nested, \
             COLLECT {{ MATCH {pattern}{where_} RETURN b.entity_id }} AS expected \
             RETURN a.entity_id, list.sort(found), list.sort(nested.in[0]), list.sort(expected) ORDER BY a.entity_id"
        );
        let mut some = 0;
        for reader in [None, Some(policy.clone())] {
            let mut tx = QueryTransaction::begin(&db).unwrap();
            if let Some(policy) = reader {
                tx = tx.with_read_visibility(policy).unwrap();
            }
            let out = tx.run(&query, &BTreeMap::new());
            for row in out.unwrap_or_else(|e| panic!("{query}: {e}")).rows {
                assert_eq!(row[1], row[3], "{query}");
                assert_eq!(row[2], row[3], "{query}");
                some += usize::from(row[1] != Out::Value(Value::List(vec![])));
            }
        }
        assert!(some > 0, "{query}");
    }
}
