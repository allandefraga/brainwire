//! Search and algorithms as clauses of a larger query: per row, inside `CALL { }`, and before
//! a write of what they found.
use brainwire_core::{acl::ReadVisibility, schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"D","properties":["t","v","rank"]}, {"label":"Q","properties":["ask"]}],
        "edges": [
            {"type":"NEAR","from":{"label":"D"},"to":{"label":"D"},"properties":["score"]},
            {"type":"HIT","from":{"label":"Q"},"to":{"label":"D"}}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    for query in [
        "CREATE FULLTEXT INDEX d_t FOR (d:D) ON EACH [d.t]",
        "CREATE VECTOR INDEX d_v FOR (d:D) ON (d.v) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
        "UNWIND [['a', 'red fox', [1.0, 0.0]], ['b', 'red hen', [0.9, 0.1]], ['c', 'blue hen', [0.0, 1.0]]] AS r CREATE (:D {entity_id: r[0], t: r[1], v: r[2]})",
        "UNWIND [['q1', 'fox'], ['q2', 'hen'], ['q3', 'owl']] AS r CREATE (:Q {entity_id: r[0], ask: r[1]})",
    ] {
        execute(&db, query, &BTreeMap::new()).unwrap();
        db.build_pending_indexes().unwrap();
    }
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

#[track_caller]
fn check(db: &Database, query: &str, expected: &[&str]) {
    let rows = execute(db, query, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows;
    assert_eq!(text(rows), expected, "{query}");
}

const EACH: &str = "MATCH (q:Q) CALL db.index.fulltext.queryNodes('d_t', q.ask) YIELD node";

#[test]
fn a_search_takes_its_words_from_the_row() {
    let (_dir, db) = open();
    check(
        &db,
        &format!("{EACH} RETURN q.entity_id, node.entity_id ORDER BY q.entity_id, node.entity_id"),
        &["q1 a", "q2 b", "q2 c"],
    );
    // One best hit for each row.
    check(
        &db,
        "MATCH (q:Q) CALL { WITH q CALL db.index.fulltext.queryNodes('d_t', q.ask, {limit: 1}) YIELD node RETURN count(node) AS n } RETURN q.entity_id, n ORDER BY q.entity_id",
        &["q1 1", "q2 1", "q3 0"],
    );
    check(
        &db,
        "UNWIND [1, 2] AS n CALL db.index.fulltext.queryNodes('d_t', 'red hen', {limit: n}) YIELD node RETURN n, count(node) ORDER BY n",
        &["1 1", "2 2"],
    );
    // What it finds goes on into a subquery.
    check(
        &db,
        "CALL db.index.vector.queryNodes('d_v', 2, [1.0, 0.0]) YIELD node, score CALL { WITH node MATCH (d:D) WHERE d.t STARTS WITH split(node.t, ' ')[0] RETURN count(d) AS alike } RETURN node.entity_id, alike ORDER BY score DESC",
        &["a 2", "b 2"],
    );
    for (query, message) in [
        (
            "MATCH (q:Q) CALL db.index.fulltext.queryNodes('d_t', q.rank) YIELD node RETURN node",
            "query must be a string",
        ),
        (
            "CALL db.index.fulltext.queryNodes('d_t', x.ask) YIELD node RETURN node",
            "x",
        ),
        (
            "MATCH (q:Q) CALL db.index.fulltext.queryNodes(q.ask, 'fox') YIELD node RETURN node",
            "no full-text index named",
        ),
        (
            "MATCH (q:Q) CALL db.index.fulltext.queryNodes(q.ask) YIELD node RETURN node",
            "requires an index name",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (n:Nope) ON EACH [n.t]",
            "unknown label Nope",
        ),
        (
            "CREATE INDEX FOR ()-[r:NOPE]-() ON (r.t)",
            "unknown edge type NOPE",
        ),
        (
            "CALL db.schema() YIELD name CREATE (:Q {entity_id: name})",
            "cannot share a query with writes",
        ),
    ] {
        let error = execute(&db, query, &BTreeMap::new())
            .expect_err(query)
            .to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
}

#[test]
fn what_a_search_finds_can_be_written() {
    let (_dir, db) = open();
    check(&db, &format!("{EACH} MERGE (q)-[:HIT]->(node)"), &[]);
    check(
        &db,
        "MATCH (q:Q)-[:HIT]->(d) RETURN q.entity_id, d.entity_id ORDER BY q.entity_id, d.entity_id",
        &["q1 a", "q2 b", "q2 c"],
    );
    // The nearest neighbours of each node, linked.
    check(
        &db,
        "MATCH (d:D) CALL db.index.vector.queryNodes('d_v', 2, d.v) YIELD node, score WITH d, node, score WHERE node <> d MERGE (d)-[r:NEAR]->(node) SET r.score = score > 0.9 RETURN d.entity_id, node.entity_id, r.score ORDER BY d.entity_id",
        &["a b true", "b a true", "c b false"],
    );
    check(
        &db,
        "CALL algo.pageRank('D', 'NEAR') YIELD node, score SET node.rank = score > 0.2 RETURN node.entity_id, node.rank ORDER BY node.entity_id",
        &["a true", "b true", "c false"],
    );
    check(
        &db,
        "CALL graph.degree() YIELD node, outDegree WITH node, outDegree WHERE node:D SET node.rank = outDegree WITH node WHERE node.rank > 0 RETURN node.entity_id, node.rank ORDER BY node.entity_id",
        &["a 1", "b 1", "c 1"],
    );
    // A search reads what the clauses before it wrote.
    check(
        &db,
        "CREATE (n:D {entity_id: 'z', t: 'green owl', v: [0.5, 0.5]}) WITH n CALL db.index.fulltext.queryNodes('d_t', 'owl') YIELD node RETURN node.entity_id",
        &["z"],
    );
}

/// Each run judges the reader's access, and a reader without the write grant writes nothing.
#[test]
fn a_restricted_reader_finds_only_what_it_may_see() {
    let (_dir, db) = open();
    let read = |query: &str, visibility: ReadVisibility| {
        let access = QueryAccess {
            write: false,
            instance_admin: false,
        };
        QueryTransaction::begin(&db)
            .unwrap()
            .with_read_visibility(visibility)
            .unwrap()
            .run_with_access(query, &BTreeMap::new(), access)
            .map(|out| text(out.rows))
            .map_err(|e| e.to_string())
    };
    let nothing = ReadVisibility::default;
    let all = || ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    let query = "UNWIND ['fox', 'hen'] AS w CALL db.index.fulltext.queryNodes('d_t', w) YIELD node RETURN w, node.entity_id ORDER BY w, node.entity_id";
    assert_eq!(read(query, all()).unwrap(), ["fox a", "hen b", "hen c"]);
    assert_eq!(read(query, nothing()).unwrap(), [""; 0]);
    for query in [
        "CALL db.index.vector.queryNodes('d_v', 1, [1.0, 0.0]) YIELD node SET node.t = 'x'",
        "CALL { CALL db.memory() YIELD component RETURN component } RETURN component",
        "CALL { CALL db.assertNodeState('D', 'a', {t: 'x'}) RETURN 1 AS x } RETURN x",
        "CALL { CALL db.setNodeAcl('D', 'a', {}) RETURN 1 AS x } RETURN x",
    ] {
        assert!(read(query, all()).is_err(), "{query}");
    }
    check(&db, "MATCH (d:D {entity_id: 'a'}) RETURN d.t", &["red fox"]);
}
