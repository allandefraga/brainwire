//! `CYPHER strict=true`: refuses what openCypher refuses and Brainwire answers without it.
use brainwire_core::{acl::ReadVisibility, schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecError, Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label": "Doc", "properties": ["n", "m", "list"], "indexed_fields": ["m"]}],
        "edges": [{"type": "LINK", "from": {"label": "Doc"}, "to": {"label": "Doc"}, "properties": ["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    ask(&db, "CREATE (a:Doc {entity_id: 'a', n: 2, m: 1})-[:LINK {w: 1}]->(:Doc {entity_id: 'b', n: 3, m: 1})").unwrap();
    (dir, db)
}

fn params() -> BTreeMap<String, Value> {
    let map = Value::Map(BTreeMap::from([("x".to_string(), Value::Int(1))]));
    BTreeMap::from([
        ("float".to_string(), Value::Float(2.0)),
        ("null".to_string(), Value::Null),
        ("maps".to_string(), Value::List(vec![map])),
    ])
}

fn ask(db: &Database, query: &str) -> Result<Vec<Vec<Out>>, String> {
    execute(db, query, &params())
        .map(|output| output.rows)
        .map_err(|e| e.to_string())
}

const PAIR: &str = "MATCH (a:Doc {entity_id: 'a'}), (b:Doc {entity_id: 'b'})";

#[test]
fn strict_refuses_what_the_default_answers() {
    let (_dir, db) = setup();
    for (query, says) in [
        (
            "MATCH (n:Doc) WHERE (n)-[r]->() RETURN n.n",
            "variable r is not defined",
        ),
        (
            "MATCH (n:Doc) WHERE (n)-->(m) RETURN n.n",
            "variable m is not defined",
        ),
        (
            "MATCH (n:Doc) WHERE exists((n)-->(m)) RETURN n.n",
            "variable m is not defined",
        ),
        (
            "MATCH (n:Doc) WITH n AS o MATCH (p:Doc) WHERE (p)-->(n) RETURN p.n",
            "variable n is not defined",
        ),
        (
            "MATCH (n:Doc) CALL (n) { MATCH (o:Doc) WHERE (o)-->(p) RETURN o } RETURN o.n",
            "variable p is not defined",
        ),
        (
            "MATCH (n:Doc) WHERE EXISTS { (n)-->(o) WHERE (o)-->(p) } RETURN n.n",
            "variable p is not defined",
        ),
        ("MATCH (n:Doc) RETURN (n)-->()", "a pattern is a condition"),
        (
            "MATCH (n:Doc) WITH NOT (n)-->() AS x RETURN x",
            "a pattern is a condition",
        ),
        (
            "MATCH (n:Doc) RETURN n.n + 1, n.n + 1 + count(*)",
            "beside an aggregate",
        ),
        (
            "MATCH (n:Doc) RETURN n.n + 1, count(*) AS c ORDER BY n.n + 1 + count(*)",
            "beside an aggregate",
        ),
        (
            "MATCH (n:Doc) RETURN n.m AS m, min(n.n) AS low ORDER BY sum(n.n)",
            "aggregate that is also returned",
        ),
        ("RETURN range(0, 3.0)", "range() takes integers"),
        ("RETURN range(-0.0, 3)", "range() takes integers"),
        (
            "UNWIND range(0, $float) AS x RETURN x",
            "range() takes integers",
        ),
        (
            "MATCH (n:Doc) SET n.list = [{x: 1}]",
            "a property cannot hold a map",
        ),
        (
            "MATCH (n:Doc) SET n.list = $maps",
            "a property cannot hold a map",
        ),
        (
            "MATCH (n:Doc) SET n += {list: $maps}",
            "a property cannot hold a map",
        ),
        (
            "CREATE (:Doc {entity_id: 'c', list: $maps})",
            "a property cannot hold a map",
        ),
        (
            "MERGE (n:Doc {entity_id: 'c'}) ON CREATE SET n.list = $maps",
            "a property cannot hold a map",
        ),
        (
            &format!("{PAIR} MERGE (a)-[:LINK {{w: null}}]->(b)"),
            "property that is null",
        ),
        (
            &format!("{PAIR} MERGE (a)-[:LINK {{w: $null}}]->(b)"),
            "property that is null",
        ),
    ] {
        let strict = ask(&db, &format!("CYPHER strict=true {query}")).unwrap_err();
        assert!(strict.contains(says), "{query}: {strict}");
        let plan = ask(&db, &format!("EXPLAIN CYPHER strict=true {query}"));
        assert!(
            plan.is_err() || strict.contains("(strict)"),
            "{query}: {plan:?}"
        );
        for default in [query.to_string(), format!("cypher STRICT = false {query}")] {
            ask(&db, &default).unwrap_or_else(|e| panic!("{default}: {e}"));
            ask(&db, "MATCH (n:Doc {entity_id: 'c'}) DETACH DELETE n").unwrap();
        }
    }
}

#[test]
fn strict_answers_the_rest_as_the_default_does() {
    let (_dir, db) = setup();
    for query in [
        "MATCH (n:Doc) WHERE (n)-->(:Doc) RETURN n.n",
        "MATCH (n:Doc) RETURN exists((n)-->()) AS x ORDER BY x",
        "MATCH (n:Doc) RETURN n.n AS n, CASE WHEN (n)-->() THEN 1 ELSE 0 END AS x ORDER BY n",
        "MATCH (n:Doc) RETURN n.n AS n, size([(n)-[r]->(o) | o]) AS x ORDER BY n",
        "MATCH (n:Doc) WHERE EXISTS { (n)-[r]->(o) WHERE (n)-->(o) } RETURN n.n",
        "MATCH (n:Doc) WITH collect(n) AS all RETURN size([x IN all WHERE (x)-->()])",
        "MATCH (a:Doc) CALL (a) { MATCH (b:Doc) RETURN * } WITH a, b WHERE (a)-->(b) RETURN a.n, b.n",
        "MATCH (a:Doc) CALL { WITH a MATCH (a)-->(b) WHERE (a)-->(b) RETURN b } WITH * WHERE (a)-->(b) RETURN b.n",
        "MATCH p = (a:Doc)-[r]->(b) WITH *, 1 AS one WHERE (a)-[r]->(b) RETURN one",
        "MATCH (n:Doc) RETURN n.m, n.m + count(*) AS c ORDER BY n.m + count(*)",
        "MATCH (n:Doc) WITH n.m AS m, sum(n.n) AS s ORDER BY sum(n.n), m + s RETURN m, s",
        "MATCH (n:Doc) RETURN n.m AS m, count(CASE WHEN EXISTS { (n)-->() } THEN 1 END) AS c ORDER BY count(CASE WHEN EXISTS { (n)-->() } THEN 1 END)",
        "MATCH (n:Doc) RETURN n.m AS m, [x IN collect(n.n) | x + n.m] AS l",
        "MATCH (n:Doc {entity_id: 'a'}) RETURN range(0, n.n)",
        "MATCH (n:Doc {entity_id: 'a'}) SET n.list = [1, 2] SET n += {m: 1} RETURN n.list",
        "MERGE (n:Doc {entity_id: 'a', m: 1}) ON MATCH SET n.list = null RETURN n.n",
        "UNWIND [{id: 'z', props: {n: 7}}] AS row MERGE (n:Doc {entity_id: row.id}) SET n += row.props RETURN n.n",
        "MATCH (a:Doc {entity_id: 'a'}), (z:Doc {entity_id: 'z'}) SET z = a RETURN z.n",
        "SHOW INDEXES",
    ] {
        let default = ask(&db, query).unwrap_or_else(|e| panic!("{query}: {e}"));
        assert_eq!(ask(&db, &format!("// a load\nCYPHER strict=true {query}")).as_ref(), Ok(&default), "{query}");
    }
    // The class of the error is that of openCypher, for a constant too.
    for (query, class) in [
        ("MATCH (n:Doc) SET n.list = [{x: 1}]", "TypeError"),
        ("MATCH (n:Doc) SET n += {list: [{x: 1}]}", "TypeError"),
        ("RETURN range(0, 1.0)", "ArgumentError"),
        (
            "MERGE (:Doc {entity_id: 'a'})-[:LINK {w: null}]->(:Doc {entity_id: 'b'})",
            "SemanticError",
        ),
    ] {
        match execute(&db, &format!("CYPHER strict=true {query}"), &params()) {
            Err(ExecError::Statement { code, .. }) => {
                assert!(code.ends_with(class), "{query}: {code}")
            }
            other => panic!("{query}: {:?}", other.map(|o| o.rows)),
        }
    }
    // Only the option itself is read, and what guards a value cannot be called.
    for query in [
        "CYPHER RETURN 1",
        "CYPHER strict=1 RETURN 1",
        "CYPHER strict=true",
        "CYPHER strict=true CYPHER strict=true RETURN 1",
        "RETURN `strict integer`(1.0)",
    ] {
        assert!(ask(&db, query).is_err(), "{query}");
    }
}

/// A restricted reader gets the same answer or the same error whether or not a node it cannot see
/// holds a value that strict mode refuses.
#[test]
fn a_hidden_value_raises_nothing() {
    let answers = |hidden: bool| {
        let (_dir, db) = setup();
        let mut ids = vec!["a", "b"];
        if hidden {
            ids.push("secret");
            ask(
                &db,
                "CREATE (:Doc {entity_id: 'secret', n: 2.0, m: 1, list: [1.0]})",
            )
            .unwrap();
            ask(&db, "MATCH (a:Doc {entity_id: 'a'}), (s:Doc {entity_id: 'secret'}) MERGE (a)-[:LINK {w: 2.0}]->(s)").unwrap();
        }
        for id in ids {
            let who = if id == "secret" { "root" } else { "ana" };
            ask(&db, &format!("CALL db.setNodeAcl({{label: 'Doc', entityId: '{id}', allow: ['{who}'], deny: []}}) YIELD updated RETURN updated")).unwrap();
        }
        [
            "MATCH (d:Doc) RETURN d.entity_id, range(0, d.n) ORDER BY d.entity_id",
            "MATCH (d:Doc {m: 1}) WHERE size(range(0, d.n)) > 0 RETURN count(d)",
            "MATCH (d:Doc {entity_id: 'secret'}) RETURN range(0, d.n)",
            "MATCH (d:Doc) WHERE d.entity_id = 'secret' AND size(range(0, d.n)) > 0 RETURN d.n",
            "MATCH (:Doc {entity_id: 'a'})-[r:LINK]->(d) RETURN range(0, r.w), range(0, d.n)",
            "MATCH (d:Doc) UNWIND range(0, d.n) AS x RETURN sum(x)",
            "MATCH (d:Doc) WHERE (d)-[r]->() RETURN d.n",
            "MATCH (d:Doc) RETURN range(0, d.n * 1.0)",
        ]
        .map(|query| {
            let visibility = ReadVisibility {
                principals: ["ana".to_string()].into(),
                ..Default::default()
            };
            let mut reader = QueryTransaction::begin(&db)
                .unwrap()
                .with_read_visibility(visibility)
                .unwrap();
            let answer = reader.run(&format!("CYPHER strict=true {query}"), &params());
            answer.map(|output| output.rows).map_err(|e| e.to_string())
        })
    };
    let (without, with) = (answers(false), answers(true));
    assert_eq!(without, with);
    assert!(without[..6].iter().all(Result::is_ok), "{without:?}");
    assert!(without[6..].iter().all(Result::is_err), "{without:?}");
}
