//! Vector indexes in both dialects, against an exact oracle computed here.
use std::collections::BTreeMap;
use std::time::Duration;

use brainwire_core::acl::ReadVisibility;
use brainwire_core::schema::GraphMapping;
use brainwire_core::value::Value;
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryAccess, QueryOutput,
    QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

const MAPPING: &str = r#"{"version":"1",
 "nodes":[{"label":"Doc","properties":["embedding","title"]},{"label":"Other","properties":["embedding"]}],
 "edges":[{"type":"NEXT","from":{"label":"Doc"},"to":{"label":"Doc"}}]}"#;
const READ: QueryAccess = QueryAccess {
    write: false,
    instance_admin: false,
};
const DIMENSIONS: usize = 24;

fn open_at(path: &std::path::Path) -> Database {
    Database::open(path, &Resources::new(StoreConfig::for_tests())).unwrap()
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = open_at(dir.path());
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn run(db: &Database, query: &str) -> QueryOutput {
    execute(db, query, &BTreeMap::new()).unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn error(db: &Database, query: &str) -> String {
    execute(db, query, &BTreeMap::new())
        .expect_err(query)
        .to_string()
}

fn create(db: &Database, similarity: &str, dimensions: usize) {
    run(
        db,
        &format!(
            "CREATE VECTOR INDEX docs IF NOT EXISTS FOR (d:Doc) ON (d.embedding) OPTIONS \
             {{indexConfig: {{`vector.dimensions`: {dimensions}, `vector.similarity_function`: '{similarity}'}}}}"
        ),
    );
    db.build_pending_indexes().unwrap();
}

/// A small deterministic generator: the tests must not depend on the run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64 * 2.0 - 1.0
    }

    /// Exact in 32 bits, so the oracle and the engine start from the same numbers.
    fn vector(&mut self) -> Vec<f64> {
        (0..DIMENSIONS)
            .map(|_| f64::from(self.unit() as f32))
            .collect()
    }
}

fn floats(v: &[f64]) -> Value {
    Value::List(v.iter().map(|&x| Value::Float(x)).collect())
}

fn insert(db: &Database, vectors: &BTreeMap<String, Vec<f64>>) {
    let rows = vectors
        .iter()
        .map(|(id, v)| {
            Value::Map(BTreeMap::from([
                ("id".into(), Value::Str(id.clone())),
                ("v".into(), floats(v)),
            ]))
        })
        .collect();
    let params = BTreeMap::from([("rows".into(), Value::List(rows))]);
    execute(
        db,
        "UNWIND $rows AS r CREATE (:Doc {entity_id: r.id, embedding: r.v})",
        &params,
    )
    .unwrap();
}

const NEO4J: &str = "CALL db.index.vector.queryNodes('docs', $k, $q) YIELD node, score RETURN node.entity_id, score";
const FALKORDB: &str = "CALL db.idx.vector.queryNodes('Doc', 'embedding', $k, vecf32($q)) YIELD node, score RETURN node.entity_id, score";

fn params(q: &[f64], k: i64) -> BTreeMap<String, Value> {
    BTreeMap::from([("q".into(), floats(q)), ("k".into(), Value::Int(k))])
}

fn hits(output: QueryOutput) -> Vec<(String, f64)> {
    output
        .rows
        .into_iter()
        .map(|row| match &row[..] {
            [Out::Value(Value::Str(id)), Out::Value(Value::Float(score))] => (id.clone(), *score),
            other => panic!("unexpected row {other:?}"),
        })
        .collect()
}

fn search(db: &Database, q: &[f64], k: i64) -> Vec<(String, f64)> {
    hits(execute(db, NEO4J, &params(q, k)).unwrap())
}

fn score(similarity: &str, a: &[f64], b: &[f64]) -> f64 {
    let dot = |a: &[f64], b: &[f64]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f64>();
    match similarity {
        "cosine" => (1.0 + dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()) / 2.0,
        _ => 1.0 / (1.0 + a.iter().zip(b).map(|(x, y)| (x - y).powi(2)).sum::<f64>()),
    }
}

fn oracle(
    similarity: &str,
    vectors: &BTreeMap<String, Vec<f64>>,
    q: &[f64],
    k: usize,
) -> Vec<(String, f64)> {
    let mut all: Vec<(String, f64)> = vectors
        .iter()
        .map(|(id, v)| (id.clone(), score(similarity, q, v)))
        .collect();
    all.sort_by(|a, b| b.1.total_cmp(&a.1));
    all.truncate(k);
    all
}

fn same(found: &[(String, f64)], expected: &[(String, f64)]) {
    let ids = |hits: &[(String, f64)]| hits.iter().map(|h| h.0.clone()).collect::<Vec<_>>();
    assert_eq!(ids(found), ids(expected));
    for (a, b) in found.iter().zip(expected) {
        assert!((a.1 - b.1).abs() < 1e-9, "{a:?} {b:?}");
    }
}

fn restricted(
    db: &Database,
    principal: &str,
    query: &str,
    params: &BTreeMap<String, Value>,
) -> Result<QueryOutput, ExecError> {
    let policy = ReadVisibility {
        principals: vec![principal.into()],
        ..Default::default()
    };
    let mut txn = QueryTransaction::begin(db)?.with_read_visibility(policy)?;
    let out = txn.run_with_access(query, params, READ)?;
    txn.commit()?;
    Ok(out)
}

#[test]
fn both_dialects_return_the_nearest_nodes_with_their_own_scores() {
    for similarity in ["cosine", "euclidean"] {
        let (_dir, db) = open();
        let mut rng = Rng(7);
        let vectors: BTreeMap<_, _> = (0..600).map(|i| (format!("d{i}"), rng.vector())).collect();
        insert(&db, &vectors);
        create(&db, similarity, DIMENSIONS);
        for _ in 0..20 {
            let q = rng.vector();
            let expected = oracle(similarity, &vectors, &q, 10);
            same(&search(&db, &q, 10), &expected);
            let distances: Vec<_> = expected
                .into_iter()
                .map(|(id, s)| match similarity {
                    "cosine" => (id, 2.0 - 2.0 * s),
                    _ => (id, (1.0 / s - 1.0).sqrt()),
                })
                .collect();
            same(
                &hits(execute(&db, FALKORDB, &params(&q, 10)).unwrap()),
                &distances,
            );
        }
        // Fewer nodes than k.
        assert_eq!(search(&db, &rng.vector(), 10_000).len(), 600);
    }
}

#[test]
fn an_index_follows_random_writes_in_and_out_of_transactions() {
    let (dir, db) = open();
    let mut rng = Rng(11);
    let mut vectors: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    create(&db, "cosine", DIMENSIONS);
    for round in 0..60 {
        let mut txn = QueryTransaction::begin(&db).unwrap();
        let before = vectors.clone();
        for _ in 0..rng.next() % 12 + 1 {
            let id = format!("d{}", rng.next() % 80);
            let v = rng.vector();
            let mut p = BTreeMap::from([
                ("id".into(), Value::Str(id.clone())),
                ("v".into(), floats(&v)),
            ]);
            let (query, now) = match rng.next() % 6 {
                0 => ("MATCH (d:Doc {entity_id: $id}) DETACH DELETE d", None),
                1 => ("MERGE (d:Doc {entity_id: $id}) REMOVE d.embedding", None),
                2 => (
                    "MERGE (d:Doc {entity_id: $id}) SET d.embedding = [1.0, 2.0]",
                    None,
                ),
                3 => (
                    "MERGE (d:Doc {entity_id: $id}) SET d.embedding = 'text'",
                    None,
                ),
                _ => (
                    "MERGE (d:Doc {entity_id: $id}) SET d.embedding = $v",
                    Some(v),
                ),
            };
            if now.is_none() {
                p.remove("v");
            }
            txn.run(query, &p).unwrap();
            match now {
                Some(v) => vectors.insert(id, v),
                None => vectors.remove(&id),
            };
        }
        let q = rng.vector();
        // Its own writes, before the commit; everyone else still sees the old state.
        let own = hits(txn.run(NEO4J, &params(&q, 5)).unwrap());
        same(&own, &oracle("cosine", &vectors, &q, 5));
        same(&search(&db, &q, 5), &oracle("cosine", &before, &q, 5));
        if round % 4 == 3 {
            drop(txn);
            vectors = before;
        } else {
            txn.commit().unwrap();
        }
        same(&search(&db, &q, 5), &oracle("cosine", &vectors, &q, 5));
    }
    assert_eq!(
        brainwire_store::vector::audit(&db).unwrap(),
        (1, vectors.len() as u64)
    );
    // The same answers after a restart, and in a checkpoint.
    let q = rng.vector();
    let copy = tempfile::tempdir().unwrap();
    db.checkpoint(&copy.path().join("copy")).unwrap();
    drop(db);
    for path in [dir.path().to_path_buf(), copy.path().join("copy")] {
        let db = open_at(&path);
        same(&search(&db, &q, 5), &oracle("cosine", &vectors, &q, 5));
        brainwire_store::vector::audit(&db).unwrap();
    }
}

#[test]
fn a_reader_gets_the_k_nearest_visible_nodes_whatever_is_hidden() {
    let (_dir, db) = open();
    let mut rng = Rng(3);
    let vectors: BTreeMap<_, _> = (0..9_000)
        .map(|i| (format!("d{i}"), rng.vector()))
        .collect();
    insert(&db, &vectors);
    // `all` sees every node, `half` one in two, `few` one in a hundred, `none` nothing.
    let entries: Vec<Value> = vectors
        .keys()
        .map(|id| {
            let n: usize = id[1..].parse().unwrap();
            let mut allow = vec!["all"];
            if n.is_multiple_of(2) {
                allow.push("half");
            }
            if n.is_multiple_of(100) {
                allow.push("few");
            }
            Value::Map(BTreeMap::from([
                ("label".into(), Value::Str("Doc".into())),
                ("entityId".into(), Value::Str(id.clone())),
                (
                    "allow".into(),
                    Value::List(allow.iter().map(|a| Value::Str((*a).into())).collect()),
                ),
            ]))
        })
        .collect();
    for part in entries.chunks(500) {
        execute(
            &db,
            "CALL db.setNodeAcls($rows) YIELD updated RETURN updated",
            &BTreeMap::from([("rows".into(), Value::List(part.to_vec()))]),
        )
        .unwrap();
    }
    create(&db, "cosine", DIMENSIONS);
    let sees = |who: &str, id: &str| {
        let n: usize = id[1..].parse().unwrap();
        match who {
            "all" => true,
            "half" => n.is_multiple_of(2),
            "few" => n.is_multiple_of(100),
            _ => false,
        }
    };
    for who in ["all", "half", "few", "none"] {
        let visible: BTreeMap<_, _> = vectors
            .iter()
            .filter(|(id, _)| sees(who, id))
            .map(|(id, v)| (id.clone(), v.clone()))
            .collect();
        for _ in 0..5 {
            let q = rng.vector();
            for k in [1, 10, 50] {
                let found = hits(restricted(&db, who, NEO4J, &params(&q, k)).unwrap());
                same(&found, &oracle("cosine", &visible, &q, k as usize));
            }
        }
        // Errors say the same to every reader.
        for (query, params) in [
            (NEO4J, params(&[1.0], 3)),
            (NEO4J, params(&rng.vector(), 0)),
            (NEO4J, params(&[0.0; DIMENSIONS], 3)),
        ] {
            let mine = restricted(&db, who, query, &params)
                .unwrap_err()
                .to_string();
            assert_eq!(mine, execute(&db, query, &params).unwrap_err().to_string());
        }
    }
}

#[test]
fn the_vector_can_come_from_a_row() {
    let (_dir, db) = open();
    let mut rng = Rng(5);
    let vectors: BTreeMap<_, _> = (0..50).map(|i| (format!("d{i}"), rng.vector())).collect();
    insert(&db, &vectors);
    create(&db, "euclidean", DIMENSIONS);
    let out = hits(run(
        &db,
        "MATCH (d:Doc {entity_id: 'd7'}) CALL db.index.vector.queryNodes('docs', 4, d.embedding) \
         YIELD node, score RETURN node.entity_id, score",
    ));
    assert_eq!(out[0], ("d7".into(), 1.0));
    same(&out, &oracle("euclidean", &vectors, &vectors["d7"], 4));
}

#[test]
fn values_that_are_not_vectors_of_the_index_are_stored_but_not_found() {
    let (_dir, db) = open();
    run(
        &db,
        "CREATE (:Doc {entity_id:'ok', embedding:[1, 0.5]}), (:Doc {entity_id:'none'}),
         (:Doc {entity_id:'short', embedding:[1.0]}), (:Doc {entity_id:'long', embedding:[1.0,2.0,3.0]}),
         (:Doc {entity_id:'zero', embedding:[0.0,0.0]}), (:Doc {entity_id:'text', embedding:'[1,2]'}),
         (:Doc {entity_id:'huge', embedding:[1e300,1.0]}), (:Other {entity_id:'other', embedding:[1.0,0.5]})",
    );
    create(&db, "cosine", 2);
    let found = hits(execute(&db, NEO4J, &params(&[1.0, 0.5], 10)).unwrap());
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, "ok");
    assert!((found[0].1 - 1.0).abs() < 1e-12);
    // Fixing the value indexes it; the stored list is untouched by the index.
    run(
        &db,
        "MATCH (d:Doc {entity_id:'short'}) SET d.embedding = d.embedding + [0.25]",
    );
    assert_eq!(search(&db, &[1.0, 0.25], 1)[0].0, "short");
    let out = run(&db, "MATCH (d:Doc {entity_id:'huge'}) RETURN d.embedding");
    assert_eq!(out.rows[0][0], Out::Value(floats(&[1e300, 1.0])));
    // A zero vector has a place in a euclidean space.
    run(&db, "DROP INDEX docs");
    create(&db, "euclidean", 2);
    assert_eq!(search(&db, &[0.0, 0.0], 1), [("zero".into(), 1.0)]);
}

#[test]
fn declarations_in_both_dialects() {
    let (_dir, db) = open();
    assert!(!db.has_vector_index_format());
    run(
        &db,
        "CREATE VECTOR INDEX FOR (d:Doc) ON (d.embedding) OPTIONS {dimension:2, similarityFunction:'euclidean', M:16, efConstruction:200, efRuntime:10}",
    );
    assert!(db.has_vector_index_format());
    let pending = "CALL db.idx.vector.queryNodes('Doc','embedding',1,vecf32([1.0,2.0])) YIELD node RETURN node";
    assert!(error(&db, pending).contains("vector_Doc_embedding is populating (0%)"));
    // How far a build is counts what the reader cannot see.
    let building = restricted(&db, "alice", pending, &BTreeMap::new()).unwrap_err();
    assert!(building
        .to_string()
        .ends_with("vector_Doc_embedding is populating"));
    db.build_pending_indexes().unwrap();
    assert!(run(&db, pending).rows.is_empty());
    let shown = run(
        &db,
        "SHOW INDEXES YIELD name, type, state, labelsOrTypes, properties, options, populationPercent \
         RETURN name, type, state, labelsOrTypes, properties, options, populationPercent",
    );
    let config = Value::Map(BTreeMap::from([
        ("vector.dimensions".into(), Value::Int(2)),
        (
            "vector.similarity_function".into(),
            Value::Str("EUCLIDEAN".into()),
        ),
    ]));
    let row = shown
        .rows
        .iter()
        .find(|row| row[0] == Out::Value(Value::Str("vector_Doc_embedding".into())))
        .unwrap();
    let text = |s: &str| Out::Value(Value::Str(s.into()));
    let list = |s: &str| Out::Value(Value::List(vec![Value::Str(s.into())]));
    assert_eq!(
        row[1..],
        [
            text("VECTOR"),
            text("vector_ready"),
            list("Doc"),
            list("embedding"),
            Out::Value(Value::Map(BTreeMap::from([("indexConfig".into(), config)]))),
            Out::Value(Value::Float(100.0)),
        ]
    );
    // The same property again, the same name again.
    let again = "FOR (d:Doc) ON (d.embedding) OPTIONS {dimension:2, similarityFunction:'cosine'}";
    assert!(error(&db, &format!("CREATE VECTOR INDEX {again}")).contains("already covers"));
    run(
        &db,
        &format!("CREATE VECTOR INDEX other IF NOT EXISTS {again}"),
    );
    assert!(error(
        &db,
        "CREATE VECTOR INDEX vector_Doc_embedding FOR (o:Other) ON (o.embedding) OPTIONS {dimension:2}"
    )
    .contains("already exists"));
    assert!(error(&db, "CALL db.dropProperty('Doc', 'embedding')").contains("drop index"));
    run(&db, "CREATE (:Doc {entity_id: 'a', embedding: [1.0, 2.0]})");
    // A scalar index on the same property is another index.
    run(&db, "CREATE INDEX plain FOR (d:Doc) ON (d.embedding)");
    run(&db, "DROP VECTOR INDEX FOR (d:Doc) ON (d.embedding)");
    assert!(error(&db, "DROP VECTOR INDEX FOR (d:Doc) ON (d.embedding)")
        .contains("no vector index on Doc.embedding"));
    assert!(error(&db, pending).contains("no vector index on Doc.embedding"));
    run(&db, "DROP INDEX plain");
    // The job removes the codes, and a new index starts from what is stored now.
    db.build_pending_indexes().unwrap();
    let codes = || {
        db.begin()
            .scan_prefix(brainwire_store::txn::Cf::VectorIdx, &[])
            .unwrap()
            .len()
    };
    assert_eq!(codes(), 0);
    create(&db, "cosine", 2);
    assert_eq!(codes(), 1);
}

#[test]
fn wrong_input_is_refused_with_a_reason() {
    let (_dir, db) = open();
    let ddl =
        |options: &str| format!("CREATE VECTOR INDEX v FOR (d:Doc) ON (d.embedding) {options}");
    for (query, reason) in [
        (ddl(""), "needs its dimensions"),
        (ddl("OPTIONS {}"), "needs its dimensions"),
        (ddl("OPTIONS 3"), "must be a map"),
        (ddl("OPTIONS {indexConfig: 3}"), "must be a map"),
        (ddl("OPTIONS {dimension: 0}"), "from 1 to 4096"),
        (ddl("OPTIONS {dimension: 4097}"), "from 1 to 4096"),
        (ddl("OPTIONS {dimension: 2.0}"), "from 1 to 4096"),
        (
            ddl("OPTIONS {dimension: 2, similarityFunction: 'dot'}"),
            "use cosine or euclidean",
        ),
        (
            ddl("OPTIONS {dimension: 2, similarityFunction: 1}"),
            "'cosine' or 'euclidean'",
        ),
        (
            ddl("OPTIONS {dimension: 2, colour: 'red'}"),
            "unknown vector index option colour",
        ),
        (
            ddl("OPTIONS {indexConfig: {`vector.dimensions`: 2}, x: 1}"),
            "unknown vector index option x",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Nope) ON (d.embedding) OPTIONS {dimension: 2}".into(),
            "Nope",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Doc) ON (d.entity_id) OPTIONS {dimension: 2}".into(),
            "entity_id",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Doc) ON (d.acl_allow) OPTIONS {dimension: 2}".into(),
            "acl_allow",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Doc) ON (x.embedding) OPTIONS {dimension: 2}".into(),
            "pattern variable",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Doc) ON (d.embedding, d.title) OPTIONS {dimension: 2}"
                .into(),
            "one property",
        ),
        (
            "CREATE VECTOR INDEX v FOR (d:Doc|Other) ON (d.embedding) OPTIONS {dimension: 2}"
                .into(),
            "several labels",
        ),
        (
            "CREATE VECTOR INDEX v FOR ()-[r:NEXT]-() ON (r.embedding) OPTIONS {dimension: 2}"
                .into(),
            "relationships are not supported",
        ),
        (
            "CALL db.index.vector.queryNodes('v', 1, [1.0]) YIELD node RETURN node".into(),
            "no vector index named v",
        ),
        (
            "CALL db.idx.vector.queryNodes('Nope', 'e', 1, [1.0]) YIELD node RETURN node".into(),
            "unknown label Nope",
        ),
        (
            "CALL db.index.vector.queryNodes('v', 1) YIELD node RETURN node".into(),
            "arguments",
        ),
        (
            "CALL db.index.vector.queryNodes(1, 1, [1.0]) YIELD node RETURN node".into(),
            "indexName must be a string",
        ),
        (
            "CALL db.index.vector.createNodeIndex('v','Doc','embedding',2,'cosine')".into(),
            "use CREATE VECTOR INDEX",
        ),
        (
            "CALL db.index.vector.queryRelationships('v', 1, [1.0]) YIELD score RETURN score"
                .into(),
            "not supported",
        ),
        (
            "RETURN vector.similarity.cosine([1.0], [1.0, 2.0])".into(),
            "same dimension",
        ),
        (
            "RETURN vector.similarity.cosine([0.0], [1.0])".into(),
            "not all zeros",
        ),
    ] {
        let message = error(&db, &query);
        assert!(message.contains(reason), "{query}: {message}");
    }
    // Nothing above declared an index or changed the format.
    assert!(!db.has_vector_index_format());
    create(&db, "cosine", 2);
    let call = |k: &str, q: &str| {
        format!("CALL db.index.vector.queryNodes('docs', {k}, {q}) YIELD node RETURN node")
    };
    for (query, reason) in [
        (call("0", "[1.0, 2.0]"), "from 1 to 10000"),
        (call("-1", "[1.0, 2.0]"), "from 1 to 10000"),
        (call("10001", "[1.0, 2.0]"), "from 1 to 10000"),
        (call("1.5", "[1.0, 2.0]"), "must be an integer"),
        (call("null", "[1.0, 2.0]"), "from 1 to 10000"),
        (
            call("1", "[1.0]"),
            "has 2 dimensions, the query vector has 1",
        ),
        (call("1", "null"), "list of numbers"),
        (call("1", "'ab'"), "list of numbers"),
        (call("1", "[1.0, 'b']"), "finite in 32 bits"),
        (call("1", "[1.0, null]"), "finite in 32 bits"),
        (call("1", "[1.0, 1e300]"), "finite in 32 bits"),
        (call("1", "[0.0, 0.0]"), "not all zeros"),
    ] {
        let message = error(&db, &query);
        assert!(message.contains(reason), "{query}: {message}");
    }
    let mut reader = QueryTransaction::begin(&db).unwrap();
    for query in [ddl("OPTIONS {dimension: 2}"), "DROP INDEX docs".into()] {
        assert!(reader
            .run_with_access(&query, &BTreeMap::new(), READ)
            .is_err());
    }
}

#[test]
fn similarity_functions_match_neo4j() {
    let (_dir, db) = open();
    let out = run(
        &db,
        "RETURN vector.similarity.cosine([1, 0], [0.0, 2.0]), vector.similarity.euclidean([3.0, 0.0], [0.0, 4.0]),
         vector.similarity.cosine(null, [1.0]), vector.similarity.euclidean([1.0], null)",
    );
    assert_eq!(
        out.rows[0],
        [
            Out::Value(Value::Float(0.5)),
            Out::Value(Value::Float(1.0 / 26.0)),
            Out::Value(Value::Null),
            Out::Value(Value::Null),
        ]
    );
}

#[test]
fn a_search_obeys_the_deadline_and_the_memory_limit() {
    let (_dir, db) = open();
    let mut rng = Rng(9);
    let vectors: BTreeMap<_, _> = (0..9_000)
        .map(|i| (format!("d{i}"), rng.vector()))
        .collect();
    insert(&db, &vectors);
    create(&db, "cosine", DIMENSIONS);
    let q = rng.vector();
    let late = ExecutionLimits {
        timeout: Some(Duration::from_nanos(1)),
        ..ExecutionLimits::default()
    };
    assert!(matches!(
        execute_with_limits(&db, NEO4J, &params(&q, 10), late),
        Err(ExecError::TimedOut)
    ));
    let small = ExecutionLimits {
        memory_bytes: 64 << 10,
        ..ExecutionLimits::default()
    };
    let error = execute_with_limits(&db, NEO4J, &params(&q, 5_000), small).unwrap_err();
    assert!(error.to_string().contains("allocation"), "{error}");
    assert_eq!(search(&db, &q, 10).len(), 10);
}
