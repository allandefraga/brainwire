//! The fast paths of a hop against the plain ones, over generated queries: rows and adjacency
//! kept in memory (off after `shed_cache`), and a last hop that is only counted (`count(id(z))`
//! still builds its rows). Row for row, in order, for every reader, with pending writes, after
//! commits and in transactions that began before them.
use brainwire_core::{acl::ReadVisibility, schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

/// Graphs compared; raise it to look further.
const SEEDS: u64 = 1;

struct Random(u64);
impl Random {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

/// Self-loops, parallel relationships, a hub, nodes with no property and nodes without an ACL.
fn graph(random: &mut Random) -> (tempfile::TempDir, Resources, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(dir.path(), &resources).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"A","properties":["n"]}, {"label":"B","properties":["n"]}],
        "edges": [{"type":"R","from":{"label":"A"},"to":{"label":"A"},"properties":["w"]},
                  {"type":"R","from":{"label":"A"},"to":{"label":"B"},"properties":["w"]},
                  {"type":"R","from":{"label":"B"},"to":{"label":"A"},"properties":["w"]},
                  {"type":"S","from":{"label":"B"},"to":{"label":"A"},"properties":["w"]},
                  {"type":"S","from":{"label":"A"},"to":{"label":"A"},"properties":["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let run = |query: &str| {
        execute(&db, query, &BTreeMap::new()).unwrap_or_else(|e| panic!("{query}: {e}"));
    };
    for i in 0..24 {
        let label = ["A", "A", "B"][i % 3];
        let n = if i % 5 == 0 {
            String::new()
        } else {
            format!(", n: {}", random.below(9))
        };
        run(&format!("CREATE (:{label} {{entity_id: '{i}'{n}}})"));
        if i % 4 != 0 {
            stamp(&db, label, i, ["alice", "bob"][i % 2]);
        }
    }
    for i in 0..70 {
        let from = if i % 6 == 0 { 1 } else { random.below(24) };
        run(&relate(from, random.below(24), i));
    }
    (dir, resources, db)
}

fn stamp(db: &Database, label: &str, id: usize, reader: &str) {
    let query = format!("CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:['{reader}'], connectorIds:['c'], sourceTable:'t', sources:['s']}}) YIELD updated AS ok RETURN ok");
    execute(db, &query, &BTreeMap::new()).unwrap();
}

fn relate(from: u64, to: u64, w: u64) -> String {
    let kind = if from % 3 == 2 && to % 3 == 2 {
        return "RETURN 1".into();
    } else if to % 3 != 2 && w.is_multiple_of(3) {
        "S"
    } else {
        "R"
    };
    format!("MATCH (a {{entity_id:'{from}'}}), (b {{entity_id:'{to}'}}) CREATE (a)-[:{kind} {{w: {w}}}]->(b)")
}

/// Each query, with a second one that must give the same rows without the counted hop.
fn queries() -> Vec<(String, Option<String>)> {
    let mut all = vec![];
    for kind in ["", ":R", ":S|R"] {
        for (left, right) in [("-", "->"), ("<-", "-"), ("-", "-")] {
            for (hops, length) in [(1, ""), (2, ""), (3, ""), (1, "*1..3"), (2, "*0..2")] {
                for label in ["", ":B"] {
                    let mut path = String::from("(a:A)");
                    for hop in 0..hops {
                        let node = if hop + 1 == hops {
                            format!("z{label}")
                        } else {
                            format!("m{hop}")
                        };
                        let length = if hop + 1 == hops { length } else { "" };
                        path += &format!("{left}[r{hop}{kind}{length}]{right}({node})");
                    }
                    let last = format!("r{}", hops - 1);
                    for (tail, plain) in [
                        ("RETURN count(*)", Some("RETURN count(id(z))")),
                        ("RETURN a.n AS n, count(z), count(LAST) ORDER BY n", Some("RETURN a.n AS n, count(id(z)), count(id(z)) ORDER BY n")),
                        ("WHERE a.n > 3 WITH a, count(*) AS c WHERE c > 1 RETURN a.entity_id, c", Some("WHERE a.n > 3 WITH a, count(id(z)) AS c WHERE c > 1 RETURN a.entity_id, c")),
                        ("WHERE z.n > 4 RETURN count(*)", Some("WHERE z.n > 4 RETURN count(id(z))")),
                        ("RETURN count(DISTINCT z), sum(z.n), count(z.n)", None),
                        ("RETURN a.entity_id, z.entity_id, z.n", None),
                        ("RETURN z LIMIT 1", None),
                        ("WHERE z.n >= a.n RETURN DISTINCT z.n ORDER BY z.n DESC LIMIT 3", None),
                    ] {
                        let tail = tail.replace("LAST", &last);
                        all.push((format!("MATCH {path} {tail}"), plain.map(|plain| format!("MATCH {path} {plain}"))));
                    }
                    all.push((
                        format!(
                            "MATCH (a:B) OPTIONAL MATCH {} RETURN a.entity_id, count(*), count(z)",
                            path.replace("a:A", "a")
                        ),
                        None,
                    ));
                }
            }
        }
    }
    all
}

fn rows(transaction: &mut QueryTransaction<'_>, query: &str) -> String {
    match transaction.run(query, &BTreeMap::new()) {
        Ok(output) => format!("{:?}", output.rows),
        Err(error) => panic!("{query}: {error}"),
    }
}

/// Every query twice from memory and once without it.
fn compare(
    resources: &Resources,
    transaction: &mut QueryTransaction<'_>,
    case: &str,
) -> Vec<String> {
    let all = queries();
    let first: Vec<String> = all
        .iter()
        .map(|(query, _)| rows(transaction, query))
        .collect();
    let mut again = all.iter().zip(&first);
    assert!(
        again.all(|((query, _), first)| rows(transaction, query) == *first),
        "{case}"
    );
    resources.shed_cache(usize::MAX);
    for ((query, plain), got) in all.iter().zip(&first) {
        assert_eq!(*got, rows(transaction, query), "{case}: {query}");
        if let Some(plain) = plain {
            assert_eq!(*got, rows(transaction, plain), "{case}: {query}");
        }
    }
    // It comes back an eighth at a time.
    (0..8).for_each(|_| resources.restore_cache());
    first
}

fn reader<'db>(db: &'db Database, principal: &str) -> QueryTransaction<'db> {
    let policy = ReadVisibility {
        principals: vec![principal.into()],
        ..Default::default()
    };
    QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(policy)
        .unwrap()
}

#[test]
fn hops_from_memory_and_counted_hops_answer_as_plain_reads() {
    for seed in 1..=SEEDS {
        let mut random = Random(seed);
        let (_dir, resources, db) = graph(&mut random);
        let mut old = QueryTransaction::begin(&db).unwrap();
        let mut old_alice = reader(&db, "alice");
        let before = compare(&resources, &mut old, "admin");
        let alice = compare(&resources, &mut old_alice, "alice");
        let bob = compare(&resources, &mut reader(&db, "bob"), "bob");
        assert!(
            before != alice && alice != bob,
            "the readers see different graphs"
        );

        let mut writer = QueryTransaction::begin(&db).unwrap();
        for i in 0..12 {
            rows(
                &mut writer,
                &relate(random.below(24), random.below(24), 100 + i),
            );
        }
        rows(
            &mut writer,
            "MATCH (a {entity_id:'1'})-[r:R]->() WITH r LIMIT 2 DELETE r",
        );
        rows(&mut writer, "MATCH (a {entity_id:'7'}) DETACH DELETE a");
        rows(&mut writer, "MATCH (a:A) WHERE a.n < 4 SET a.n = a.n + 5");
        rows(
            &mut writer,
            "CREATE (:B {entity_id:'new', n: 8})-[:R {w: 1}]->(:A {entity_id:'newer'})",
        );
        let pending = compare(&resources, &mut writer, "pending writes");
        assert_ne!(before, pending);
        writer.commit().unwrap();

        assert_eq!(
            pending,
            compare(
                &resources,
                &mut QueryTransaction::begin(&db).unwrap(),
                "committed"
            )
        );
        assert_eq!(before, compare(&resources, &mut old, "an older snapshot"));
        assert_eq!(
            alice,
            compare(&resources, &mut old_alice, "an older reader")
        );
        // Changed ACLs count from the next snapshot on, for pages of them kept in memory too.
        for id in (0..24).filter(|id| id % 3 != 2 && *id != 7) {
            stamp(&db, "A", id, ["alice", "bob", "carol"][id / 3 % 3]);
        }
        assert_ne!(
            alice,
            compare(&resources, &mut reader(&db, "alice"), "a new reader")
        );

        execute(
            &db,
            "MATCH (n) WHERE n.entity_id <> '3' DETACH DELETE n",
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(
            rows(&mut reader(&db, "bob"), "MATCH (n) RETURN n.entity_id"),
            rows(
                &mut QueryTransaction::begin(&db).unwrap(),
                "MATCH (n) RETURN n.entity_id"
            )
        );
        stamp(&db, "A", 3, "alice");
        assert_eq!(
            rows(&mut reader(&db, "bob"), "MATCH (n) RETURN n.entity_id"),
            "[]"
        );
    }
}

#[test]
fn a_limit_stops_a_hop_before_it_reads_the_hub() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1", "nodes": [{"label":"A"}],
        "edges": [{"type":"R","from":{"label":"A"},"to":{"label":"A"}}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let ids: Vec<Value> = (0..1500).map(Value::Int).collect();
    execute(&db, "CREATE (h:A {entity_id:'hub'}) WITH h UNWIND $ids AS i CREATE (h)-[:R]->(:A {entity_id: toString(i)})", &BTreeMap::from([("ids".into(), Value::List(ids))])).unwrap();
    let hop = "MATCH (h:A {entity_id:'hub'})-[:R]->(z) RETURN";
    let mut transaction = QueryTransaction::begin(&db).unwrap();
    // The list is copied as far as a query read it, and kept only when it read all of it.
    for _ in 0..2 {
        assert_eq!(
            rows(&mut transaction, &format!("{hop} 1 LIMIT 1")),
            "[[Value(Int(1))]]"
        );
        assert_eq!(
            rows(&mut transaction, &format!("{hop} count(*)")),
            "[[Value(Int(1500))]]"
        );
    }
}
