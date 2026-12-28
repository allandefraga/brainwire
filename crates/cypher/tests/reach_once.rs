//! A variable-length pattern whose ways do not matter visits each node once
//! (`Expand::nearest`): the answers must be those of walking every way.
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, ExecutionLimits, Out, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{find_by_entity_id, set_node_acl};
use std::collections::BTreeMap;
use std::time::Duration;

fn graph(edges: &[(usize, usize, &str)], nodes: usize) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"N","properties":["w"]}],"edges":[
            {"type":"T","from":{"label":"N"},"to":{"label":"N"},"properties":["p"]},
            {"type":"U","from":{"label":"N"},"to":{"label":"N"},"properties":["p"]}]}"#,
    )
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let run = |q: &str| execute(&db, q, &BTreeMap::new()).unwrap();
    run(&format!(
        "UNWIND range(0, {}) AS i CREATE (:N {{entity_id: toString(i), w: i % 3}})",
        nodes - 1
    ));
    for (i, (a, b, ty)) in edges.iter().enumerate() {
        run(&format!("MATCH (a:N {{entity_id:'{a}'}}), (b:N {{entity_id:'{b}'}}) CREATE (a)-[:{ty} {{p: {}}}]->(b)", i % 4));
    }
    (dir, db)
}

fn sorted(tx: &mut QueryTransaction, query: &str) -> Vec<String> {
    let out = tx
        .run(query, &BTreeMap::new())
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    let mut rows: Vec<String> = out.rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

#[test]
fn each_end_once_is_the_answer_of_every_way() {
    let mut seed = 7u64;
    let mut draw = |n: usize| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as usize % n
    };
    for case in 0..24 {
        let nodes = 3 + draw(5);
        let edges: Vec<_> = (0..2 + draw(8))
            .map(|_| {
                (
                    draw(nodes),
                    draw(nodes),
                    if draw(3) == 0 { "U" } else { "T" },
                )
            })
            .collect();
        let (_dir, db) = graph(&edges, nodes);
        let hidden = draw(nodes).to_string();
        let ty = db.catalog().unwrap().unwrap().node_type("N").unwrap().id;
        let mut acl = db.begin();
        for i in 0..nodes {
            let key = i.to_string();
            let id = find_by_entity_id(&acl, &key, Some(ty)).unwrap()[0];
            let allow = vec![if key == hidden { "other" } else { "reader" }.to_string()];
            let node = NodeAcl {
                allow,
                ..Default::default()
            };
            set_node_acl(&mut acl, id, &node).unwrap();
        }
        acl.commit().unwrap();
        for restricted in [false, true] {
            let mut tx = QueryTransaction::begin(&db).unwrap();
            if restricted {
                let reader = ReadVisibility {
                    principals: vec!["reader".into()],
                    ..Default::default()
                };
                tx = tx.with_read_visibility(reader).unwrap();
            }
            for hops in [
                "*0..", "*1..", "*", "*1..1", "*0..2", "*1..2", "*1..3", "*..4",
            ] {
                for (l, r) in [("-", "->"), ("<-", "-"), ("-", "-")] {
                    for (ty, props) in [("", ""), (":T", ""), (":T|U", " {p: 1}")] {
                        let hop = format!("{l}[r{ty}{hops}{props}]{r}");
                        for (pattern, filter) in [
                            (format!("path = (a:N){hop}(b:N)"), ""),
                            (format!("path = (a:N){hop}(b:N {{w: 1}})"), "WHERE a <> b"),
                            // Another relationship of the same MATCH is not used twice.
                            (format!("path = (x:N)-[:T]->(a:N){hop}(b)"), "WHERE x.w = 0"),
                        ] {
                            let at =
                                format!("case {case} {edges:?} {hidden} {restricted} {pattern}");
                            let walk = format!("MATCH {pattern} {filter} WITH a, b, length(path) AS l, size(r) AS s ");
                            let every = sorted(&mut tx, &format!("{walk} RETURN a.entity_id, b.entity_id, min(l), min(s), count(DISTINCT b)"));
                            let once = sorted(&mut tx, &format!("MATCH {pattern} {filter} RETURN a.entity_id, b.entity_id, min(length(path)), min(size(r)), count(DISTINCT b)"));
                            assert_eq!(once, every, "{at}");
                            let every = sorted(
                                &mut tx,
                                &format!("{walk} RETURN DISTINCT a.entity_id, b.entity_id"),
                            );
                            let once = sorted(&mut tx, &format!("MATCH {pattern} {filter} RETURN DISTINCT a.entity_id, b.entity_id"));
                            assert_eq!(once, every, "{at}");
                        }
                    }
                }
            }
        }
    }
}

/// Every way through this graph is far more than any query walks.
#[test]
fn a_dense_graph_is_reached_in_time_and_other_reads_still_see_every_way() {
    let edges: Vec<_> = (0..14)
        .flat_map(|a| (0..a).map(move |b| (a, b, "T")))
        .collect();
    let (_dir, db) = graph(&edges, 14);
    let limits = ExecutionLimits {
        memory_bytes: 4 << 20,
        timeout: Some(Duration::from_secs(20)),
    };
    let mut tx = QueryTransaction::begin_with_limits(&db, limits).unwrap();
    let one = |tx: &mut QueryTransaction, q: &str| match tx.run(q, &BTreeMap::new()).unwrap().rows
        [0][0]
    {
        Out::Value(Value::Int(n)) => n,
        ref other => panic!("{other:?}"),
    };
    let start = "MATCH p = (a:N {entity_id:'0'})-[r:T*1..12]-(b:N)";
    assert_eq!(
        one(&mut tx, &format!("{start} RETURN count(DISTINCT b)")),
        14
    );
    let short = "MATCH p = (a:N {entity_id:'0'})-[r:T*1..2]-(b:N)";
    assert_eq!(
        one(&mut tx, &format!("{short} RETURN count(b)")),
        13 + 13 * 12
    );
    assert_eq!(one(&mut tx, &format!("{short} RETURN max(length(p))")), 2);
    assert_eq!(
        one(
            &mut tx,
            &format!("{short} WITH DISTINCT b, length(p) AS l RETURN count(*)")
        ),
        26
    );
    assert_eq!(
        one(
            &mut tx,
            &format!("{short} WHERE length(p) = 2 RETURN count(DISTINCT b)")
        ),
        13
    );
    assert_eq!(
        one(&mut tx, &format!("{short} RETURN count(DISTINCT p)")),
        13 + 13 * 12
    );
}
