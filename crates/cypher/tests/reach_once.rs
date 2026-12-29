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

/// `shortestPath` searches from both ends: its paths must be the shortest of every way.
#[test]
fn shortest_paths_are_the_shortest_of_every_way() {
    let mut seed = 11u64;
    let mut draw = |n: usize| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as usize % n
    };
    for case in 0..30 {
        let nodes = 3 + draw(6);
        let edges: Vec<_> = (0..2 + draw(9))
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
            set_node_acl(
                &mut acl,
                id,
                &NodeAcl {
                    allow,
                    ..Default::default()
                },
            )
            .unwrap();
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
            for (hops, reach) in [
                ("*", "*1.."),
                ("*1..2", "*1..2"),
                ("*..3", "*1..3"),
                ("", "*1..1"),
            ] {
                for (l, r) in [("-", "->"), ("<-", "-"), ("-", "-")] {
                    for (ty, props) in [("", ""), (":T", ""), (":T|U", " {p: 1}")] {
                        let shown = "RETURN a.entity_id, b.entity_id, [n IN nodes(p) | n.entity_id] AS ns, \
                                     [x IN relationships(p) | [type(x), x.p, startNode(x).entity_id]] AS xs";
                        let every = sorted(
                            &mut tx,
                            &format!(
                                "MATCH p = (a:N){l}[{ty}{reach}{props}]{r}(b:N) WHERE a <> b \
                             WITH a, b, collect(p) AS ps, min(length(p)) AS least \
                             UNWIND ps AS p WITH a, b, p, least WHERE length(p) = least {shown}"
                            ),
                        );
                        let find = |f: &str| {
                            format!(
                                "MATCH (a:N), (b:N) WHERE a <> b \
                             MATCH p = {f}((a){l}[{ty}{hops}{props}]{r}(b)) {shown}"
                            )
                        };
                        let at = format!(
                            "case {case} {edges:?} {hidden} {restricted} {l}{ty}{hops}{props}{r}"
                        );
                        assert_eq!(sorted(&mut tx, &find("allShortestPaths")), every, "{at}");
                        let one = sorted(&mut tx, &find("shortestPath"));
                        assert!(one.iter().all(|path| every.contains(path)), "{at}");
                        let pairs = sorted(&mut tx, &format!(
                            "MATCH (a:N){l}[{ty}{reach}{props}]{r}(b:N) WHERE a <> b RETURN DISTINCT a.entity_id, b.entity_id"));
                        assert_eq!(one.len(), pairs.len(), "{at}");
                    }
                }
            }
        }
    }
}

/// Both ends have more relationships than a layer may walk before the other end is tried.
#[test]
fn a_shortest_path_between_two_hubs() {
    let (_dir, db) = graph(&[], 4000);
    let run = |q: &str| sorted(&mut QueryTransaction::begin(&db).unwrap(), q);
    let link = "CREATE (h)-[:T {p: 0}]->(n)";
    for (hub, range) in [("0", "10, 1999"), ("1", "1998, 3990")] {
        let make = format!("MATCH (h:N {{entity_id: '{hub}'}}) UNWIND range({range}) AS i MATCH (n:N {{entity_id: toString(i)}}) {link}");
        execute(&db, &make, &BTreeMap::new()).unwrap();
    }
    let ends = "MATCH (a:N {entity_id: '0'}), (b:N {entity_id: '1'}) MATCH p =";
    let all = run(&format!(
        "{ends} allShortestPaths((a)-[:T*]-(b)) RETURN [n IN nodes(p) | n.entity_id] AS ns"
    ));
    assert_eq!(
        all,
        run("UNWIND ['1998', '1999'] AS m RETURN ['0', m, '1'] AS ns")
    );
    let one = run(&format!(
        "{ends} shortestPath((a)-[:T*]-(b)) RETURN length(p)"
    ));
    assert_eq!(one, run("RETURN 2 AS n"));
    let short = run(&format!(
        "{ends} shortestPath((a)-[:T*..1]-(b)) RETURN length(p)"
    ));
    assert!(short.is_empty());
    // One end is a hub, the other a leaf of its own.
    let far = "MATCH (a:N {entity_id: '20'}), (b:N {entity_id: '3000'})";
    let far = run(&format!(
        "{far} RETURN length(shortestPath((a)-[:T*]-(b))) AS n"
    ));
    assert_eq!(far, run("RETURN 4 AS n"));
}

/// Past some hundred nodes the index names those that can pass: the same answer as reading each.
#[test]
fn an_index_on_the_end_changes_no_answer() {
    let (_dir, db) = graph(&[], 1200);
    let run = |q: &str| execute(&db, q, &BTreeMap::new()).unwrap();
    run("MATCH (h:N {entity_id: '0'}) UNWIND range(1, 1199) AS i MATCH (n:N {entity_id: toString(i)}) CREATE (h)-[:T {p: 0}]->(n)");
    run("MATCH (n:N) WHERE n.w = 0 AND n.entity_id ENDS WITH '3' SET n.w = 7");
    let queries: Vec<String> = ["{w: 7}", "{w: 7.0}", "{w: 99}", "{w: null}", "{w: 1, entity_id: '4'}", "{w: a.w}"]
        .iter()
        .map(|props| format!("MATCH (a:N {{entity_id: '0'}}) MATCH p = (a)-[:T*1..2]-(b:N {props}) RETURN b.entity_id, min(length(p))"))
        .collect();
    let ask = |restricted: bool| -> Vec<Vec<String>> {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        if restricted {
            let reader = ReadVisibility {
                principals: vec!["reader".into()],
                ..Default::default()
            };
            tx = tx.with_read_visibility(reader).unwrap();
        }
        queries.iter().map(|q| sorted(&mut tx, q)).collect()
    };
    let ty = db.catalog().unwrap().unwrap().node_type("N").unwrap().id;
    let mut acl = db.begin();
    for i in 0..1200 {
        let id = find_by_entity_id(&acl, &i.to_string(), Some(ty)).unwrap()[0];
        let allow = vec![if i % 5 == 1 { "other" } else { "reader" }.to_string()];
        set_node_acl(
            &mut acl,
            id,
            &NodeAcl {
                allow,
                ..Default::default()
            },
        )
        .unwrap();
    }
    acl.commit().unwrap();
    let before = [ask(false), ask(true)];
    assert!(before[0][0].len() > 30 && before[1][0].len() < before[0][0].len() + 1);
    run("CREATE INDEX n_w FOR (n:N) ON (n.w)");
    for _ in 0..200 {
        let ready = format!("{:?}", run("SHOW INDEXES YIELD state RETURN state").rows);
        if ready.contains("ready") || ready.contains("ONLINE") {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!([ask(false), ask(true)], before);
}
