//! FalkorDB-named procedures: `algo.*`, `db.constraints`, `db.meta.stats`, `dbms.procedures`,
//! `dbms.functions`, `db.idx.fulltext.queryNodes`. Expected numbers were read from FalkorDB
//! (4.4.1 and the newest release) on the same small graphs.
use std::collections::BTreeMap;

use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn show(out: &Out) -> String {
    match out {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::Int(n)) => n.to_string(),
        Out::Value(Value::Float(f)) => format!("{f:.6}"),
        Out::Value(Value::Null) => "null".into(),
        Out::Value(Value::Bool(b)) => b.to_string(),
        Out::Value(Value::List(items)) => format!(
            "[{}]",
            items
                .iter()
                .map(|v| show(&Out::Value(v.clone())))
                .collect::<Vec<_>>()
                .join(",")
        ),
        Out::Value(v) => format!("{v:?}"),
        Out::List(items) => format!("[{}]", items.iter().map(show).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

fn query(db: &Database, q: &str) -> Result<Vec<Vec<String>>, String> {
    execute(db, q, &BTreeMap::new())
        .map(|o| {
            o.rows
                .iter()
                .map(|r| r.iter().map(show).collect())
                .collect()
        })
        .map_err(|e| e.to_string())
}

fn rows(db: &Database, q: &str) -> Vec<Vec<String>> {
    query(db, q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"P","properties":["title"]}, {"label":"Q"}, {"label":"C"}],
        "edges": [
            {"type":"K","from":{"label":"P"},"to":{"label":"P"},"properties":["w"]},
            {"type":"L","from":{"label":"Q"},"to":{"label":"P"}},
            {"type":"R","from":{"label":"C"},"to":{"label":"C"},"properties":["dist","t","cap"]}
        ]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

/// The two graphs the expected values below were taken from.
fn seeded() -> (tempfile::TempDir, Database) {
    let (dir, db) = open();
    for id in ["a", "b", "c", "d"] {
        rows(&db, &format!("CREATE (:P {{entity_id:'{id}'}})"));
    }
    rows(&db, "CREATE (:Q {entity_id:'e'})");
    for (x, y, w) in [("a", "b", 1), ("b", "c", 2), ("c", "a", 1), ("c", "d", 5)] {
        rows(&db, &format!("MATCH (x:P {{entity_id:'{x}'}}), (y:P {{entity_id:'{y}'}}) CREATE (x)-[:K {{w:{w}}}]->(y)"));
    }
    rows(
        &db,
        "MATCH (x:Q {entity_id:'e'}), (y:P {entity_id:'d'}) CREATE (x)-[:L]->(y)",
    );
    for id in ["A", "B", "C", "D", "E", "X", "Y", "Z"] {
        rows(&db, &format!("CREATE (:C {{entity_id:'{id}'}})"));
    }
    for (x, y, d, t) in [
        ("A", "B", 3, 1),
        ("A", "D", 2, 5),
        ("B", "E", 5, 1),
        ("D", "E", 5, 1),
        ("D", "C", 4, 9),
        ("A", "C", 8, 1),
        ("B", "D", 6, 1),
        ("X", "Y", 1, 1),
    ] {
        rows(&db, &format!("MATCH (x:C {{entity_id:'{x}'}}), (y:C {{entity_id:'{y}'}}) CREATE (x)-[:R {{dist:{d}, t:{t}, cap:{d}}}]->(y)"));
    }
    (dir, db)
}

fn col(rows: Vec<Vec<String>>, at: usize) -> Vec<String> {
    rows.into_iter().map(|r| r[at].clone()).collect()
}

fn close(rows: &[Vec<String>], expected: &[(&str, f64)]) {
    assert_eq!(rows.len(), expected.len(), "{rows:?}");
    for (row, (name, score)) in rows.iter().zip(expected) {
        let got: f64 = row[1].parse().unwrap();
        assert_eq!(&row[0], name);
        assert!((got - score).abs() < 2e-6, "{name}: {got} vs {score}");
    }
}

#[test]
fn centralities_match_falkordb_on_the_same_graph() {
    let (_d, db) = seeded();
    let by_name = |call: &str| {
        rows(
            &db,
            &format!("CALL {call} YIELD node, score RETURN node.entity_id, score ORDER BY node.entity_id"),
        )
    };
    // FalkorDB: a 0.213752, b 0.264618, c 0.307878, d 0.213752.
    close(
        &by_name("algo.pageRank('P','K')"),
        &[
            ("a", 0.213752),
            ("b", 0.264618),
            ("c", 0.307878),
            ("d", 0.213752),
        ],
    );
    // Every label and type when both are null: e is a node too.
    assert_eq!(by_name("algo.pageRank(null, null)").len(), 13);
    let all = by_name("algo.betweenness({nodeLabels:['P','Q'], relationshipTypes:['K','L']})");
    close(
        &all,
        &[("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 0.0), ("e", 0.0)],
    );
    // FalkorDB estimates these with sketches (1.8372, 2.0044, 2.5056, 0, 1.0015); ours is exact.
    let harmonic = by_name("algo.HarmonicCentrality({nodeLabels:['P','Q']})");
    close(
        &harmonic,
        &[
            ("a", 1.0 + 0.5 + 1.0 / 3.0),
            ("b", 2.0),
            ("c", 2.5),
            ("d", 0.0),
            ("e", 1.0),
        ],
    );
    let reachable = rows(&db, "CALL algo.HarmonicCentrality({nodeLabels:['P']}) YIELD node, reachable RETURN node.entity_id, reachable ORDER BY node.entity_id");
    assert_eq!(col(reachable, 1), ["3", "3", "3", "0"]);
    // Sampling is unscaled, as FalkorDB's: two sources give at most their own dependencies.
    let sampled = rows(&db, "CALL algo.betweenness({nodeLabels:['P'], samplingSize:1, samplingSeed:5}) YIELD node, score RETURN sum(score)");
    assert!(sampled[0][0].parse::<f64>().unwrap() <= 3.0 + 1e-9);
}

#[test]
fn components_and_communities() {
    let (_d, db) = seeded();
    // One component per weakly connected set; the id is `id()` of its first node.
    let wcc = rows(&db, "CALL algo.WCC({nodeLabels:['C']}) YIELD node, componentId RETURN node.entity_id, componentId = id(node) AS first ORDER BY node.entity_id");
    assert_eq!(
        col(wcc.clone(), 0),
        ["A", "B", "C", "D", "E", "X", "Y", "Z"]
    );
    let ids = rows(&db, "CALL algo.WCC({nodeLabels:['C']}) YIELD node, componentId RETURN count(DISTINCT componentId)");
    assert_eq!(ids, [["3"]]);
    let ab = rows(&db, "CALL algo.WCC({nodeLabels:['C']}) YIELD node, componentId WITH node.entity_id AS n, componentId AS c WITH collect([n, c]) AS xs RETURN [x IN xs WHERE x[0] IN ['A','E']][0][1] = [x IN xs WHERE x[0] = 'E'][0][1]");
    assert_eq!(ab, [["true"]]);
    // Restricting the types splits what the other type joined: P+Q only join through L.
    let split = rows(&db, "CALL algo.WCC({nodeLabels:['P','Q'], relationshipTypes:['K']}) YIELD node, componentId RETURN count(DISTINCT componentId)");
    assert_eq!(split, [["2"]]);
    // An unknown label is an empty graph, not an error.
    assert!(rows(
        &db,
        "CALL algo.WCC({nodeLabels:['Nope']}) YIELD node RETURN node"
    )
    .is_empty());
    // Label propagation is synchronous: A..E agree, and the X-Y pair swaps each round like
    // FalkorDB's (ten rounds, an even number, put each back).
    let lp = rows(&db, "CALL algo.labelPropagation({nodeLabels:['C']}) YIELD node, communityId RETURN node.entity_id, communityId = id(node) AS own ORDER BY node.entity_id");
    assert_eq!(
        col(lp, 1),
        ["true", "false", "false", "false", "false", "true", "true", "true"]
    );
    let one_round = rows(&db, "CALL algo.labelPropagation({nodeLabels:['C'], maxIterations:1}) YIELD node, communityId RETURN count(DISTINCT communityId)");
    assert!(one_round[0][0].parse::<usize>().unwrap() > 3);
}

#[test]
fn bfs_and_paths_match_falkordb() {
    let (_d, db) = seeded();
    let from_a = "MATCH (a:C {entity_id:'A'}) ";
    assert_eq!(
        rows(&db, &format!("{from_a}CALL algo.BFS(a,2,null) YIELD nodes, edges RETURN [x IN nodes | x.entity_id], [r IN edges | r.dist]")),
        [["[B,C,D,E]", "[3,8,2,5]"]]
    );
    assert_eq!(
        rows(
            &db,
            &format!("{from_a}CALL algo.BFS(a,1,'R') YIELD nodes RETURN size(nodes)")
        ),
        [["3"]]
    );
    assert_eq!(
        rows(
            &db,
            &format!("{from_a}CALL algo.BFS(a,-1,null) YIELD nodes RETURN size(nodes)")
        ),
        [["4"]]
    );
    // Measured on FalkorDB 4.4.1; a later release answers depth 0 with no row.
    assert_eq!(
        rows(
            &db,
            &format!("{from_a}CALL algo.BFS(a,0,null) YIELD nodes RETURN size(nodes)")
        ),
        [["4"]]
    );
    // A null start gives no row; an unknown type reaches nothing; a non-node is refused.
    assert!(rows(&db, "CALL algo.BFS(null,2,null) YIELD nodes RETURN nodes").is_empty());
    assert_eq!(
        rows(
            &db,
            &format!("{from_a}CALL algo.BFS(a,3,'Nope') YIELD nodes RETURN size(nodes)")
        ),
        [["0"]]
    );
    assert!(
        query(&db, "CALL algo.BFS(1,2,null) YIELD nodes RETURN nodes")
            .unwrap_err()
            .contains("Source must be a node")
    );
    // One call per row of the query it follows.
    assert_eq!(
        col(rows(&db, "UNWIND ['A','D','E'] AS id MATCH (a:C {entity_id:id}) CALL algo.BFS(a,1,null) YIELD nodes RETURN size(nodes)"), 0),
        ["3", "2", "0"]
    );
    let sp = |config: &str| {
        rows(&db, &format!("MATCH (a:C {{entity_id:'A'}}), (e:C {{entity_id:'E'}}) CALL algo.SPpaths({{sourceNode:a, targetNode:e, {config}}}) YIELD path, pathWeight, pathCost RETURN [x IN nodes(path) | x.entity_id], pathWeight, pathCost"))
    };
    let names = |rows: Vec<Vec<String>>| -> Vec<String> {
        rows.into_iter()
            .map(|r| format!("{}:{}:{}", r[0].trim_matches(['[', ']']), r[1], r[2]))
            .collect()
    };
    assert_eq!(names(sp("weightProp:'dist'")), ["A,D,E:7:0"]);
    assert_eq!(
        names(sp("weightProp:'dist', pathCount:5")),
        ["A,D,E:7:0", "A,B,E:8:0", "A,B,D,E:14:0"]
    );
    // Equal weights: all of them (the order of ties is not defined).
    let mut ties = names(sp("pathCount:0"));
    ties.sort();
    assert_eq!(ties, ["A,B,E:2:2", "A,D,E:2:2"]);
    assert_eq!(
        names(sp(
            "weightProp:'dist', costProp:'t', maxCost:5, pathCount:9"
        )),
        ["A,B,E:8:2", "A,B,D,E:14:3"]
    );
    assert_eq!(
        names(sp("weightProp:'dist', pathCount:9, maxLen:2")),
        ["A,D,E:7:0", "A,B,E:8:0"]
    );
    assert_eq!(names(sp("relDirection:'incoming'")), Vec::<String>::new());
    let back = rows(&db, "MATCH (a:C {entity_id:'A'}), (e:C {entity_id:'E'}) CALL algo.SPpaths({sourceNode:e, targetNode:a, weightProp:'dist', relDirection:'incoming'}) YIELD pathWeight RETURN pathWeight");
    assert_eq!(back, [["7"]]);
    let ss = rows(&db, "MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, weightProp:'dist', costProp:'t', maxCost:6, pathCount:50}) YIELD path, pathWeight, pathCost RETURN pathWeight, pathCost");
    assert_eq!(
        ss,
        [
            ["2", "5"],
            ["3", "1"],
            ["7", "6"],
            ["8", "1"],
            ["8", "2"],
            ["9", "2"],
            ["14", "3"]
        ]
    );
    // A path comes back as a path value.
    let lengths = rows(&db, "MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, weightProp:'dist', pathCount:3}) YIELD path RETURN length(path)");
    assert_eq!(lengths, [["1"], ["1"], ["2"]]);
    let one = rows(&db, "MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, weightProp:'dist'}) YIELD pathWeight RETURN pathWeight");
    assert_eq!(one, [["2"]]);
    for (q, message) in [
        ("MATCH (a:C {entity_id:'A'}) CALL algo.SPpaths({sourceNode:a}) YIELD path RETURN path", "sourceNode and targetNode are required"),
        ("CALL algo.SSpaths({}) YIELD path RETURN path", "sourceNode is required"),
        ("MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, relDirection:'sideways'}) YIELD path RETURN path", "relDirection"),
        ("MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, weightProp:'t', bogus:1}) YIELD path RETURN path", "unknown option bogus"),
        ("MATCH (a:C {entity_id:'A'}) CALL algo.SSpaths({sourceNode:a, weightProp:'nope'}) YIELD path RETURN path", "must be a finite number"),
    ] {
        let error = query(&db, q).unwrap_err();
        assert!(error.contains(message), "{q}: {error}");
    }
}

#[test]
fn spanning_forest_and_flow() {
    let (_d, db) = seeded();
    let forest = rows(&db, "CALL algo.MSF({nodeLabels:['C'], weightAttribute:'dist'}) YIELD edges, nodes RETURN [r IN edges | r.dist], size(nodes)");
    // FalkorDB: [3, 4, 2, 5] over A..E, [1] over X-Y, and the isolated Z as a tree of its own.
    let mut sizes = col(forest, 1);
    sizes.sort();
    assert_eq!(sizes, ["1", "2", "5"]);
    let weights = |objective: &str| {
        let r = rows(&db, &format!("CALL algo.MSF({{nodeLabels:['C'], weightAttribute:'dist', objective:'{objective}'}}) YIELD edges RETURN reduce(s = 0, r IN edges | s + r.dist)"));
        r.iter()
            .map(|r| r[0].parse::<i64>().unwrap())
            .collect::<Vec<_>>()
    };
    let (min, max) = (weights("minimize"), weights("maximize"));
    assert_eq!(min.iter().sum::<i64>(), 2 + 3 + 4 + 5 + 1);
    assert_eq!(max.iter().sum::<i64>(), 8 + 6 + 4 + 5 + 1);
    let flow = rows(&db, "MATCH (a:C {entity_id:'A'}), (e:C {entity_id:'E'}) CALL algo.maxFlow({sourceNodes:[a], targetNodes:[e], relationshipTypes:['R'], capacityProperty:'cap'}) YIELD maxFlow, edgeFlows, nodes RETURN maxFlow, edgeFlows, size(nodes)");
    // FalkorDB: 5, [3.0, 2.0, 3.0, 2.0] (floats), over A, B, D, E.
    assert_eq!(flow[0][0], "5");
    assert!(
        flow[0][1] == "[3.000000,2.000000,3.000000,2.000000]",
        "{flow:?}"
    );
    assert_eq!(flow[0][2], "4");
    for (config, message) in [
        ("sourceNodes:[a], targetNodes:[e]", "relationshipTypes is required"),
        ("sourceNodes:[a], targetNodes:[a], relationshipTypes:['R']", "both a source and a target"),
        ("sourceNodes:a, targetNodes:[e], relationshipTypes:['R']", "sourceNodes must be an array"),
        ("sourceNodes:[a], targetNodes:[e], relationshipTypes:['R'], capacityProperty:'dist', extra:1", "unknown option extra"),
    ] {
        let q = format!("MATCH (a:C {{entity_id:'A'}}), (e:C {{entity_id:'E'}}) CALL algo.maxFlow({{{config}}}) YIELD maxFlow RETURN maxFlow");
        let error = query(&db, &q).unwrap_err();
        assert!(error.contains(message), "{q}: {error}");
    }
}

#[test]
fn a_graph_over_the_limit_is_refused_with_a_message() {
    let (_d, db) = seeded();
    for call in [
        "algo.WCC",
        "algo.betweenness",
        "algo.labelPropagation",
        "algo.MSF",
        "algo.HarmonicCentrality",
    ] {
        let error = query(
            &db,
            &format!(
                "CALL {call}({{maxNodes:3}}) YIELD {} RETURN 1",
                if call == "algo.MSF" { "edges" } else { "node" }
            ),
        )
        .unwrap_err();
        assert!(
            error.contains("more than 3 visible nodes"),
            "{call}: {error}"
        );
    }
    let error = query(
        &db,
        "CALL algo.WCC({maxRelationships:2}) YIELD node RETURN node",
    )
    .unwrap_err();
    assert!(
        error.contains("more than 2 visible relationships"),
        "{error}"
    );
    let error = query(&db, "CALL algo.WCC({maxNodes:0}) YIELD node RETURN node").unwrap_err();
    assert!(error.contains("maxNodes must be at least 1"), "{error}");
}

#[test]
fn catalog_procedures() {
    let (_d, db) = seeded();
    // FalkorDB: {P: 4, Q: 1}, {K: 4, L: 1}, relCount, nodeCount, labelCount, relTypeCount.
    let stats = rows(&db, "CALL db.meta.stats() YIELD relCount, nodeCount, labelCount, relTypeCount, propertyKeyCount RETURN relCount, nodeCount, labelCount, relTypeCount, propertyKeyCount");
    assert_eq!(stats, [["13", "13", "3", "3", "6"]]);
    let labels = rows(&db, "CALL db.meta.stats() YIELD labels, relTypes RETURN labels.P, labels.Q, relTypes.K, relTypes.L");
    assert_eq!(labels, [["4", "1", "4", "1"]]);
    assert!(rows(
        &db,
        "CALL db.constraints() YIELD type, label, properties, entitytype, status RETURN type"
    )
    .is_empty());
    let procs = col(
        rows(&db, "CALL dbms.procedures() YIELD name, mode RETURN name"),
        0,
    );
    for name in [
        "algo.pageRank",
        "algo.MSF",
        "db.idx.fulltext.queryNodes",
        "db.labels",
        "dbms.functions",
    ] {
        assert!(procs.contains(&name.to_string()), "{name}");
    }
    assert!(!procs.iter().any(|p| p.contains("setNodeAcl")
        || p.contains("createIndex")
        || p.contains("checkpoint")));
    let modes = rows(
        &db,
        "CALL dbms.procedures() YIELD mode RETURN DISTINCT mode",
    );
    assert_eq!(modes, [["READ"]]);
    let functions = col(rows(&db, "CALL dbms.functions() YIELD name RETURN name"), 0);
    for name in ["abs", "count", "tolower"] {
        assert!(functions.contains(&name.to_string()), "{name}");
    }
    // Names fold their case, as FalkorDB's.
    assert_eq!(
        rows(
            &db,
            "CALL algo.wcc({nodeLabels:['Q']}) YIELD node RETURN count(*)"
        ),
        [["1"]]
    );
    assert_eq!(
        rows(
            &db,
            "CALL ALGO.PAGERANK('Q', null) YIELD node RETURN count(*)"
        ),
        [["1"]]
    );
    // Arity is checked before anything runs.
    assert!(query(&db, "CALL algo.pageRank('P') YIELD node RETURN node")
        .unwrap_err()
        .contains("2 to 2 arguments"));
    assert!(query(&db, "CALL db.constraints(1) YIELD type RETURN type")
        .unwrap_err()
        .contains("takes no arguments"));
    assert!(query(&db, "CALL algo.WCC() YIELD nothing RETURN nothing")
        .unwrap_err()
        .contains("unknown YIELD field"));
}

#[test]
fn fulltext_by_label_finds_the_index_or_says_how_to_make_one() {
    let (_d, db) = open();
    rows(&db, "CREATE (:P {entity_id:'1', title:'graph database engine'}), (:P {entity_id:'2', title:'cooking recipes'})");
    let error = query(
        &db,
        "CALL db.idx.fulltext.queryNodes('P', 'graph') YIELD node, score RETURN node",
    )
    .unwrap_err();
    assert!(
        error.contains("no full-text index on label P") && error.contains("CREATE FULLTEXT INDEX"),
        "{error}"
    );
    assert!(query(
        &db,
        "CALL db.idx.fulltext.queryNodes('Nope', 'graph') YIELD node RETURN node"
    )
    .unwrap_err()
    .contains("unknown label"));
    rows(
        &db,
        "CREATE FULLTEXT INDEX titles FOR (n:P) ON EACH [n.title]",
    );
    db.build_pending_indexes().unwrap();
    let hits = rows(
        &db,
        "CALL db.idx.fulltext.queryNodes('P', 'graph') YIELD node, score RETURN node.entity_id",
    );
    assert_eq!(hits, [["1"]]);
    rows(
        &db,
        "CREATE FULLTEXT INDEX more FOR (n:P) ON EACH [n.title]",
    );
    db.build_pending_indexes().unwrap();
    let error = query(
        &db,
        "CALL db.idx.fulltext.queryNodes('P', 'graph') YIELD node RETURN node",
    )
    .unwrap_err();
    assert!(error.contains("several full-text indexes"), "{error}");
}

// -- governed reads ---------------------------------------------------------------------

const READ: QueryAccess = QueryAccess {
    write: false,
    instance_admin: false,
};

/// n1 -> n2 -> n3 -> n4, a detour n1 -> n5 -> n4, and an isolated n6. n2 belongs to `other`
/// alone (a hidden node in the middle), n5 denies carla (a deny that wins), n3 comes from
/// connector c2 and the rest from c1 (one allowed connector of two). The n3 -> n4
/// relationship comes from a table a table-scoped reader cannot read.
fn governed() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"Item","properties":["title"]}],
        "edges": [{"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    for (id, allow, deny, connector) in [
        ("n1", "carla", "", "c1"),
        ("n2", "other", "", "c1"),
        ("n3", "carla", "", "c2"),
        ("n4", "carla", "", "c1"),
        ("n5", "carla", "carla", "c1"),
        ("n6", "carla", "", "c1"),
    ] {
        rows(
            &db,
            &format!("CREATE (:Item {{entity_id:'{id}', title:'alpha {id}'}})"),
        );
        rows(&db, &format!("CALL db.setNodeAcl({{label:'Item', entityId:'{id}', allow:['{allow}'], deny:[{}], connectorIds:['{connector}'], sources:['pub.items']}}) YIELD updated RETURN updated", if deny.is_empty() { String::new() } else { format!("'{deny}'") }));
    }
    for (a, b, table) in [
        ("n1", "n2", "pub.items"),
        ("n2", "n3", "pub.items"),
        ("n3", "n4", "secret.links"),
        ("n1", "n5", "pub.items"),
        ("n5", "n4", "pub.items"),
    ] {
        rows(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:NEXT {{w:1, acl_sources:['{table}']}}]->(b)"));
    }
    rows(
        &db,
        "CREATE FULLTEXT INDEX item_titles FOR (n:Item) ON EACH [n.title]",
    );
    db.build_pending_indexes().unwrap();
    (dir, db)
}

fn reader(connectors: Option<&[&str]>, tables: bool) -> ReadVisibility {
    ReadVisibility {
        principals: vec!["carla".into()],
        allowed_connectors: connectors.map(|c| c.iter().map(|s| s.to_string()).collect()),
        table_scope: tables.then(|| TableScope {
            names: vec!["secret.links".into()],
            allow: false,
        }),
        ..Default::default()
    }
}

fn read_as(
    db: &Database,
    visibility: &ReadVisibility,
    q: &str,
) -> Result<Vec<Vec<String>>, String> {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(visibility.clone())
        .unwrap();
    let out = tx
        .run_with_access(q, &BTreeMap::new(), READ)
        .map(|o| {
            o.rows
                .iter()
                .map(|r| r.iter().map(show).collect())
                .collect()
        })
        .map_err(|e| e.to_string());
    let _ = tx.commit();
    out
}

fn names_of(rows: Vec<Vec<String>>) -> Vec<String> {
    let mut v = col(rows, 0);
    v.sort();
    v
}

#[test]
fn algorithms_see_only_what_the_reader_may_read() {
    let (_d, db) = governed();
    let nobody = ReadVisibility {
        principals: vec!["nobody".into()],
        ..Default::default()
    };
    let everyone = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    let c1 = reader(Some(&["c1"]), false);
    let both = reader(Some(&["c1", "c2"]), false);
    let scoped = reader(Some(&["c1", "c2"]), true);
    let nodes = |v: &ReadVisibility, call: &str| {
        names_of(
            read_as(
                &db,
                v,
                &format!("CALL {call} YIELD node RETURN node.entity_id"),
            )
            .unwrap(),
        )
    };
    for call in [
        "algo.pageRank(null, null)",
        "algo.WCC()",
        "algo.labelPropagation()",
        "algo.betweenness()",
        "algo.HarmonicCentrality()",
    ] {
        assert!(nodes(&nobody, call).is_empty(), "{call}");
        assert_eq!(nodes(&c1, call), ["n1", "n4", "n6"], "{call}");
        assert_eq!(nodes(&both, call), ["n1", "n3", "n4", "n6"], "{call}");
        assert_eq!(nodes(&everyone, call).len(), 6, "{call}");
    }
    let components = |v: &ReadVisibility| {
        read_as(
            &db,
            v,
            "CALL algo.WCC() YIELD componentId RETURN DISTINCT componentId",
        )
        .unwrap()
        .len()
    };
    // n3 -> n4 survives for `both`; the table-scoped reader loses that relationship too.
    assert_eq!(components(&both), 3);
    assert_eq!(components(&scoped), 4);
    assert_eq!(components(&everyone), 2);
    // Nothing is reachable through a hidden node or a denied one, and a hidden start is no start.
    let bfs = |v: &ReadVisibility, from: &str| {
        read_as(&db, v, &format!("MATCH (a:Item {{entity_id:'{from}'}}) CALL algo.BFS(a, 5, null) YIELD nodes RETURN size(nodes)")).unwrap()
    };
    assert_eq!(bfs(&both, "n1"), [["0"]]);
    assert_eq!(bfs(&both, "n3"), [["1"]]);
    assert_eq!(bfs(&scoped, "n3"), [["0"]]);
    assert!(bfs(&both, "n2").is_empty());
    assert!(bfs(&nobody, "n1").is_empty());
    assert_eq!(bfs(&everyone, "n1"), [["4"]]);
    let path = |v: &ReadVisibility, call: &str, from: &str| {
        read_as(&db, v, &format!("MATCH (a:Item {{entity_id:'{from}'}}), (b:Item {{entity_id:'n4'}}) CALL {call} YIELD path, pathWeight RETURN pathWeight")).unwrap()
    };
    let sp = "algo.SPpaths({sourceNode:a, targetNode:b, pathCount:0})";
    assert!(path(&both, sp, "n1").is_empty(), "n2 and n5 are in the way");
    assert_eq!(path(&both, sp, "n3"), [["1"]]);
    assert!(
        path(&scoped, sp, "n3").is_empty(),
        "the relationship is hidden"
    );
    assert!(path(&c1, sp, "n3").is_empty());
    assert_eq!(path(&everyone, sp, "n1"), [["2"]]);
    let ss = "algo.SSpaths({sourceNode:a, pathCount:9})";
    assert_eq!(path(&both, ss, "n3"), [["1"]]);
    assert_eq!(path(&everyone, ss, "n1").len(), 5);
    // The spanning forest and the flow count only visible relationships.
    let msf = |v: &ReadVisibility| {
        read_as(&db, v, "CALL algo.MSF() YIELD edges RETURN size(edges)").unwrap()
    };
    assert_eq!(col(msf(&both), 0).iter().filter(|n| *n == "1").count(), 1);
    assert!(col(msf(&scoped), 0).iter().all(|n| n == "0"));
    assert!(msf(&nobody).is_empty());
    let flow = |v: &ReadVisibility, from: &str| {
        read_as(&db, v, &format!("MATCH (a:Item {{entity_id:'{from}'}}), (b:Item {{entity_id:'n4'}}) CALL algo.maxFlow({{sourceNodes:[a], targetNodes:[b], relationshipTypes:['NEXT'], capacityProperty:'w'}}) YIELD maxFlow, edges RETURN maxFlow, size(edges)")).unwrap()
    };
    assert_eq!(flow(&both, "n1"), [["0", "0"]]);
    assert_eq!(flow(&both, "n3"), [["1", "1"]]);
    assert_eq!(flow(&scoped, "n3"), [["0", "0"]]);
    assert_eq!(flow(&everyone, "n1"), [["2", "5"]]);
    // A size limit counts what the reader sees: 4 visible nodes fit in 4, the 6 of an
    // administrator do not, and the message names no number the reader cannot see.
    assert!(read_as(
        &db,
        &both,
        "CALL algo.WCC({maxNodes:4}) YIELD node RETURN node"
    )
    .is_ok());
    let error = read_as(
        &db,
        &both,
        "CALL algo.WCC({maxNodes:3}) YIELD node RETURN node",
    )
    .unwrap_err();
    assert!(
        error.contains("more than 3 visible nodes") && !error.contains('6'),
        "{error}"
    );
    assert!(read_as(
        &db,
        &everyone,
        "CALL algo.WCC({maxNodes:4}) YIELD node RETURN node"
    )
    .is_err());
    // The catalog counters refuse a reader who does not see everything.
    assert!(read_as(
        &db,
        &both,
        "CALL db.meta.stats() YIELD nodeCount RETURN nodeCount"
    )
    .is_err());
    assert_eq!(
        read_as(
            &db,
            &everyone,
            "CALL db.meta.stats() YIELD nodeCount RETURN nodeCount"
        )
        .unwrap(),
        [["6"]]
    );
}

#[test]
fn full_text_by_label_keeps_the_reader_filter() {
    let (_d, db) = governed();
    let hits = |v: &ReadVisibility| {
        names_of(read_as(&db, v, "CALL db.idx.fulltext.queryNodes('Item', 'alpha') YIELD node, score RETURN node.entity_id").unwrap())
    };
    let nobody = ReadVisibility {
        principals: vec!["nobody".into()],
        ..Default::default()
    };
    assert!(hits(&nobody).is_empty());
    assert_eq!(hits(&reader(Some(&["c1"]), false)), ["n1", "n4", "n6"]);
    assert_eq!(
        hits(&reader(Some(&["c1", "c2"]), false)),
        ["n1", "n3", "n4", "n6"]
    );
    let everyone = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    assert_eq!(hits(&everyone).len(), 6);
}

#[test]
fn a_reader_may_call_each_new_name_and_nothing_else_became_reachable() {
    let (_d, db) = seeded();
    let allowed = [
        "CALL algo.pageRank(null, null) YIELD node RETURN node",
        "CALL algo.BFS(null, 1, null) YIELD nodes RETURN nodes",
        "CALL algo.SPpaths({sourceNode: null}) YIELD path RETURN path",
        "CALL algo.SSpaths({sourceNode: null}) YIELD path RETURN path",
        "CALL algo.WCC() YIELD node RETURN node",
        "CALL algo.betweenness() YIELD node RETURN node",
        "CALL algo.labelPropagation() YIELD node RETURN node",
        "CALL algo.HarmonicCentrality() YIELD node RETURN node",
        "CALL algo.MSF() YIELD edges RETURN edges",
        "CALL algo.maxFlow({}) YIELD maxFlow RETURN maxFlow",
        "CALL db.constraints() YIELD type RETURN type",
        "CALL db.meta.stats() YIELD nodeCount RETURN nodeCount",
        "CALL dbms.procedures() YIELD name RETURN name",
        "CALL dbms.functions() YIELD name RETURN name",
        "CALL db.idx.fulltext.queryNodes('P', 'x') YIELD node RETURN node",
    ];
    for q in allowed {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let result = tx.run_with_access(q, &BTreeMap::new(), READ);
        // Authorization happens first: whatever else is wrong (missing arguments, no index),
        // it is never the authorizer that stops a reader.
        if let Err(error) = result {
            assert!(
                !error.to_string().contains("not authorized"),
                "{q}: {error}"
            );
            assert!(!error.to_string().contains("access"), "{q}: {error}");
        }
    }
    // `dbms.procedures` lists only what a reader may really call.
    for name in col(
        rows(&db, "CALL dbms.procedures() YIELD name RETURN name"),
        0,
    ) {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        if let Err(error) = tx.run_with_access(&format!("CALL {name}()"), &BTreeMap::new(), READ) {
            let error = error.to_string();
            assert!(
                !error.contains("not authorized") && !error.contains("access required"),
                "{name}: {error}"
            );
        }
    }
    // Everything that writes or administers is still refused for a reader, and so is any
    // procedure this release does not know, including the other FalkorDB names.
    for q in [
        "CALL db.setNodeAcl({label:'P', entityId:'a', allow:['x']}) YIELD updated RETURN updated",
        "CALL db.createIndex('P', 'title') YIELD x RETURN x",
        "CALL db.checkpoint('x') YIELD name RETURN name",
        "CALL db.idx.fulltext.createNodeIndex('P', 'title')",
        "CALL db.idx.fulltext.drop('P')",
        "CALL db.idx.vector.queryNodes('P', 'v', 3, [1.0]) YIELD node RETURN node",
        "CALL algo.pageRank.stream(null, null) YIELD node RETURN node",
        "CALL algo.write() YIELD x RETURN x",
        "CALL db.nodeAcls([]) YIELD label RETURN label",
    ] {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let error = tx
            .run_with_access(q, &BTreeMap::new(), READ)
            .expect_err(q)
            .to_string();
        assert!(
            error.contains("unknown procedure")
                || error.contains("access required")
                || error.contains("write"),
            "{q}: {error}"
        );
    }
    // A write cannot share a query with the new calls.
    let error = query(
        &db,
        "CREATE (:P {entity_id:'zz'}) WITH 1 AS x CALL algo.WCC() YIELD node RETURN node",
    )
    .unwrap_err();
    assert!(
        error.contains("cannot share a query with writes") || error.contains("first clause"),
        "{error}"
    );
}
