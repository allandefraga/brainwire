//! What only shows once the four parity lanes are together: temporal values in the new
//! functions, hidden variables, indexes and governed reads across features.
use std::collections::BTreeMap;

use brainwire_core::acl::{ReadVisibility, TableScope};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn show(out: &Out) -> String {
    match out {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::Int(n)) => n.to_string(),
        Out::Value(Value::Null) => "null".into(),
        Out::Value(Value::Bool(b)) => b.to_string(),
        Out::Value(Value::Temporal(t)) => t.to_string(),
        Out::Value(Value::List(items)) => format!(
            "[{}]",
            items
                .iter()
                .map(|v| show(&Out::Value(v.clone())))
                .collect::<Vec<_>>()
                .join(",")
        ),
        Out::List(items) => format!("[{}]", items.iter().map(show).collect::<Vec<_>>().join(",")),
        other => format!("{other:?}"),
    }
}

fn table(rows: Vec<Vec<Out>>) -> Vec<Vec<String>> {
    rows.iter().map(|r| r.iter().map(show).collect()).collect()
}

fn run(db: &Database, q: &str) -> Vec<Vec<String>> {
    table(
        execute(db, q, &BTreeMap::new())
            .unwrap_or_else(|e| panic!("{q}: {e}"))
            .rows,
    )
}

fn fails(db: &Database, q: &str) -> String {
    match execute(db, q, &BTreeMap::new()) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("{q} should fail"),
    }
}

fn one(db: &Database, q: &str) -> String {
    run(db, q).remove(0).remove(0)
}

fn items() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label":"Item","properties":["name","day","at"],"indexed_fields":["day"]},
                  {"label":"Other","properties":["name"]}],
        "edges": [{"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w","at"]}]
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

#[test]
fn temporal_values_in_type_json_sort_and_dedup() {
    let (_d, db) = items();
    let cases = [
        ("typeOf(date('2026-01-10'))", "Date"),
        ("typeOf(duration('P1D'))", "Duration"),
        ("typeOf(localtime('10:00'))", "Time"),
        ("typeOf(localdatetime('2026-01-10T10:00:00'))", "Datetime"),
        ("typeOf(datetime('2026-01-10T10:00:00Z'))", "Datetime"),
        ("valueType(date('2026-01-10'))", "DATE NOT NULL"),
        ("valueType(duration('P1D'))", "DURATION NOT NULL"),
        ("toJSON(date('2026-01-10'))", "\"2026-01-10\""),
        (
            "list.sort([date('2026-03-01'), date('2026-01-10'), date('2026-02-01')])",
            "[2026-01-10,2026-02-01,2026-03-01]",
        ),
        (
            "list.sort([date('2026-03-01'), date('2026-01-10')], false)",
            "[2026-03-01,2026-01-10]",
        ),
        (
            "list.dedup([date('2026-01-10'), date('2026-01-10'), date('2026-02-01')])",
            "[2026-01-10,2026-02-01]",
        ),
        ("list.dedup([duration('P1D'), duration('P1D')])", "[P1D]"),
    ];
    for (expr, want) in cases {
        assert_eq!(one(&db, &format!("RETURN {expr}")), want, "{expr}");
    }
}

#[test]
fn dbms_functions_lists_the_new_and_temporal_functions() {
    let (_d, db) = items();
    let listed: Vec<String> = run(&db, "CALL dbms.functions() YIELD name RETURN name")
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    for must in [
        "abs",
        "count",
        "pow",
        "string.join",
        "list.sort",
        "typeof",
        "tojson",
        "date",
        "datetime.fromepoch",
        "duration.between",
        "indegree",
        "vec.cosinedistance",
        "pi",
    ] {
        assert!(listed.iter().any(|n| n == must), "{must}");
    }
    assert!(!listed.iter().any(|n| n == "||"));
}

#[test]
fn label_alternatives_hide_their_variable_from_return_star() {
    let (_d, db) = items();
    run(
        &db,
        "CREATE (:Item {entity_id:'a', name:'a'}), (:Other {entity_id:'o', name:'o'})",
    );
    let out = execute(
        &db,
        "MATCH (:Item|Other), (b:Item) RETURN *",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(out.fields, ["b"]);
    assert_eq!(out.rows.len(), 2);
    assert_eq!(
        run(&db, "MATCH (n:Item|Other) RETURN n.name ORDER BY n.name"),
        [["a"], ["o"]]
    );
}

#[test]
fn a_temporal_value_against_an_indexed_property_matches_the_unindexed_answer() {
    let (_d, db) = items();
    run(&db, "CREATE (:Item {entity_id:'a', day:'2026-01-10', at:'2026-01-10'}), (:Item {entity_id:'b', day:'2026-02-01', at:'2026-02-01'})");
    run(&db, "MATCH (a:Item {entity_id:'a'}), (b:Item {entity_id:'b'}) CREATE (a)-[:NEXT {w:1, at:'2026-01-10'}]->(b)");
    // `day` is indexed, `at` is not: same text, same predicate, same rows.
    for op in ["=", "<", "<=", ">", ">=", "<>"] {
        for (l, r) in [("n.F", "date('2026-01-10')"), ("date('2026-01-10')", "n.F")] {
            let q = |f: &str| {
                format!(
                    "MATCH (n:Item) WHERE {} {op} {} RETURN n.entity_id ORDER BY 1",
                    l.replace('F', f),
                    r.replace('F', f)
                )
            };
            assert_eq!(run(&db, &q("day")), run(&db, &q("at")), "{op}");
        }
    }
    assert_eq!(
        run(
            &db,
            "MATCH (n:Item) WHERE date(n.day) = date('2026-01-10') RETURN n.entity_id"
        ),
        [["a"]]
    );
    assert_eq!(
        run(
            &db,
            "MATCH (n:Item {day: toString(date('2026-01-10'))}) RETURN n.entity_id"
        ),
        [["a"]]
    );
    // Relationship property, before and after an index exists on it.
    let rel = |op: &str| {
        run(
            &db,
            &format!("MATCH ()-[r:NEXT]->() WHERE r.at {op} date('2026-01-10') RETURN count(r)"),
        )
    };
    let before: Vec<_> = ["=", "<", ">=", "<>"].iter().map(|o| rel(o)).collect();
    run(&db, "CREATE INDEX FOR ()-[r:NEXT]-() ON (r.at)");
    let after: Vec<_> = ["=", "<", ">=", "<>"].iter().map(|o| rel(o)).collect();
    assert_eq!(before, after);
    assert_eq!(
        run(
            &db,
            "MATCH ()-[r:NEXT {at: toString(date('2026-01-10'))}]->() RETURN count(r)"
        ),
        [["1"]]
    );
    // Now one node of each type under the index: text and date never match each other.
    run(
        &db,
        "CREATE (:Item {entity_id:'c', day: date('2026-01-10'), at: date('2026-01-10')})",
    );
    for op in ["=", "<", "<=", ">", ">=", "<>"] {
        for value in ["date('2026-01-10')", "'2026-01-10'"] {
            let q = |f: &str| {
                format!("MATCH (n:Item) WHERE n.{f} {op} {value} RETURN n.entity_id ORDER BY 1")
            };
            assert_eq!(run(&db, &q("day")), run(&db, &q("at")), "{op} {value}");
        }
    }
}

fn governed() -> (tempfile::TempDir, Database) {
    let (d, db) = items();
    for id in ["n1", "n2", "n3", "n4", "n5"] {
        run(
            &db,
            &format!(
                "CREATE (:Item {{entity_id:'{id}', name:'{id}', day:'2026-01-1{}'}})",
                &id[1..]
            ),
        );
        let who = if id == "n2" { "other" } else { "carla" };
        run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{id}',allow:['{who}'],deny:[],sources:['pub.items']}}) YIELD updated RETURN updated"));
    }
    for (a, b, src) in [
        ("n1", "n2", "pub.items"),
        ("n2", "n3", "pub.items"),
        ("n3", "n4", "secret.links"),
        ("n1", "n5", "pub.items"),
        ("n5", "n4", "pub.items"),
    ] {
        run(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:NEXT {{w:1, acl_sources:['{src}']}}]->(b)"));
    }
    (d, db)
}

fn read_as(
    db: &Database,
    principals: &[&str],
    allow_all: bool,
    q: &str,
) -> Result<Vec<Vec<String>>, String> {
    let visibility = if allow_all {
        ReadVisibility {
            allow_all: true,
            ..Default::default()
        }
    } else {
        ReadVisibility {
            principals: principals.iter().map(|p| p.to_string()).collect(),
            table_scope: Some(TableScope {
                names: vec!["secret.links".into()],
                allow: false,
            }),
            ..Default::default()
        }
    };
    read_with(db, &visibility, q)
}

fn read_with(
    db: &Database,
    visibility: &ReadVisibility,
    q: &str,
) -> Result<Vec<Vec<String>>, String> {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(visibility.clone())
        .unwrap();
    let rows = tx
        .run_with_access(
            q,
            &BTreeMap::new(),
            QueryAccess {
                write: false,
                instance_admin: false,
            },
        )
        .map(|o| table(o.rows))
        .map_err(|e| e.to_string());
    let _ = tx.commit();
    rows
}

fn names(rows: Vec<Vec<String>>) -> Vec<String> {
    let mut v: Vec<String> = rows.into_iter().map(|r| r.join("|")).collect();
    v.sort();
    v
}

#[test]
fn crossed_features_never_reveal_a_hidden_node() {
    let (_d, db) = governed();
    let queries: &[(&str, &[&str], &[&str])] = &[
        (
            "MATCH (a:Item|Other) WHERE 'n0' < a.name < 'n9' AND EXISTS { (a)-[:NEXT]->(b) } RETURN a.name",
            &["n1", "n5"],
            &["n1", "n2", "n3", "n5"],
        ),
        (
            "MATCH (a:Item) WHERE EXISTS { (a)-[:NEXT]->(b) WHERE b.name = 'n2' } RETURN a.name",
            &[],
            &["n1"],
        ),
        (
            "MATCH (a:Item) RETURN a.name, COUNT { (a)-[:NEXT]->() } AS c, outDegree(a) AS d, inDegree(a) AS i",
            &["n1|1|1|0", "n3|0|0|0", "n4|0|0|1", "n5|1|1|1"],
            &["n1|2|2|0", "n2|1|1|1", "n3|1|1|1", "n4|0|0|2", "n5|1|1|1"],
        ),
        (
            "MATCH (a:Item {name:'n1'}) RETURN [(a)-[:NEXT]->(b) | b.name]",
            &["[n5]"],
            &["[n2,n5]"],
        ),
        (
            "MATCH (a:Item) CALL { WITH a MATCH (a)-[:NEXT]->(b) RETURN b.name AS nb } RETURN a.name, nb",
            &["n1|n5", "n5|n4"],
            &["n1|n2", "n1|n5", "n2|n3", "n3|n4", "n5|n4"],
        ),
        (
            "MATCH (a:Item) WHERE date(a.day) >= date('2026-01-10') AND COUNT { (a)-[:NEXT]->() } > 0 RETURN a.name",
            &["n1", "n5"],
            &["n1", "n2", "n3", "n5"],
        ),
        (
            "CALL algo.WCC({nodeLabels:['Item']}) YIELD node WITH node WHERE EXISTS { (node)-[:NEXT]->(:Item) } RETURN node.name",
            &["n1", "n5"],
            &["n1", "n2", "n3", "n5"],
        ),
        (
            "CALL algo.WCC({nodeLabels:['Item']}) YIELD node RETURN count(node)",
            &["4"],
            &["5"],
        ),
    ];
    for (q, carla, all) in queries {
        let sorted = |v: &[&str]| {
            let mut v: Vec<String> = v.iter().map(|s| s.to_string()).collect();
            v.sort();
            v
        };
        match read_as(&db, &["carla"], false, q) {
            Ok(rows) => assert_eq!(names(rows), sorted(carla), "carla: {q}"),
            Err(e) => panic!("carla: {q}: {e}"),
        }
        assert_eq!(
            names(read_as(&db, &[], true, q).unwrap()),
            sorted(all),
            "allow_all: {q}"
        );
        if let Ok(rows) = read_as(&db, &["nobody"], false, q) {
            let flat = names(rows).join(" ");
            assert!(!flat.contains("n2"), "nobody: {q}: {flat}");
        }
    }
}

#[test]
fn crossed_features_agree_on_plain_data() {
    let (_d, db) = items();
    run(&db, "CREATE (:Item {entity_id:'a', name:'a', day:'2026-01-10'}), (:Item {entity_id:'b', name:'b', day:'2026-02-01'})");
    assert_eq!(
        one(&db, "MATCH (n:Item|Other) WHERE date(n.day) < date('2026-01-10') + duration('P1M') RETURN count(n)"),
        "2"
    );
    assert_eq!(
        one(&db, "MATCH (n:Item) WHERE typeOf(date(n.day)) = 'Date' AND EXISTS { MATCH (m:Item) WHERE m.name > n.name } RETURN count(n)"),
        "1"
    );
    assert_eq!(
        one(
            &db,
            "CALL { MATCH (n:Item) RETURN max(date(n.day)) AS d } RETURN toString(d)"
        ),
        "2026-02-01"
    );
}

#[test]
fn with_where_filters_after_skip_and_limit() {
    let (_d, db) = items();
    assert_eq!(
        run(
            &db,
            "UNWIND [3,1,2,5,4] AS x WITH x ORDER BY x LIMIT 2 WHERE x > 1 RETURN x"
        ),
        [["2"]]
    );
    assert_eq!(
        run(&db, "UNWIND [3,1,2,5,4] AS x WITH x ORDER BY x SKIP 1 LIMIT 3 WHERE x > 2 RETURN x ORDER BY x"),
        [["3"], ["4"]]
    );
    assert_eq!(
        run(
            &db,
            "UNWIND [3,1,2,5,4] AS x WITH x ORDER BY x DESC LIMIT 2 WHERE x < 5 RETURN x"
        ),
        [["4"]]
    );
    assert_eq!(
        run(
            &db,
            "UNWIND [3,1,2] AS x WITH x WHERE x > 1 RETURN count(*)"
        ),
        [["2"]]
    );
    assert_eq!(
        run(
            &db,
            "UNWIND [1,1,2,3] AS x WITH x, count(*) AS c ORDER BY x LIMIT 2 WHERE c > 1 RETURN x"
        ),
        [["1"]]
    );
}

/// The worst expressions the parser admits, run on the server's 64 MiB query stack: a deep one
/// is a clear error or an answer, never a stack overflow. (In a debug build a 1000-term chain
/// needs more than 32 MiB; a 2 MiB thread only holds the bracketed shapes, see below.)
#[test]
fn the_deepest_admitted_expressions_fit_the_server_stack() {
    deepest(64, true);
}

#[test]
fn bracketed_nesting_fits_a_two_mib_stack() {
    deepest(2, false);
}

fn deepest(stack: usize, chains: bool) {
    let shapes: Vec<(&str, String)> = vec![
        ("sum", vec!["1"; 1000].join(" + ")),
        ("and", vec!["true"; 1000].join(" AND ")),
        ("parens", format!("{}1{}", "(".repeat(60), ")".repeat(60))),
        (
            "coalesce",
            format!("{}1{}", "coalesce(null, ".repeat(60), ")".repeat(60)),
        ),
        ("lists", format!("{}1{}", "[".repeat(60), "]".repeat(60))),
        ("neg", format!("{}1", "-".repeat(1000))),
        ("not", format!("{}true", "NOT ".repeat(1000))),
        (
            "case",
            format!(
                "{}1{}",
                "CASE WHEN true THEN ".repeat(60),
                " END".repeat(60)
            ),
        ),
        (
            "mixed",
            format!("{}1{}", "coalesce((".repeat(30), ")+1)".repeat(30)),
        ),
        ("concat", vec!["'a'"; 1000].join(" || ")),
        ("over", vec!["1"; 5000].join(" + ")),
    ];
    for (name, expr) in shapes {
        if !chains && !["parens", "coalesce", "lists", "case", "mixed"].contains(&name) {
            continue;
        }
        let query = format!("RETURN {expr}");
        let handle = std::thread::Builder::new()
            .name(name.into())
            .stack_size(stack << 20)
            .spawn(move || {
                let (_d, db) = items();
                execute(&db, &query, &BTreeMap::new())
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        match handle.join().unwrap() {
            Ok(()) => {}
            Err(e) => assert!(
                e.contains("nested") || e.contains("deep") || e.contains("too"),
                "{name}: {e}"
            ),
        }
    }
}

/// `(id, allow, deny, connector, source table)` of every node of the permission matrix.
const NODES: [(&str, &str, &str, &str, &str); 8] = [
    ("n1", "carla", "", "c1", "pub.items"),
    ("n2", "other", "", "c1", "pub.items"),
    ("n3", "carla", "", "c2", "pub.items"),
    ("n4", "carla", "", "c1", "pub.items"),
    ("n5", "carla", "carla", "c1", "pub.items"),
    ("n6", "carla", "", "c1", "pub.items"),
    ("n7", "carla", "", "c1", "pub.items"),
    ("n8", "carla", "", "c1", "secret.items"),
];
const LINKS: [(&str, &str, &str); 13] = [
    ("n1", "n2", "pub.links"),
    ("n2", "n4", "pub.links"),
    ("n1", "n5", "pub.links"),
    ("n5", "n4", "pub.links"),
    ("n1", "n3", "pub.links"),
    ("n3", "n4", "pub.links"),
    ("n1", "n4", "secret.links"),
    ("n4", "n6", "pub.links"),
    ("n1", "n7", "secret.links"),
    ("n6", "n7", "pub.links"),
    ("n7", "n1", "pub.links"),
    ("n1", "n8", "pub.links"),
    ("n8", "n6", "pub.links"),
];

/// The matrix graph, or only the part of it `keep` names: what one reader may see, stored
/// alone with no permission at all.
fn matrix_graph(keep: Option<(&[&str], bool)>) -> (tempfile::TempDir, Database) {
    let (d, db) = items();
    let kept = |id: &str| keep.is_none_or(|(nodes, _)| nodes.contains(&id));
    for (id, allow, deny, connector, source) in NODES.into_iter().filter(|n| kept(n.0)) {
        run(
            &db,
            &format!("CREATE (:Item {{entity_id:'{id}', name:'alpha {id}'}})"),
        );
        if keep.is_none() {
            let deny = if deny.is_empty() { "" } else { "'carla'" };
            run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{id}',allow:['{allow}'],deny:[{deny}],connectorIds:['{connector}'],sources:['{source}']}}) YIELD updated RETURN updated"));
        }
    }
    for (a, b, source) in LINKS {
        if !kept(a) || !kept(b) || (source == "secret.links" && keep.is_some_and(|k| !k.1)) {
            continue;
        }
        let sources = match keep {
            None => format!(", acl_sources:['{source}']"),
            Some(_) => String::new(),
        };
        run(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:NEXT {{w:1{sources}}}]->(b)"));
    }
    run(
        &db,
        "CREATE FULLTEXT INDEX item_names FOR (n:Item) ON EACH [n.name]",
    );
    db.build_pending_indexes().unwrap();
    (d, db)
}

/// Every construct that walks the graph, for every kind of reader. The answer must be the one
/// an unrestricted reader gets from a graph that never held the hidden nodes and
/// relationships: so no count, order, length, score or error can show them.
#[test]
fn every_construct_answers_as_if_the_hidden_part_did_not_exist() {
    let (_d, db) = matrix_graph(None);
    let scope = || {
        Some(TableScope {
            names: vec!["secret.links".into(), "secret.items".into()],
            allow: false,
        })
    };
    let reader = |who: &str, connectors: Option<&[&str]>, scoped: bool| ReadVisibility {
        principals: vec![who.into()],
        allowed_connectors: connectors.map(|c| c.iter().map(|s| s.to_string()).collect()),
        table_scope: if scoped { scope() } else { None },
        ..Default::default()
    };
    let all = |principals: &[&str], scoped: bool| ReadVisibility {
        allow_all: true,
        principals: principals.iter().map(|s| s.to_string()).collect(),
        table_scope: if scoped { scope() } else { None },
        ..Default::default()
    };
    // (reader, visibility, nodes it may see, whether it sees `secret.links`)
    let profiles: Vec<(&str, ReadVisibility, &[&str], bool)> = vec![
        ("no access", reader("nobody", None, false), &[], true),
        (
            "deny all",
            ReadVisibility {
                deny_all: true,
                ..reader("carla", None, false)
            },
            &[],
            true,
        ),
        (
            "no connector allowed",
            reader("carla", Some(&[]), false),
            &[],
            true,
        ),
        (
            "one connector of two",
            reader("carla", Some(&["c1"]), false),
            &["n1", "n4", "n6", "n7", "n8"],
            true,
        ),
        (
            "a deny and a hidden middle",
            reader("carla", None, false),
            &["n1", "n3", "n4", "n6", "n7", "n8"],
            true,
        ),
        (
            "table scope",
            reader("carla", None, true),
            &["n1", "n3", "n4", "n6", "n7"],
            false,
        ),
        (
            "one connector and table scope",
            reader("carla", Some(&["c1"]), true),
            &["n1", "n4", "n6", "n7"],
            false,
        ),
        (
            "allow_all",
            all(&[], false),
            &["n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"],
            true,
        ),
        (
            "document grants and no document",
            ReadVisibility {
                knowledge_grants: Some(vec![]),
                ..reader("carla", None, false)
            },
            &["n1", "n3", "n4", "n6", "n7", "n8"],
            true,
        ),
        (
            "allow_all with a deny",
            all(&["carla"], false),
            &["n1", "n2", "n3", "n4", "n6", "n7", "n8"],
            true,
        ),
        (
            "allow_all with a table scope",
            all(&[], true),
            &["n1", "n2", "n3", "n4", "n5", "n6", "n7"],
            false,
        ),
    ];
    let queries = [
        // Reads and predicates.
        "MATCH (a:Item)-[r:NEXT]->(b) RETURN a.name, r.w, b.name",
        "MATCH (a:Item)--(b) RETURN a.name, count(b)",
        "MATCH (a:Item) WHERE (a)-[:NEXT]->() RETURN a.name",
        "MATCH (a:Item) WHERE NOT (a)-[:NEXT]->()-[:NEXT]->() RETURN a.name",
        "MATCH (a:Item) RETURN a.name, outDegree(a), inDegree(a), outDegree(a, 'NEXT')",
        "MATCH (b:Item {entity_id:'n4'}) WHERE (:Item)-[:NEXT]->(b) RETURN b.name",
        "MATCH (a:Item) WHERE (a)-[:NEXT*2..2]->(:Item {entity_id:'n4'}) RETURN a.name",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item) WHERE (a)-[:NEXT*..3]->(b) RETURN b.name",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item) WHERE (b)-[:NEXT*2..3]-(a) RETURN b.name",
        "MATCH (a:Item)-[r:NEXT]->(b) WHERE (a)-[r]->()-[:NEXT]->() RETURN a.name, b.name",
        // EXISTS, COUNT, COLLECT.
        "MATCH (a:Item) WHERE EXISTS { (a)-[:NEXT]->(b) } RETURN a.name",
        "MATCH (a:Item) WHERE EXISTS { (a)-[:NEXT]->()-[:NEXT]->(:Item {entity_id:'n4'}) } RETURN a.name",
        "MATCH (a:Item) RETURN a.name, EXISTS { MATCH (a)-[r:NEXT]->(b) WHERE b.name ENDS WITH '2' OR b.name ENDS WITH '5' }",
        "RETURN EXISTS { (:Item {entity_id:'n2'}) }, EXISTS { (:Item {entity_id:'n5'}) }",
        "MATCH (a:Item) RETURN a.name, COUNT { (a)-[:NEXT]->() }, COUNT { (a)<-[:NEXT]-() }",
        "RETURN COUNT { (:Item) }, COUNT { ()-[:NEXT]->() }, COUNT { MATCH (a)-[:NEXT*1..3]->(b) RETURN a, b }",
        "MATCH (a:Item) RETURN a.name, COLLECT { MATCH (a)-[:NEXT]->(b) RETURN b.name ORDER BY b.name }",
        "RETURN COLLECT { MATCH (b:Item) RETURN b.name ORDER BY b.name DESC LIMIT 3 }",
        // Pattern comprehension.
        "MATCH (a:Item) RETURN a.name, list.sort([(a)-[:NEXT]->(b) | b.name])",
        "MATCH (a:Item) RETURN a.name, size([(a)-[:NEXT]->()-[:NEXT]->(c) | c])",
        "MATCH (a:Item) RETURN a.name, size([p = (a)-[:NEXT*1..3]->(c) | p])",
        // CALL {}.
        "MATCH (a:Item) CALL { WITH a MATCH (a)-[:NEXT]->(b) RETURN count(b) AS c } RETURN a.name, c",
        "CALL { MATCH (a:Item) RETURN a.name AS n UNION MATCH ()-[:NEXT]->(b) RETURN b.name AS n } RETURN n",
        "MATCH (a:Item) CALL { WITH a OPTIONAL MATCH (a)-[:NEXT]->(b)-[:NEXT]->(c) RETURN c.name AS c ORDER BY c LIMIT 1 } RETURN a.name, c",
        // Variable length.
        "MATCH (a:Item {entity_id:'n1'})-[:NEXT*1..3]->(b) RETURN b.name",
        "MATCH p = (a:Item)-[:NEXT*2..3]->(b) RETURN [n IN nodes(p) | n.name], length(p)",
        "MATCH (a:Item {entity_id:'n1'})-[:NEXT*0..2]-(b) RETURN b.name",
        "MATCH (a:Item {entity_id:'n1'}) RETURN EXISTS { (a)-[:NEXT*2..2]->(:Item {entity_id:'n4'}) }",
        // Shortest paths.
        "MATCH (a:Item {entity_id:'n1'}), (b:Item) WHERE a <> b MATCH p = shortestPath((a)-[:NEXT*..5]->(b)) RETURN b.name, length(p)",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item {entity_id:'n4'}) MATCH p = allShortestPaths((a)-[:NEXT*..5]->(b)) RETURN [n IN nodes(p) | n.name]",
        "MATCH (a:Item {entity_id:'n3'}), (b:Item {entity_id:'n1'}) MATCH p = shortestPath((a)-[:NEXT*..5]-(b)) RETURN length(p), [n IN nodes(p) | n.name]",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item {entity_id:'n6'}) RETURN length(shortestPath((a)-[:NEXT*..5]->(b)))",
        // algo.*
        "CALL algo.WCC() YIELD node, componentId WITH componentId, count(node) AS c RETURN c",
        "CALL algo.pageRank('Item', 'NEXT') YIELD node, score RETURN node.name, round(score * 1000)",
        "CALL algo.labelPropagation() YIELD node, communityId WITH communityId, count(node) AS c RETURN c",
        "CALL algo.betweenness() YIELD node, score RETURN node.name, round(score * 1000)",
        "CALL algo.HarmonicCentrality() YIELD node, score, reachable RETURN node.name, round(score * 1000), reachable",
        "CALL algo.MSF() YIELD nodes, edges RETURN size(nodes), size(edges)",
        "MATCH (a:Item {entity_id:'n1'}) CALL algo.BFS(a, 0, 'NEXT') YIELD nodes, edges RETURN list.sort([n IN nodes | n.name]), size(edges)",
        "MATCH (a:Item {entity_id:'n1'}) CALL algo.BFS(a, 1, null) YIELD nodes RETURN list.sort([n IN nodes | n.name])",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item {entity_id:'n4'}) CALL algo.SPpaths({sourceNode:a, targetNode:b, relTypes:['NEXT'], maxLen:4, pathCount:0}) YIELD path, pathWeight RETURN [n IN nodes(path) | n.name], pathWeight",
        "MATCH (a:Item {entity_id:'n1'}) CALL algo.SSpaths({sourceNode:a, relTypes:['NEXT'], maxLen:3, pathCount:20}) YIELD path RETURN [n IN nodes(path) | n.name]",
        "MATCH (a:Item {entity_id:'n1'}), (b:Item {entity_id:'n6'}) CALL algo.maxFlow({sourceNodes:[a], targetNodes:[b], relationshipTypes:['NEXT'], capacityProperty:'w'}) YIELD maxFlow, nodes RETURN maxFlow, list.sort([n IN nodes | n.name])",
        // Full-text.
        "CALL db.idx.fulltext.queryNodes('Item', 'alpha') YIELD node, score RETURN node.name, score",
        "CALL db.index.fulltext.queryNodes('item_names', 'alpha', {limit: 2}) YIELD node, score RETURN score",
        "CALL db.index.fulltext.queryNodes('item_names', 'n2 n5') YIELD node, score RETURN node.name, score",
    ];
    let everyone = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    // Full-text scores of a reader who may miss something are measured on the documents that
    // match, so the reader they are compared with is one of those, who here misses nothing.
    let measured = ReadVisibility {
        principals: vec!["nobody".into()],
        ..everyone.clone()
    };
    let mut wrong = vec![];
    for (who, visibility, nodes, links) in &profiles {
        let (_m, mirror) = matrix_graph(Some((nodes, *links)));
        for q in queries {
            let whole = if q.contains("fulltext") && !visibility.sees_everything() {
                &measured
            } else {
                &everyone
            };
            let (got, want) = (
                read_with(&db, visibility, q).map(names),
                read_with(&mirror, whole, q).map(names),
            );
            if got != want {
                wrong.push(format!("{who}: {q}\n   got {got:?}\n  want {want:?}"));
            }
            if *who == "allow_all" {
                if let Err(e) = &want {
                    wrong.push(format!("the query itself fails: {q}: {e}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// a->b, a->c, b->c, c->d of `Item`, and `Other` o.
fn diamond() -> (tempfile::TempDir, Database) {
    let (d, db) = items();
    run(&db, "CREATE (:Item {entity_id:'a', name:'a', day:'1'}), (:Item {entity_id:'b', name:'b', day:'1'}), (:Item {entity_id:'c', name:'c', day:'2'}), (:Item {entity_id:'d', name:'d', day:'2'}), (:Other {entity_id:'o', name:'o'})");
    for (from, to, w) in [("a", "b", 1), ("b", "c", 2), ("c", "d", 3), ("a", "c", 4)] {
        run(&db, &format!("MATCH (x:Item {{entity_id:'{from}'}}), (y:Item {{entity_id:'{to}'}}) CREATE (x)-[:NEXT {{w:{w}}}]->(y)"));
    }
    (d, db)
}

#[test]
fn quoted_type_alternatives_work_in_every_pattern_position() {
    let (_d, db) = diamond();
    // `%` is the type expression: one that matches, then one that is declared nowhere.
    let positions = [
        "MATCH (x:Item)-[%]->(y) RETURN count(*)",
        "MATCH (x:Item) OPTIONAL MATCH (x)-[r%]->(y) RETURN count(r)",
        "MATCH (x:Item) WHERE (x)-[%]->() RETURN count(*)",
        "MATCH (x:Item) WHERE exists((x)-[%]->()) RETURN count(*)",
        "MATCH (x:Item) RETURN sum(size([(x)-[%]->(y) | y]))",
        "MATCH (x:Item) WHERE EXISTS { (x)-[%]->() } RETURN count(*)",
        "MATCH (x:Item) RETURN sum(COUNT { (x)-[%]->() })",
        "MATCH (x:Item) RETURN sum(size(COLLECT { MATCH (x)-[%]->(y) RETURN y.name }))",
        "MATCH (x:Item) CALL { WITH x MATCH (x)-[%]->(y) RETURN y } RETURN count(*)",
        "MATCH (x:Item {name:'a'})-[%*1..3]->(y) RETURN count(*)",
        "MATCH (x:Item {name:'a'}) WHERE (x)-[%*1..3]->(:Item {name:'d'}) RETURN count(*)",
        "MATCH (x:Item {name:'a'}), (y:Item {name:'d'}) MATCH p = shortestPath((x)-[%*..4]->(y)) RETURN count(p)",
        "MATCH (x:Item {name:'a'}), (y:Item {name:'d'}) MATCH p = allShortestPaths((x)-[%*..4]->(y)) RETURN count(p)",
        "MATCH (x:Item {name:'a'}), (y:Item {name:'d'}) WITH shortestPath((x)-[%*..4]->(y)) AS p RETURN count(p)",
    ];
    for q in positions {
        let want = one(&db, &q.replace('%', ":NEXT"));
        assert_ne!(want, "0", "{q}");
        // Naming a type twice does not read it twice.
        for types in [
            ":`NEXT`|`NOPE`",
            ":`NOPE`|`NEXT`",
            ":`NEXT`|:`NOPE`",
            ":NEXT|NEXT",
        ] {
            assert_eq!(one(&db, &q.replace('%', types)), want, "{types} in {q}");
        }
        for types in [":`NOPE`", ":`NOPE`|`NEITHER`"] {
            assert_eq!(one(&db, &q.replace('%', types)), "0", "{types} in {q}");
        }
    }
    // A subquery inside the property map does not lose the label alternatives around it.
    assert!(run(&db, "MATCH (n:Item|Nope {name: CASE WHEN EXISTS { MATCH (z:Item|Other) } THEN 'o' ELSE 'a' END}) RETURN n.name").is_empty());
}

#[test]
fn a_pattern_predicate_answers_as_exists_does() {
    let (_d, db) = diamond();
    for pattern in [
        "(x)-[:NEXT]->(y)",
        "(x)--(y)",
        "(x)<-[:NEXT]-(y)",
        "(x)-[:NEXT*]->(y)",
        "(x)-[:NEXT*]-(y)",
        "(x)-[:NEXT*0..]->(y)",
        "(x)-[:NEXT*..2]->(y)",
        "(x)-[:NEXT*2]->(y)",
        "(x)-[:NEXT*3..3]->(y)",
        "(x)-[:NEXT*2..3]-(y)",
        "(x)-[:NEXT*4..]-(y)",
        "(x)-[:NEXT]->()-[:NEXT]->(y)",
        "(x)-[:NEXT*1..2]->()-[:NEXT]->(y)",
        "(x)-[:NEXT]-()-[:NEXT]-(y)",
        "(x)-[:NEXT {w:4}]->(y)",
        "(x)-[:NEXT]->(y:Item)",
        "(x)-[:NEXT]->(y:Other)",
        "(:Item)-[:NEXT]->(y:Other)",
        "(:Item)-[:NEXT]->(y {name:'d'})",
        "(:Item {name:'a'})-[:NEXT*2..2]->(y {name:'d'})",
        "(x)-[:NEXT*]->(x)",
        "(x)-[:NEXT*]-(x)",
    ] {
        let q = |test: &str| {
            format!("MATCH (x:Item), (y:Item) WHERE {test} RETURN x.name, y.name ORDER BY 1, 2")
        };
        assert_eq!(
            run(&db, &q(pattern)),
            run(&db, &q(&format!("EXISTS {{ {pattern} }}"))),
            "{pattern}"
        );
    }
    // A relationship the row holds is that relationship, not any.
    for arrow in ["(x)-[r]->(y)", "(x)-[r]-(y)", "(y)<-[r]-(x)"] {
        assert_eq!(
            one(&db, &format!("MATCH ()-[r:NEXT]->() MATCH (x:Item), (y:Item) WHERE {arrow} AND startNode(r) = x RETURN count(*)")),
            "4",
            "{arrow}"
        );
    }
    // A null end matches nothing; a name with no value matches anything.
    assert!(run(&db, "MATCH (x:Item) OPTIONAL MATCH (x)-[:NEXT]->(y:Other) WITH x, y WHERE (x)-[:NEXT]->(y) RETURN x").is_empty());
    assert_eq!(
        run(
            &db,
            "MATCH (x:Item) WHERE NOT (x)-[:NEXT]->(y) RETURN x.name"
        ),
        [["d"]]
    );
    assert!(fails(
        &db,
        "MATCH (x:Item) WHERE (x)-[:NEXT]->(y)-[:NEXT]->(y) RETURN x"
    )
    .contains("EXISTS"));
}

#[test]
fn a_bracketed_relationship_is_always_a_pattern() {
    let (_d, db) = diamond();
    let m = "MATCH (a:Item)-[r]-(b) ";
    for (q, want) in [
        ("WHERE (a)-[r]-(b) RETURN count(*)", "8"),
        ("WHERE ((a)-[r]-(b)) RETURN count(*)", "8"),
        ("WHERE NOT (a)-[r]-(b) RETURN count(*)", "0"),
        ("WHERE (a) - [r] - (b) RETURN count(*)", "8"),
        ("WHERE (a)-[r]-(b) AND r.w = 4 RETURN count(*)", "2"),
        ("WHERE true = (a)-[r]-(b) RETURN count(*)", "8"),
        ("WITH * WHERE (a)-[r]-(b) RETURN count(*)", "8"),
        ("RETURN DISTINCT (a)-[r]-(b)", "true"),
        ("RETURN DISTINCT [(a)-[r]-(b)]", "[true]"),
        ("RETURN DISTINCT coalesce((a)-[r]-(b), false)", "true"),
        (
            "RETURN DISTINCT CASE WHEN (a)-[r]-(b) THEN 1 ELSE 0 END",
            "1",
        ),
        ("RETURN DISTINCT size([(a)-[r]-(b) | 1])", "1"),
        ("RETURN DISTINCT any(z IN [1] WHERE (a)-[r]-(b))", "true"),
        ("WHERE EXISTS { (a)-[r]-(b) } RETURN count(*)", "8"),
        ("WHERE COUNT { (a)-[r]-(b) } = 1 RETURN count(*)", "8"),
    ] {
        assert_eq!(one(&db, &format!("{m}{q}")), want, "{q}");
    }
    // Numbers in the same shape are not subtracted in silence, and real sums still work.
    assert!(
        fails(&db, "WITH 5 AS a, 2 AS r, 1 AS b RETURN (a)-[r]-(b)").contains("a is not a node")
    );
    assert_eq!(one(&db, "WITH 5 AS a, 2 AS b RETURN (a)-(b)"), "3");
    assert_eq!(one(&db, "WITH 5 AS a, [1,2] AS l RETURN (a)-[1,2][1]"), "3");
}

#[test]
fn skip_and_limit_take_any_constant_expression_and_never_read_the_graph() {
    let (_d, db) = diamond();
    let params = BTreeMap::from([("n".to_string(), Value::Int(2))]);
    let count = |tail: &str| {
        execute(
            &db,
            &format!("UNWIND range(1, 9) AS x RETURN x {tail}"),
            &params,
        )
        .map(|o| o.rows.len())
        .map_err(|e| e.to_string())
    };
    for (tail, want) in [
        ("LIMIT CASE WHEN true THEN 2 ELSE 4 END", 2),
        ("LIMIT CASE $n WHEN 2 THEN 5 END", 5),
        ("LIMIT $n", 2),
        ("LIMIT $n * 2 + 1", 5),
        ("SKIP CASE WHEN $n > 1 THEN $n ELSE 0 END", 7),
        ("ORDER BY x DESC SKIP $n LIMIT $n + 1", 3),
        ("LIMIT toInteger('3')", 3),
        ("LIMIT size([y IN range(1, 5) WHERE y > $n | y])", 3),
        ("LIMIT reduce(s = 0, y IN [1, 1] | s + y)", 2),
        ("LIMIT 0", 0),
    ] {
        assert_eq!(count(tail), Ok(want), "{tail}");
    }
    for tail in ["LIMIT -1", "LIMIT 1.5", "LIMIT null", "SKIP 'a'"] {
        assert!(
            count(tail).unwrap_err().contains("nonnegative integer"),
            "{tail}"
        );
    }
    assert!(count("LIMIT $gone").unwrap_err().contains("gone"));
    for what in ["SKIP", "LIMIT"] {
        for e in [
            "x",
            "count(*)",
            "CASE WHEN (:Item {name:'a'})-[:NEXT]-(:Item) THEN 1 ELSE 2 END",
            "CASE WHEN exists((:Item)-[:NEXT]->()) THEN 1 ELSE 2 END",
            "CASE WHEN EXISTS { (:Item) } THEN 1 ELSE 2 END",
            "COUNT { (:Item) }",
            "size(COLLECT { MATCH (i:Item) RETURN i })",
            "size([(:Item)-[:NEXT]->() | 1])",
            "size([y IN [1] WHERE (:Item)-[:NEXT]->() | y])",
            "length(shortestPath((:Item {name:'a'})-[:NEXT*..3]->(:Item {name:'d'})))",
        ] {
            let error = count(&format!("{what} {e}")).unwrap_err();
            assert!(
                error.contains(&format!("{what} must be row-independent")),
                "{what} {e}: {error}"
            );
        }
    }
    // Nor does a procedure argument.
    assert!(fails(
        &db,
        "CALL algo.WCC({maxNodes: CASE WHEN (:Item)-[:NEXT]->() THEN 9 ELSE 8 END}) YIELD node RETURN node"
    )
    .contains("procedure argument"));
    // In every part of a UNION and inside CALL {}.
    assert_eq!(
        run(&db, "UNWIND range(1,5) AS x RETURN x LIMIT 2 UNION UNWIND range(6,9) AS x RETURN x SKIP 1 LIMIT 1"),
        [["1"], ["2"], ["7"]]
    );
    assert_eq!(
        run(&db, "UNWIND [1,2] AS y CALL { WITH y UNWIND range(1,5) AS x RETURN x SKIP y LIMIT CASE WHEN true THEN 1 END } RETURN y, x".replace("SKIP y", "SKIP 1").as_str()),
        [["1", "2"], ["2", "2"]]
    );
    assert_eq!(
        run(&db, "CALL { MATCH (i:Item) RETURN i.name AS n ORDER BY n LIMIT 2 UNION ALL MATCH (i:Item) RETURN i.name AS n ORDER BY n DESC LIMIT 1 } RETURN n"),
        [["a"], ["b"], ["d"]]
    );
}

#[test]
fn an_aggregate_feeds_a_list_comprehension() {
    let (_d, db) = diamond();
    let m = "MATCH (p:Item) ";
    for (q, want) in [
        (
            "RETURN [x IN collect(p.name) | toUpper(x)]",
            vec!["[A,B,C,D]"],
        ),
        (
            "RETURN p.day AS d, [x IN collect(p.name) | toUpper(x)] AS u ORDER BY d",
            vec!["1|[A,B]", "2|[C,D]"],
        ),
        (
            "RETURN p.day, [x IN collect(p.name) WHERE x > 'a' | x + p.day] AS u, count(*) AS c ORDER BY p.day",
            vec!["1|[b1]|2", "2|[c2,d2]|2"],
        ),
        (
            "WITH p.day AS d, [x IN collect(p) WHERE (x)-[:NEXT]->() | x.name] AS u RETURN d, u ORDER BY d",
            vec!["1|[a,b]", "2|[c]"],
        ),
        (
            "RETURN reduce(s = count(*), x IN collect(p.name) | s + size(x))",
            vec!["8"],
        ),
        ("RETURN reduce(s = '', x IN collect(p.name) | s + x)", vec!["abcd"]),
        (
            "RETURN any(x IN collect(p.name) WHERE x = 'b'), all(x IN collect(p.name) WHERE x = 'b')",
            vec!["true|false"],
        ),
        ("RETURN [p IN collect(p) | p.name]", vec!["[a,b,c,d]"]),
        ("RETURN size([p IN [1, 2] | p]) + count(*)", vec!["6"]),
        (
            "RETURN [x IN collect(p) | [y IN [x.name] | y + '1']][0]",
            vec!["[a1]"],
        ),
        (
            "RETURN p.day, p.day + toString(count(*)) AS c ORDER BY c",
            vec!["1|12", "2|22"],
        ),
        (
            "CALL { WITH p MATCH (p)-[:NEXT]->(b) RETURN [x IN collect(b.name) | toUpper(x)] AS l } RETURN p.name, l ORDER BY 1",
            vec!["a|[B,C]", "b|[C]", "c|[D]", "d|[]"],
        ),
    ] {
        let got: Vec<String> = run(&db, &format!("{m}{q}"))
            .into_iter()
            .map(|r| r.join("|"))
            .collect();
        assert_eq!(got, want, "{q}");
    }
    assert_eq!(
        one(&db, "MATCH (p:Nope) RETURN [x IN collect(p.name) | x]"),
        "[]"
    );
    // What is not a grouping key is an error, never a null in silence.
    for (q, why) in [
        (
            "RETURN [x IN collect(p.name) | x + p.day]",
            "p.day must be a grouping key",
        ),
        (
            "RETURN count(*) + size([q IN [p.name] | q])",
            "p.name must be a grouping key",
        ),
        (
            "RETURN count(*) > 0 AND (p)-[:NEXT]->()",
            "that reads p cannot be used next to an aggregate",
        ),
        ("RETURN p {.name, c: count(*)}", "p must be a grouping key"),
        (
            "RETURN [x IN [1, 2] | x + count(p)]",
            "cannot be used inside the body",
        ),
        (
            "RETURN p.name ORDER BY count(*)",
            "ORDER BY can only use an aggregate",
        ),
    ] {
        let error = fails(&db, &format!("{m}{q}"));
        assert!(error.contains(why), "{q}: {error}");
    }
}

#[test]
fn an_invalid_regular_expression_fails_whether_or_not_a_value_exists() {
    let (_d, db) = items();
    let params = BTreeMap::from([
        ("bad".to_string(), Value::Str("[".into())),
        ("ok".to_string(), Value::Str("a.*".into())),
        ("long".to_string(), Value::Str("a".repeat(5000))),
        ("none".to_string(), Value::Null),
    ]);
    let ask = |q: &str| {
        execute(&db, q, &params)
            .map(|o| table(o.rows))
            .map_err(|e| e.to_string())
    };
    let bad = [
        "MATCH (n:Item) WHERE n.name =~ $bad RETURN n.name",
        "MATCH (n:Item) WHERE n.name =~ '[' RETURN n.name",
        "MATCH (n:Item) WHERE n.name =~ '(' + '?=x)' RETURN n.name",
        "MATCH (n:Item) WHERE n.name =~ $long RETURN n.name",
        "MATCH (n:Item) WHERE n.gone = 1 AND n.name =~ $bad RETURN n.name",
        "MATCH (n:Item) WHERE n.name =~ $ok OR n.name =~ $bad RETURN n.name",
        "MATCH (n:Item) RETURN CASE WHEN n.name = 'zz' THEN n.name =~ $bad ELSE false END",
        "MATCH (n:Item) RETURN count(n.name =~ $bad)",
        "MATCH (n:Item) RETURN [x IN [n.name] WHERE x =~ $bad | x]",
        "MATCH (n:Item) WHERE EXISTS { (n)-[:NEXT]->(m) WHERE m.name =~ $bad } RETURN n.name",
        "MATCH (n:Item) CALL { WITH n MATCH (n)-[:NEXT]->(m) WHERE m.name =~ $bad RETURN m } RETURN n.name",
        "MATCH (n:Item) RETURN string.matchRegEx(n.name, $bad)",
        "MATCH (n:Item) RETURN string.replaceRegEx(n.name, $bad, 'x')",
        "MATCH (n:Item) RETURN string.replaceRegEx(n.name, $long, 'x')",
        "MATCH (n:Nope) WHERE n.name =~ $bad RETURN n.name",
    ];
    let good = [
        "MATCH (n:Item) WHERE n.name =~ $ok RETURN n.name",
        "MATCH (n:Item) WHERE n.name =~ $none RETURN n.name",
        "MATCH (n:Item) WHERE string.matchRegEx(n.name, $none) IS NOT NULL RETURN n.name",
    ];
    let mut before: Option<Vec<_>> = None;
    // No node, then a node without the property, then one with it.
    for create in [
        "RETURN 1",
        "CREATE (:Item {entity_id:'x'})",
        "CREATE (:Item {entity_id:'y', name:'abc'})",
    ] {
        run(&db, create);
        let errors: Vec<_> = bad
            .iter()
            .map(|q| match ask(q) {
                Err(e) if e.contains("regular expression") => e,
                other => panic!("{create}: {q}: {other:?}"),
            })
            .collect();
        assert_eq!(*before.get_or_insert(errors.clone()), errors);
        for q in good {
            ask(q).unwrap_or_else(|e| panic!("{create}: {q}: {e}"));
        }
    }
    assert_eq!(ask(good[0]).unwrap(), [["abc"]]);
    // A pattern taken from the row is judged for every row, also one without a text.
    for left in ["null", "1", "'a'"] {
        for q in ["L =~ re", "string.matchRegEx(null, re)"] {
            let q = format!("UNWIND ['a', '['] AS re RETURN {}", q.replace('L', left));
            assert!(ask(&q).unwrap_err().contains("regular expression"), "{q}");
        }
    }
}

/// Whether a text anywhere in `out`, entities themselves left out, holds `needle`.
fn text_holds(out: &Out, needle: &str) -> bool {
    fn value(v: &Value, needle: &str) -> bool {
        match v {
            Value::Str(s) => s.contains(needle),
            Value::List(items) => items.iter().any(|v| value(v, needle)),
            Value::Map(map) => map.values().any(|v| value(v, needle)),
            _ => false,
        }
    }
    match out {
        Out::Value(v) => value(v, needle),
        Out::List(items) => items.iter().any(|v| text_holds(v, needle)),
        Out::Map(map) => map.values().any(|v| text_holds(v, needle)),
        _ => false,
    }
}

#[test]
fn no_function_or_operator_writes_an_entity_as_text_or_shows_a_reserved_name() {
    let (_d, db) = items();
    run(
        &db,
        "CREATE (:Item {entity_id:'a', name:'marker'}), (:Item {entity_id:'b', name:'marker'})",
    );
    run(&db, "MATCH (a:Item {entity_id:'a'}), (b:Item {entity_id:'b'}) CREATE (a)-[:NEXT {at:'marker', acl_sources:['t.hush']}]->(b)");
    for id in ["a", "b"] {
        run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{id}',allow:['hush'],deny:['hush2'],connectorIds:['hush3'],sources:['t.hush']}}) YIELD updated RETURN updated"));
    }
    let reader = ReadVisibility {
        principals: vec!["hush".into()],
        ..Default::default()
    };
    let ask = |q: &str, governed: bool| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        if governed {
            tx = tx.with_read_visibility(reader.clone()).unwrap();
        }
        tx.run(q, &BTreeMap::new())
    };
    let functions: Vec<String> = run(&db, "CALL dbms.functions() YIELD name RETURN name")
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect();
    assert!(functions.len() > 100);
    let mut calls = vec![];
    for entity in ["a", "r", "p", "[a]", "[r]", "[p]", "{k: a}", "{k: [r]}"] {
        for f in &functions {
            calls.push(format!("{f}({entity})"));
            for other in ["'x'", "1", "['x']"] {
                calls.push(format!("{f}({entity}, {other})"));
                calls.push(format!("{f}({other}, {entity})"));
                calls.push(format!("{f}({entity}, {other}, {other})"));
                calls.push(format!("{f}({other}, {entity}, {other})"));
                calls.push(format!("{f}({other}, {other}, {entity})"));
            }
        }
        for op in [
            "||",
            "+",
            "=~",
            "STARTS WITH",
            "CONTAINS",
            "=",
            "<",
            "IN",
            "-",
            "*",
        ] {
            calls.push(format!("{entity} {op} 'x'"));
            calls.push(format!("'x' {op} {entity}"));
            calls.push(format!("[{entity}] {op} ['x']"));
        }
    }
    let mut answered = BTreeMap::new();
    for call in &calls {
        for governed in [false, true] {
            let q = format!("MATCH p = (a:Item)-[r:NEXT]->() RETURN {call} AS x");
            match ask(&q, governed) {
                Ok(o) => {
                    let x = &o.rows[0][0];
                    let all = format!("{x:?}").to_lowercase();
                    assert!(
                        !all.contains("acl_") && !all.contains("hush"),
                        "{call}: {all}"
                    );
                    if !call.starts_with("properties(") {
                        assert!(!text_holds(x, "marker"), "{call}: {x:?}");
                    }
                    *answered
                        .entry(call.split('(').next().unwrap().to_string())
                        .or_insert(0) += 1;
                }
                Err(e) => {
                    let e = e.to_string().to_lowercase();
                    assert!(!e.contains("marker") && !e.contains("hush"), "{call}: {e}");
                }
            }
        }
    }
    // The calls are real ones: these take an entity or a list of them.
    for f in [
        "keys",
        "properties",
        "id",
        "coalesce",
        "tostringlist",
        "head",
    ] {
        assert!(answered.contains_key(f), "{f}");
    }
    for e in [
        "a",
        "r",
        "p",
        "a {.*, .acl_allow, .ACL_Allow}",
        "a['ACL_Allow']",
        "a.Acl_Allow",
        "r.ACL_SOURCES",
        "r['acl_sources']",
        "toJSON(properties(a))",
        "toJSON(properties(r))",
        "toJSON(a {.*})",
        "[k IN keys(r) | k]",
        "[k IN keys(a) | a[k]]",
        "nodes(p)",
        "relationships(p)",
        "collect(a {.*})",
    ] {
        for governed in [false, true] {
            let q = format!("MATCH p = (a:Item)-[r:NEXT]->() RETURN {e} AS x");
            let out = ask(&q, governed).unwrap_or_else(|x| panic!("{e}: {x}"));
            let mut shown = format!("{:?}", out.rows).to_lowercase();
            if e.contains(".acl_allow,") {
                // A name the query itself asks for comes back with no value, as any other.
                shown = shown.replace("\"acl_allow\": null", "");
            }
            assert!(
                !shown.contains("acl_") && !shown.contains("hush"),
                "{e}: {shown}"
            );
        }
    }
    // No spelling of a reserved name can be written as an ordinary property.
    for q in [
        "CREATE (:Item {entity_id:'c', ACL_Allow:'x'})",
        "MATCH (a:Item) SET a.Acl_Note = 'x'",
        "MATCH (a:Item) SET a += {aCL_note: 'x'}",
        "MATCH ()-[r:NEXT]->() SET r.ACL_Note = 'x'",
    ] {
        assert!(fails(&db, q).contains("reserved"), "{q}");
    }
}

/// Names a client writes in its own code: changing one breaks it.
#[test]
fn names_a_client_depends_on_stay_the_same() {
    let (_d, db) = diamond();
    let a = "MATCH (a:Item {name:'a'}), (d:Item {name:'d'}) ";
    for (q, want) in [
        // Path searches say relTypes; whole-graph algorithms say relationshipTypes.
        ("CALL algo.SPpaths({sourceNode:a, targetNode:d, relTypes:['NEXT'], maxLen:4, pathCount:1}) YIELD path, pathWeight, pathCost RETURN length(path), pathWeight", "2|2"),
        ("CALL algo.SSpaths({sourceNode:a, relTypes:['NEXT'], maxLen:1, pathCount:9}) YIELD path, pathWeight, pathCost RETURN count(path)", "2"),
        ("CALL algo.maxFlow({sourceNodes:[a], targetNodes:[d], relationshipTypes:['NEXT'], capacityProperty:'w'}) YIELD nodes, edges, edgeFlows, maxFlow RETURN maxFlow", "3"),
        ("CALL algo.WCC({nodeLabels:['Item'], relationshipTypes:['NEXT']}) YIELD node, componentId RETURN count(node), count(DISTINCT componentId)", "4|1"),
        ("CALL algo.labelPropagation({nodeLabels:['Item'], relationshipTypes:['NEXT'], maxIterations:3}) YIELD node, communityId RETURN count(node)", "4"),
        ("CALL algo.betweenness({nodeLabels:['Item'], relationshipTypes:['NEXT'], samplingSize:9, samplingSeed:1}) YIELD node, score RETURN count(score)", "4"),
        ("CALL algo.HarmonicCentrality({nodeLabels:['Item'], relationshipTypes:['NEXT']}) YIELD node, score, reachable RETURN max(reachable)", "3"),
        ("CALL algo.MSF({nodeLabels:['Item'], relationshipTypes:['NEXT'], weightAttribute:'w', objective:'minimize'}) YIELD edges, nodes RETURN size(edges), size(nodes)", "3|4"),
        // Positional: algo.pageRank(label, type) and algo.BFS(node, depth, type).
        ("CALL algo.pageRank('Item', 'NEXT') YIELD node, score RETURN count(node)", "4"),
        ("CALL algo.pageRank(null, null) YIELD node, score RETURN count(node)", "5"),
        ("CALL algo.BFS(a, 1, 'NEXT') YIELD nodes, edges RETURN size(nodes), size(edges)", "2|2"),
        ("CALL algo.BFS(a, 0, 'NEXT') YIELD nodes, edges RETURN size(nodes)", "3"),
        ("CALL algo.BFS(a, -1, 'NEXT') YIELD nodes, edges RETURN size(nodes)", "3"),
        // CALL ... YIELD after a MATCH also takes WHERE and an alias.
        ("CALL algo.WCC() YIELD node AS n WHERE n.name = a.name RETURN n.name, d.name", "a|d"),
    ] {
        let got = names(run(&db, &format!("{a}{q}")));
        assert_eq!(got, [want], "{q}");
    }
    for (q, wrong) in [
        ("CALL algo.SPpaths({sourceNode:a, targetNode:d, relationshipTypes:['NEXT']}) YIELD path RETURN path", "relationshipTypes"),
        ("CALL algo.WCC({relTypes:['NEXT']}) YIELD node RETURN node", "relTypes"),
    ] {
        let error = fails(&db, &format!("{a}{q}"));
        assert!(error.contains("unknown option") && error.contains(wrong), "{error}");
    }
    let out = execute(
        &db,
        "CALL dbms.components() YIELD name, versions, edition RETURN name, versions, edition",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(out.fields, ["name", "versions", "edition"]);
    assert_eq!(
        table(out.rows),
        [
            [
                "Brainwire".to_string(),
                format!("[{}]", env!("CARGO_PKG_VERSION")),
                "community".to_string()
            ],
            [
                "Read visibility".to_string(),
                "[denied_tables,property_scope]".to_string(),
                "community".to_string()
            ]
        ]
    );
}

#[test]
fn the_deadline_holds_through_union_call_and_algorithms() {
    use brainwire_cypher::{execute_with_limits, ExecError, ExecutionLimits};
    use std::time::{Duration, Instant};
    let (_d, db) = items();
    run(
        &db,
        "UNWIND range(1, 150) AS i CREATE (:Item {entity_id: toString(i), name: toString(i)})",
    );
    run(
        &db,
        "MATCH (a:Item), (b:Item) WHERE a <> b CREATE (a)-[:NEXT {w: 1}]->(b)",
    );
    let slow = "UNWIND range(1, 100000) AS x UNWIND range(1, 100000) AS y";
    let pair = "MATCH (a:Item {entity_id:'1'}), (b:Item {entity_id:'2'})";
    let queries = [
        format!("RETURN 1 AS n UNION {slow} RETURN count(*) AS n"),
        format!("{slow} RETURN count(*) AS n UNION ALL RETURN 1 AS n"),
        format!("CALL {{ {slow} RETURN count(*) AS n }} RETURN n"),
        format!("UNWIND [1, 2] AS i CALL {{ WITH i {slow} WITH i, x WHERE x < 0 RETURN x }} RETURN x"),
        format!("CALL {{ RETURN 1 AS n UNION {slow} RETURN count(*) AS n }} RETURN n"),
        format!("RETURN COUNT {{ {slow} RETURN x }} AS n"),
        "MATCH (a:Item)-[:NEXT*4..4]->(b) RETURN count(*)".into(),
        "MATCH (a:Item), (b:Item) WHERE (a)-[:NEXT*5..5]->(b:Other) RETURN count(*)".into(),
        // Each algorithm is called for ever, so only the deadline can end the query.
        format!("{slow} CALL algo.WCC() YIELD node RETURN count(*)"),
        format!("{slow} CALL algo.pageRank(null, null) YIELD node RETURN count(*)"),
        format!("{slow} CALL algo.labelPropagation() YIELD node RETURN count(*)"),
        format!("{slow} CALL algo.betweenness() YIELD node RETURN count(*)"),
        format!("{slow} CALL algo.HarmonicCentrality() YIELD node RETURN count(*)"),
        format!("{slow} CALL algo.MSF() YIELD nodes RETURN count(*)"),
        format!("{pair} {slow} CALL algo.BFS(a, -1, null) YIELD nodes RETURN count(*)"),
        format!("{pair} {slow} CALL algo.maxFlow({{sourceNodes:[a], targetNodes:[b], relationshipTypes:['NEXT'], capacityProperty:'w'}}) YIELD maxFlow RETURN count(*)"),
        // These never end by themselves on a dense graph.
        format!("{pair} CALL algo.SPpaths({{sourceNode:a, targetNode:b, pathCount:1000000}}) YIELD path RETURN count(*)"),
        format!("{pair} CALL algo.SSpaths({{sourceNode:a, pathCount:1000000}}) YIELD path RETURN count(*)"),
    ];
    for q in queries {
        let started = Instant::now();
        let result = execute_with_limits(
            &db,
            &q,
            &BTreeMap::new(),
            ExecutionLimits {
                memory_bytes: 1 << 30,
                timeout: Some(Duration::from_millis(150)),
            },
        );
        assert!(
            matches!(result, Err(ExecError::TimedOut)),
            "{q}: {result:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{q}: {:?}",
            started.elapsed()
        );
    }
}

/// Each level used to hold its middle operand twice, so the tree doubled per level.
#[test]
fn nested_chained_comparisons_stay_small() {
    std::thread::Builder::new()
        .stack_size(64 << 20) // the server's query stack
        .spawn(nested_chains)
        .unwrap()
        .join()
        .unwrap();
}

fn nested_chains() {
    use brainwire_cypher::{execute_with_limits, parse, ExecutionLimits};
    let (_d, db) = items();
    let nested = |levels: usize, open: &str, close: &str| {
        format!("{}0{}", open.repeat(levels), close.repeat(levels))
    };
    let deepest = |open: &str, close: &str| {
        (1..100)
            .rev()
            .find(|n| parse(&format!("RETURN {} AS x", nested(*n, open, close))).is_ok())
            .expect("some nesting parses")
    };
    for (open, close) in [
        ("0 = (", ") = 0"),
        ("0 < abs(", ") < 9"),
        ("0 = [", "][0] = 0"),
        ("0 = CASE ", " WHEN 0 THEN 0 ELSE 1 END = 0"),
        ("0 = {k: ", "}.k = 0"),
        ("0 IN [0, ", "] IN [true]"),
        ("[x IN [", "] | x][0]"),
        ("reduce(a = 0, x IN [", "] | a + x)"),
        ("COUNT { UNWIND [", "] AS x RETURN x }"),
        ("COLLECT { RETURN ", " AS x }[0]"),
        ("sum(", ")"),
        ("1 + sum(1) + COUNT { UNWIND [", "] AS x RETURN x }"),
    ] {
        let levels = deepest(open, close);
        assert!(levels >= 8, "{open}: {levels}");
        let started = std::time::Instant::now();
        let q = format!("RETURN {} AS x", nested(levels, open, close));
        // The printed tree grows with the text, not with its square or a power of it.
        let size = format!("{:?}", parse(&q).unwrap()).len();
        assert!(size < 400 * q.len(), "{open}: {size} for {}", q.len());
        let limits = ExecutionLimits {
            memory_bytes: 1 << 20,
            timeout: Some(std::time::Duration::from_secs(5)),
        };
        let _ = execute_with_limits(&db, &q, &BTreeMap::new(), limits);
        // Planning and evaluation do not double per level either.
        let took = started.elapsed();
        assert!(took.as_secs() < 5, "{open} {levels}: {took:?}");
    }
    assert_eq!(
        names(run(
            &db,
            "RETURN 0 = (0 = (0) = 0) = 0, 1 < COUNT { (:Item) } < 9"
        ))
        .len(),
        1
    );
}

#[test]
fn a_chained_range_still_uses_its_index() {
    use brainwire_cypher::parse;
    let parsed = |q: &str| {
        let q = format!("MATCH (n:Item) WHERE {q} RETURN n");
        format!("{:?}", parse(&q).unwrap().clauses[0])
    };
    assert_eq!(
        parsed("1 < n.name <= $p < 9"),
        parsed("1 < n.name AND n.name <= $p AND $p < 9")
    );
}

/// Unnamed nodes with label alternatives had one hidden name per clause, so two clauses joined.
#[test]
fn unnamed_label_alternatives_are_separate_nodes() {
    let (_d, db) = items();
    run(&db, "CREATE (:Item {entity_id:'a', name:'a'}), (:Item {entity_id:'b', name:'b'}), (:Item {entity_id:'x', name:'x'}), (:Other {entity_id:'o'})");
    run(
        &db,
        "MATCH (a:Item), (x:Item {name:'x'}) WHERE a.name IN ['a','b'] CREATE (a)-[:NEXT]->(x)",
    );
    for (q, named) in [
        ("MATCH (:Item|Other)-->(x:Item) MATCH (:Item|Other)-->(y:Item) RETURN x.name, y.name",
         "MATCH (a:Item|Other)-->(x:Item) MATCH (b:Item|Other)-->(y:Item) RETURN x.name, y.name"),
        ("MATCH (:Item|Other)-->(x:Item) RETURN x.name, COUNT { MATCH (:Item|Other)-->(x) }",
         "MATCH (a:Item|Other)-->(x:Item) RETURN x.name, COUNT { MATCH (b:Item|Other)-->(x) }"),
        ("MATCH (:Item|Other)-->(x:Item) CALL { MATCH (:Item|Other) RETURN count(*) AS n } RETURN x.name, n",
         "MATCH (a:Item|Other)-->(x:Item) CALL { MATCH (b:Item|Other) RETURN count(*) AS n } RETURN x.name, n"),
        ("MATCH (:Item|Other), (:Item|Other) RETURN count(*)",
         "MATCH (a:Item|Other), (b:Item|Other) RETURN count(*)"),
    ] {
        let got = names(run(&db, q));
        assert!(!got.is_empty());
        assert_eq!(got, names(run(&db, named)), "{q}");
    }
    assert_eq!(
        run(
            &db,
            "MATCH (:Item|Other)-->(x) MATCH (:Item|Other)-->(y) RETURN x.name"
        )
        .len(),
        4
    );
    // A subquery inside the property map keeps the outer node's own alternatives.
    assert_eq!(
        names(run(
            &db,
            "MATCH (n:Item|Other {name: ['a','b','x','o'][COUNT { (m:Other) } - 1]}) RETURN n.name"
        )),
        ["a"]
    );
}

/// Work that grows with the product of two arguments, or with the number of paths, is either
/// linear now or stops at the deadline.
#[test]
fn large_arguments_to_new_functions_stay_fast() {
    let (_d, db) = items();
    for (q, want) in [
        ("WITH range(1, 60000) AS a RETURN size(list.insertListElements(a, range(30001, 90000), 0, false))", "90000"),
        ("WITH range(1, 60000) AS a, reduce(s = 'x', i IN range(1, 17) | s || s) AS t RETURN size(btrim(t, string.join(toStringList(a)) || 'x'))", "0"),
        ("RETURN list.insertListElements([1, 'a', null], [1.0, 'a', 2, 2, null, null, [null], [null]], 3, false)", "[1,a,null,2,null,null,[null],[null]]"),
        ("RETURN list.insert([1, 2], 0, 2, false)", "[1,2]"),
    ] {
        let started = std::time::Instant::now();
        let got = names(run(&db, q));
        assert_eq!(got, [want], "{q}");
        assert!(started.elapsed().as_secs() < 5, "{q}: {:?}", started.elapsed());
    }
}

/// One path is a plain shortest path, and an unreachable target ends the search at once: this
/// graph has 4^12 simple paths of the lightest weight.
#[test]
fn one_shortest_path_does_not_try_every_path() {
    let (_d, db) = items();
    run(&db, "UNWIND range(0, 12) AS l UNWIND range(0, 3) AS i CREATE (:Item {entity_id: toString(l) + '-' + toString(i), name: toString(l)})");
    run(&db, "CREATE (:Item {entity_id: 'alone', name: 'alone'})");
    run(&db, "MATCH (a:Item), (b:Item) WHERE a.name <> 'alone' AND b.name <> 'alone' AND toInteger(b.name) = toInteger(a.name) + 1 CREATE (a)-[:NEXT {w: 1}]->(b)");
    let ends = "MATCH (a:Item {entity_id:'0-0'}), (z:Item {entity_id:'12-3'}), (n:Item {entity_id:'alone'})";
    let started = std::time::Instant::now();
    for (options, want) in [
        ("targetNode:z", "12|12|12"),
        ("targetNode:z, weightProp:'w'", "12|12|0"),
        (
            "targetNode:z, weightProp:'w', costProp:'w', pathCount:1",
            "12|12|12",
        ),
        ("targetNode:z, maxLen:12", "12|12|12"),
        ("targetNode:z, relDirection:'both'", "12|12|12"),
    ] {
        let q = format!("{ends} CALL algo.SPpaths({{sourceNode:a, {options}}}) YIELD path, pathWeight, pathCost RETURN length(path), pathWeight, pathCost");
        assert_eq!(names(run(&db, &q)), [want], "{options}");
    }
    for options in [
        "targetNode:n",
        "targetNode:n, pathCount:0",
        "targetNode:n, weightProp:'w', pathCount:5",
        "targetNode:n, weightProp:'w', maxLen:40",
        "targetNode:z, maxLen:11",
        "targetNode:a",
    ] {
        let q =
            format!("{ends} CALL algo.SPpaths({{sourceNode:a, {options}}}) YIELD path RETURN path");
        assert!(run(&db, &q).is_empty(), "{options}");
    }
    assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
}

/// New constructs against the older query that means the same, on small random graphs (self
/// loops, parallel relationships, unconnected nodes), as an unrestricted and as a restricted
/// reader. The seed is fixed: a failure prints the graph's number.
#[test]
fn new_constructs_agree_with_older_ones_on_random_graphs() {
    let pairs = [
        ("MATCH (a:Item) WHERE EXISTS { (a)-[:NEXT]->(b) WHERE b.name > 'c' } RETURN a.entity_id",
         "MATCH (a:Item)-[:NEXT]->(b) WHERE b.name > 'c' RETURN DISTINCT a.entity_id"),
        ("MATCH (a:Item) WHERE NOT EXISTS { (a)<-[:NEXT]-() } RETURN a.entity_id",
         "MATCH (a:Item) OPTIONAL MATCH (a)<-[r:NEXT]-() WITH a, count(r) AS n WHERE n = 0 RETURN a.entity_id"),
        ("MATCH (a:Item), (b:Item) WHERE (a)-[:NEXT]-(b) RETURN a.entity_id, b.entity_id",
         "MATCH (a:Item)-[:NEXT]-(b:Item) RETURN DISTINCT a.entity_id, b.entity_id"),
        ("MATCH (a:Item), (b:Item) WHERE (a)-[:NEXT*2..3]-(b) RETURN a.entity_id, b.entity_id",
         "MATCH (a:Item)-[:NEXT*2..3]-(b:Item) RETURN DISTINCT a.entity_id, b.entity_id"),
        ("MATCH (a:Item) WHERE (a)-[:NEXT]-()-[:NEXT*1..3]->()-[:NEXT]-(:Item {name:'c'}) RETURN a.entity_id",
         "MATCH (a:Item)-[:NEXT]-()-[:NEXT*1..3]->()-[:NEXT]-(:Item {name:'c'}) RETURN DISTINCT a.entity_id"),
        ("MATCH (a:Item) WHERE (a)-[:NEXT*2..]-(:Item {name:'b'})-[:NEXT]->() RETURN a.entity_id",
         "MATCH (a:Item)-[:NEXT*2..]-(:Item {name:'b'})-[:NEXT]->() RETURN DISTINCT a.entity_id"),
        ("MATCH (a:Item), (b:Item) WHERE EXISTS { (a)-[:NEXT*0..2]->()-[:NEXT*2..3]-(b) } RETURN a.entity_id, b.entity_id",
         "MATCH (a:Item)-[:NEXT*0..2]->()-[:NEXT*2..3]-(b:Item) RETURN DISTINCT a.entity_id, b.entity_id"),
        ("MATCH ()-[r:NEXT]->() MATCH (q)-[r]-(a)-[z]-(w) RETURN q.entity_id, a.entity_id, w.entity_id",
         "MATCH (q)-[r:NEXT]-(a)-[z]-(w) RETURN q.entity_id, a.entity_id, w.entity_id"),
        ("MATCH ()-[r:NEXT]->() RETURN r.w, COUNT { (q)-[z]-(a)-[r]-(w) }, EXISTS { MATCH (q)-[r]-(a)-[z]-(w) }",
         "MATCH (s)-[r:NEXT]->(t) OPTIONAL MATCH (x)-[z]-(y) WHERE (x = s OR x = t) AND z <> r WITH r, s, t, count(z) AS n RETURN r.w, n, n > 0"),
        ("MATCH (a:Item) WHERE (a)-[:NEXT]->()-[:NEXT]->(a) RETURN a.entity_id",
         "MATCH (a:Item)-[:NEXT]->()-[:NEXT]->(a) RETURN DISTINCT a.entity_id"),
        ("MATCH (a:Item) RETURN a.entity_id, COUNT { (a)-[:NEXT]->() }",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[r:NEXT]->() RETURN a.entity_id, count(r)"),
        ("MATCH (a:Item) RETURN a.entity_id, COUNT { (a)-[:NEXT]->()-[:NEXT]->(c) WHERE c <> a }",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT]->()-[r:NEXT]->(c) WHERE c <> a RETURN a.entity_id, count(r)"),
        ("MATCH (a:Item) RETURN a.entity_id, outDegree(a), inDegree(a, 'NEXT')",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[r:NEXT]->() WITH a, count(r) AS o OPTIONAL MATCH (a)<-[s:NEXT]-() RETURN a.entity_id, o, count(s)"),
        ("MATCH (a:Item) RETURN a.entity_id, size([(a)-[:NEXT*1..3]->(b) | b])",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT*1..3]->(b) RETURN a.entity_id, count(b)"),
        ("MATCH (a:Item) RETURN a.entity_id, list.sort([(a)-[:NEXT]->(b) WHERE b.name <> 'd' | b.name])",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT]->(b) WHERE b.name <> 'd' WITH a, b.name AS n ORDER BY n RETURN a.entity_id, collect(n)"),
        ("MATCH (a:Item) RETURN a.entity_id, COLLECT { MATCH (a)-[:NEXT]->(b) RETURN b.name ORDER BY b.name }",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT]->(b) WITH a, b.name AS n ORDER BY n RETURN a.entity_id, collect(n)"),
        ("MATCH (a:Item) CALL { WITH a MATCH (a)-[:NEXT]->(b) RETURN max(b.name) AS m } RETURN a.entity_id, m",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT]->(b) RETURN a.entity_id, max(b.name)"),
        ("MATCH p = shortestPath((a:Item)-[:NEXT*..5]->(b:Item)) WHERE a <> b RETURN a.entity_id, b.entity_id, length(p)",
         "MATCH (a:Item)-[r:NEXT*1..5]->(b:Item) WHERE a <> b RETURN a.entity_id, b.entity_id, min(size(r))"),
        ("MATCH (a:Item), (b:Item) WHERE a <> b CALL algo.SPpaths({sourceNode:a, targetNode:b}) YIELD pathWeight RETURN a.entity_id, b.entity_id, pathWeight",
         "MATCH (a:Item)-[r:NEXT*1..5]->(b:Item) WHERE a <> b RETURN a.entity_id, b.entity_id, min(size(r))"),
        ("MATCH (a:Item), (b:Item) WHERE a <> b CALL algo.SPpaths({sourceNode:a, targetNode:b, weightProp:'w'}) YIELD path, pathWeight RETURN a.entity_id, b.entity_id, pathWeight, reduce(s = 0, r IN relationships(path) | s + r.w)",
         "MATCH (a:Item)-[r:NEXT*1..5]->(b:Item) WHERE a <> b WITH a, b, min(reduce(s = 0, x IN r | s + x.w)) AS m RETURN a.entity_id, b.entity_id, m, m"),
        ("MATCH (a:Item), (b:Item) WHERE a <> b CALL algo.SPpaths({sourceNode:a, targetNode:b, relDirection:'both', pathCount:0}) YIELD path RETURN a.entity_id, b.entity_id, count(path)",
         "MATCH p = allShortestPaths((a:Item)-[:NEXT*..5]-(b:Item)) WHERE a <> b RETURN a.entity_id, b.entity_id, count(p)"),
        ("MATCH (a:Item) CALL algo.BFS(a, 2, 'NEXT') YIELD nodes UNWIND nodes AS b RETURN a.entity_id, b.entity_id",
         "MATCH (a:Item)-[:NEXT*1..2]->(b) WHERE a <> b RETURN DISTINCT a.entity_id, b.entity_id"),
        ("CALL algo.WCC({nodeLabels:['Item']}) YIELD node, componentId WITH componentId, collect(node.entity_id) AS l UNWIND l AS e RETURN e, reduce(m = e, x IN l | CASE WHEN x < m THEN x ELSE m END)",
         "MATCH (a:Item) OPTIONAL MATCH (a)-[:NEXT*1..5]-(b) WITH a.entity_id AS e, min(b.entity_id) AS m RETURN e, CASE WHEN m < e THEN m ELSE e END"),
        ("MATCH (a:Item|Other) WHERE 'a' < a.name <= 'd' RETURN a.entity_id",
         "MATCH (a:Item) WHERE a.name > 'a' AND a.name <= 'd' RETURN a.entity_id UNION MATCH (a:Other) WHERE a.name > 'a' AND a.name <= 'd' RETURN a.entity_id"),
        ("MATCH (:Item|Other)-[:NEXT]->(b:Item) RETURN b.entity_id",
         "MATCH ()-[:NEXT]->(b:Item) RETURN b.entity_id"),
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut random = |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 32) % n
    };
    let restricted = ReadVisibility {
        principals: vec!["carla".into()],
        table_scope: Some(TableScope {
            names: vec!["secret.links".into()],
            allow: false,
        }),
        ..Default::default()
    };
    let (mut rows, mut fewer) = (0, 0);
    for graph in 0..30 {
        let (_d, db) = items();
        for i in 0..6 {
            let name = ["a", "b", "c", "d"][random(4) as usize];
            run(
                &db,
                &format!("CREATE (:Item {{entity_id:'{i}', name:'{name}'}})"),
            );
            let (allow, deny) = match random(5) {
                0 => ("other", ""),
                1 => ("carla", "'carla'"),
                _ => ("carla", ""),
            };
            run(&db, &format!("CALL db.setNodeAcl({{label:'Item',entityId:'{i}',allow:['{allow}'],deny:[{deny}],connectorIds:['c1'],sources:['pub.items']}}) YIELD updated RETURN updated"));
        }
        run(&db, "CREATE (:Other {entity_id:'o', name:'b'})");
        for _ in 0..random(9) + 2 {
            let (a, b, w) = (random(6), random(6), random(4));
            let source = if random(4) == 0 { "secret" } else { "pub" };
            run(&db, &format!("MATCH (a:Item {{entity_id:'{a}'}}), (b:Item {{entity_id:'{b}'}}) CREATE (a)-[:NEXT {{w:{w}, acl_sources:['{source}.links']}}]->(b)"));
        }
        for (new, old) in pairs {
            let open = |q: &str| names(run(&db, q));
            let closed = |q: &str| {
                names(read_with(&db, &restricted, q).unwrap_or_else(|e| panic!("{q}: {e}")))
            };
            let (all, some) = (open(new), closed(new));
            assert_eq!(all, open(old), "graph {graph}, everything\n{new}\n{old}");
            assert_eq!(some, closed(old), "graph {graph}, restricted\n{new}\n{old}");
            rows += all.len();
            fewer += usize::from(some != all);
        }
    }
    // The graphs are neither empty nor all visible.
    assert!(rows > 2000 && fewer > 200, "{rows} {fewer}");
}

#[test]
fn different_temporal_types_are_never_equal_and_have_no_order() {
    let (_d, db) = items();
    let q = "WITH date('2026-01-10') AS d RETURN d = duration('P1D'), d = localdatetime('2026-01-10T00:00:00'), d <> localtime('10:00'), d < localdatetime('2026-01-11T00:00:00'), d = null";
    assert_eq!(names(run(&db, q)), ["false|false|true|null|null"]);
}

/// Every node reaches every other, and none reaches the end the pattern asks for: a walk that
/// tried each way in turn would need millions of years.
#[test]
fn a_pattern_with_no_match_in_a_dense_part_ends_at_once() {
    use brainwire_cypher::{execute_with_limits, ExecutionLimits};
    let (_d, db) = items();
    run(
        &db,
        "UNWIND range(1, 15) AS i CREATE (:Item {entity_id: toString(i), name: 'n'})",
    );
    run(
        &db,
        "MATCH (a:Item), (b:Item) WHERE a <> b CREATE (a)-[:NEXT]->(b)",
    );
    let steps = "-[:NEXT]->()".repeat(12);
    for pattern in [
        format!("(a){steps}-[:NEXT]->(:Other)"),
        "(a)-[:NEXT*..12]->()-[:NEXT]->(:Other)".into(),
        "(a)-[:NEXT*]->()-[:NEXT]->(:Item {name: 'x'})".into(),
        "(a)-[:NEXT*3..12]-(:Other)".into(),
        "(a)-[:NEXT*3..]-()-[:NEXT]->(:Other)".into(),
    ] {
        for test in [pattern.clone(), format!("EXISTS {{ {pattern} }}")] {
            let limits = ExecutionLimits {
                memory_bytes: 1 << 20,
                timeout: Some(std::time::Duration::from_secs(20)),
            };
            let q = format!("MATCH (a:Item) WHERE {test} RETURN a.name");
            let out = execute_with_limits(&db, &q, &BTreeMap::new(), limits)
                .unwrap_or_else(|e| panic!("{q}: {e}"));
            assert!(out.rows.is_empty(), "{q}");
        }
    }
}

#[test]
fn a_type_named_twice_counts_once_in_a_degree() {
    let (_d, db) = diamond();
    let q = "MATCH (a:Item {name:'a'}) RETURN outDegree(a, 'NEXT', 'NEXT'), outDegree(a, 'NEXT'), inDegree(a, 'NEXT', 'NEXT')";
    assert_eq!(names(run(&db, q)), ["2|2|0"]);
}

/// A relationship from an earlier clause is one of the pattern's: no other part of it may be
/// the same one, and the properties the pattern asks for are checked.
#[test]
fn a_bound_relationship_is_not_used_twice() {
    let (_d, db) = items();
    run(&db, "CREATE (a:Item {entity_id:'a', name:'a'})-[:NEXT {w:1}]->(b:Item {entity_id:'b', name:'b'}), (b)-[:NEXT {w:2}]->(:Item {entity_id:'c', name:'c'})");
    let start = "MATCH (:Item {name:'a'})-[r]->(:Item {name:'b'}) ";
    for (q, want) in [
        ("MATCH (q)-[r]-(a)-[z]-(w) RETURN q.name, a.name, w.name", vec!["a|b|c"]),
        ("MATCH (w)-[z]-(a)-[r]-(q) RETURN q.name, a.name, w.name", vec!["a|b|c"]),
        ("MATCH (q)-[r]-(a), (a)-[z]-(w) RETURN q.name, a.name, w.name", vec!["a|b|c"]),
        ("RETURN COUNT { (q)-[r]-(a)-[z]-(w) }, EXISTS { (:Item {name:'b'})-[r]-(:Item {name:'a'})-[z]-(w) }", vec!["1|false"]),
        ("MATCH (x)-[r {w: 1}]->(y) RETURN x.name", vec!["a"]),
        ("MATCH (x)-[r {w: 2}]->(y) RETURN x.name", vec![]),
    ] {
        assert_eq!(names(run(&db, &format!("{start}{q}"))), want, "{q}");
    }
}

/// A name with no value in one predicate matches anything there, and only there.
#[test]
fn a_name_is_free_only_in_the_predicate_that_has_no_value_for_it() {
    let (_d, db) = diamond();
    for (predicate, exists) in [
        ("NOT (x)<--()", "NOT EXISTS { (x)<--() }"),
        ("(x)<--()", "EXISTS { (x)<--() }"),
    ] {
        let q = |test: &str| {
            format!("MATCH (a:Item) WHERE NOT (a)-[:NEXT]->(x) WITH a OPTIONAL MATCH (a)-[:NEXT]->(x:Other) WITH a, x WHERE {test} RETURN a.name")
        };
        assert_eq!(
            names(run(&db, &q(predicate))),
            names(run(&db, &q(exists))),
            "{predicate}"
        );
    }
    let q = "MATCH (a:Item) WHERE NOT (a)-[:NEXT]->(x) WITH a OPTIONAL MATCH (a)-[:NEXT]->(x:Other) WITH a, x WHERE NOT (x)<--() RETURN a.name";
    assert!(!run(&db, q).is_empty());
    // A value the row held under this name before `WITH` dropped it is not one either.
    for test in ["(a)-[:NEXT]->(x)", "EXISTS { (a)-[:NEXT]->(x) }"] {
        let q = format!(
            "MATCH (x:Item {{name:'a'}}), (a:Item) WITH a WITH a WHERE {test} RETURN a.name"
        );
        assert_eq!(names(run(&db, &q)), ["a", "b", "c"], "{test}");
    }
}
