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
    assert!(fails(
        &db,
        "CREATE (:Item {entity_id:'c', day: date('2026-01-10')})"
    )
    .contains("toString"));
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
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(visibility)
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
