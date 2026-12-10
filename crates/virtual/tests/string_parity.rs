//! `trim`, `ltrim`, `rtrim`, `replace`, `substring`, `left`, `right`, `split`, `toLower` and
//! `toUpper` on a virtual graph return what the stored engine returns for the same values,
//! including NULL, the empty string, Unicode whitespace and multi-byte characters.
#![cfg(feature = "duckdb")]
use brainwire_core::schema::GraphMapping;
use brainwire_core::value::Value;
use brainwire_cypher::{execute, ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

/// (id, s, t); `None` is NULL.
const ROWS: &[(&str, Option<&str>, Option<&str>)] = &[
    ("1", Some("  a b \t"), Some("X")),
    ("2", Some("\n\u{a0}x\u{3000}\u{2003}"), None),
    ("3", Some("plain"), Some("")),
    ("4", Some(""), Some("b")),
    ("5", None, Some("b")),
    ("6", Some("a\\b"), Some("\\1")),
    ("7", Some("ééé abcabc"), Some("é")),
    ("8", Some("\u{85}\u{2028}tail\u{1680}"), Some("a")),
];

fn text(v: Option<&str>) -> String {
    v.map_or("NULL".into(), |v| format!("'{}'", v.replace('\'', "''")))
}

#[test]
fn string_functions_match_the_stored_engine() {
    let dir = tempfile::tempdir().unwrap();
    // Stored side.
    let db = Database::open(
        &dir.path().join("stored"),
        &Resources::new(StoreConfig::for_tests()),
    )
    .unwrap();
    let schema: GraphMapping =
        serde_json::from_str(r#"{"version":"1","nodes":[{"label":"Item"}],"edges":[]}"#).unwrap();
    db.apply_ontology(&schema).unwrap();
    for (id, s, t) in ROWS {
        let mut params = BTreeMap::from([("id".to_string(), Value::Str(id.to_string()))]);
        // A timestamp column reads as ISO-8601 text: the stored graph holds that text.
        let mut props = "entity_id: $id, d: '2024-03-05T12:30:00'".to_string();
        for (key, value) in [("s", s), ("t", t)] {
            if let Some(v) = value {
                props += &format!(", {key}: ${key}");
                params.insert(key.into(), Value::Str(v.to_string()));
            }
        }
        execute(&db, &format!("CREATE (:Item {{{props}}})"), &params).unwrap();
    }
    // Virtual side: the same rows in a DuckDB table.
    let path = dir.path().join("items.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE items(id VARCHAR, s VARCHAR, t VARCHAR, d TIMESTAMP);")
        .unwrap();
    for (id, s, t) in ROWS {
        c.execute_batch(&format!(
            "INSERT INTO items VALUES ('{id}', {}, {}, '2024-03-05 12:30:00');",
            text(*s),
            text(*t)
        ))
        .unwrap();
    }
    drop(c);
    let mapping = VirtualMapping::from_json(&format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{}}},"governed":false,
 "nodes":[{{"label":"Item","table":"items","key":["id"],"properties":{{"s":"s","t":"t","d":"d"}}}}],"edges":[]}}"#,
        serde_json::to_string(&path.display().to_string()).unwrap()
    ))
    .unwrap();
    let graph = VirtualGraph::open(
        "items",
        mapping,
        &DuckOptions {
            memory_limit_mib: 512,
            threads: 2,
            extension_dir: None,
            spill: None,
        },
    )
    .unwrap();

    let params = |from: &str, to: &str| {
        BTreeMap::from([
            ("f".to_string(), Value::Str(from.into())),
            ("r".to_string(), Value::Str(to.into())),
            ("i".to_string(), Value::Int(2)),
            ("big".to_string(), Value::Int(i64::MAX)),
            ("neg".to_string(), Value::Int(-1)),
        ])
    };
    let cases = [
        ("trim(n.s)", params("", "")),
        ("ltrim(n.s)", params("", "")),
        ("rtrim(n.s)", params("", "")),
        ("replace(n.s, $f, $r)", params("b", "X")),
        ("replace(n.s, $f, $r)", params("", "-")),
        ("replace(n.s, $f, $r)", params("", "\\1")),
        ("replace(n.s, $f, $r)", params("a", "\\")),
        ("replace(n.s, $f, $r)", params("é", "")),
        ("replace(n.s, $f, n.t)", params("b", "")),
        ("replace(n.s, n.t, $r)", params("", "+")),
        ("replace(n.s, n.t, n.t)", params("", "")),
        ("substring(n.s, 1)", params("", "")),
        ("substring(n.s, 0, 3)", params("", "")),
        ("substring(n.s, $i, 2)", params("", "")),
        ("substring(n.s, $big, $big)", params("", "")),
        ("substring(n.s, 1, size(n.t))", params("", "")),
        ("left(n.s, 2)", params("", "")),
        ("right(n.s, $i)", params("", "")),
        ("left(n.s, $big)", params("", "")),
        ("right(n.s, 0)", params("", "")),
        ("split(n.s, ' ')", params("", "")),
        ("split(n.s, n.t)", params("", "")),
        ("split(n.s, $f)", params("", "")),
        ("toUpper(n.s)", params("", "")),
        ("lower(n.s)", params("", "")),
        // Month and day grains of a timestamp, as the semantic layer compiles them.
        ("n.d", params("", "")),
        ("substring(n.d, 0, 7)", params("", "")),
        ("left(n.d, 10)", params("", "")),
        ("split(left(n.d, 10), '-')", params("", "")),
        // A null string gives null before a negative bound is checked.
        (
            "CASE WHEN n.s IS NULL THEN substring(n.s, $neg) END",
            params("", ""),
        ),
    ];
    for (expr, params) in cases {
        let query = format!("MATCH (n:Item) RETURN n.entity_id AS id, {expr} AS r ORDER BY id");
        let stored = execute(&db, &query, &params).unwrap().rows;
        let mut txn = graph.begin(None).unwrap();
        let mut budget = ExternalQueryBudget::begin(
            &ExecutionLimits::default(),
            &Arc::new(QueryMemoryPool::new(1 << 30)),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        let virtual_rows = txn
            .run(&query, &params, &mut budget)
            .unwrap_or_else(|e| panic!("{expr}: {e:?}"))
            .rows;
        assert_eq!(stored.len(), ROWS.len());
        let value = |rows: &[Vec<Out>]| -> Vec<Out> { rows.iter().map(|r| r[1].clone()).collect() };
        assert_eq!(
            value(&virtual_rows),
            value(&stored),
            "{expr} with {params:?}"
        );
    }
    // A negative bound fails on both sides, as a literal or from a parameter.
    for expr in [
        "substring(n.s, -1)",
        "substring(n.s, 0, $neg)",
        "left(n.s, $neg)",
    ] {
        let query = format!("MATCH (n:Item) WHERE n.s IS NOT NULL RETURN {expr}");
        let params = params("", "");
        let stored = execute(&db, &query, &params).unwrap_err().to_string();
        let mut txn = graph.begin(None).unwrap();
        let mut budget = ExternalQueryBudget::begin(
            &ExecutionLimits::default(),
            &Arc::new(QueryMemoryPool::new(1 << 30)),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        let got = txn
            .run(&query, &params, &mut budget)
            .unwrap_err()
            .to_string();
        assert!(stored.contains("must be nonnegative"), "{stored}");
        assert!(got.contains("must be nonnegative"), "{expr}: {got}");
    }
}
