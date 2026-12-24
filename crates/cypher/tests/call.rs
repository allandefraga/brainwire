//! `CALL`, as the openCypher TCK asks of it: arguments from the parameters, their number and
//! types, procedures without output. Its scenarios declare procedures of their own, which only a
//! debug build can have (`src/tck.rs`).
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
        "version": "1",
        "nodes": [{"label": "Item", "properties": ["name", "n"]}],
        "edges": [],
    }))
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    execute(
        &db,
        "CREATE (:Item {name: 'a', n: 1}), (:Item {name: 'b', n: 2})",
        &BTreeMap::new(),
    )
    .unwrap();
    (dir, db)
}

/// The rows of a query, or its error with the code.
fn run(db: &Database, query: &str, params: &[(&str, Value)]) -> Result<Vec<Vec<Value>>, String> {
    let params = params
        .iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect();
    let plain = |out| match out {
        Out::Value(value) => value,
        other => panic!("{other:?}"),
    };
    match execute(db, query, &params) {
        Ok(out) => Ok(out
            .rows
            .into_iter()
            .map(|row| row.into_iter().map(plain).collect())
            .collect()),
        Err(error) => Err(format!("{error:?}")),
    }
}

/// One test: the variable is the whole process's.
#[test]
fn the_procedures_of_a_table_exist_in_a_debug_build_only() {
    let (dir, db) = setup();
    let file = dir.path().join("procedures.json");
    std::fs::write(
        &file,
        r#"[{"name": "test.nothing", "in": [], "out": [], "rows": []},
            {"name": "test.pick", "in": [["n", "INTEGER"]], "out": ["a", "b"],
             "rows": [[1, "one", 1.0], [1, "uno", 1.0], [2, "two", 2.0], [null, "none", null]]},
            {"name": "test.half", "in": [["n", "NUMBER"]], "out": ["h"], "rows": [[42.0, 21]]}]"#,
    )
    .unwrap();
    std::env::set_var("OPENCYPHER_TCK_PROCEDURES", &file);
    // No profile turns the assertions on for a release.
    assert!(!include_str!("../../../Cargo.toml").contains("debug-assertions"));
    if !cfg!(debug_assertions) {
        for q in ["CALL test.nothing()", "CALL test.pick(1)", "CALL test.half"] {
            let error = run(&db, q, &[]).unwrap_err();
            assert!(error.contains("ProcedureNotFound"), "{q}: {error}");
        }
        return;
    }
    let text = |v: &str| Value::Str(v.into());
    let one = || {
        vec![
            vec![text("one"), Value::Float(1.0)],
            vec![text("uno"), Value::Float(1.0)],
        ]
    };
    for (q, params, want) in [
        ("CALL test.nothing()", &[][..], vec![]),
        ("CALL test.nothing", &[], vec![]),
        ("CALL test.pick(1)", &[], one()),
        ("CALL test.pick(1) YIELD *", &[], one()),
        ("CALL test.pick", &[("n", Value::Int(1))], one()),
        ("CALL test.half(42)", &[], vec![vec![Value::Int(21)]]),
        (
            "CALL test.pick(null)",
            &[],
            vec![vec![text("none"), Value::Null]],
        ),
        // It keeps every row, and needs no YIELD: there is nothing to name.
        (
            "MATCH (i:Item) CALL test.nothing() RETURN i.name ORDER BY i.name",
            &[],
            vec![vec![text("a")], vec![text("b")]],
        ),
        // An argument from the row, and the columns under other names.
        (
            "MATCH (i:Item {n: 2}) CALL test.pick(i.n) YIELD a AS b, b AS a RETURN a, b, i.name",
            &[],
            vec![vec![Value::Float(2.0), text("two"), text("b")]],
        ),
    ] {
        assert_eq!(run(&db, q, params), Ok(want), "{q}");
    }
    let n = &[("n", Value::Int(1))][..];
    for (q, params, code) in [
        ("CALL test.pick", &[][..], "ParameterMissing"),
        ("CALL test.pick()", n, "SyntaxError"),
        ("CALL test.pick(1, 2)", &[], "SyntaxError"),
        ("CALL test.pick(true)", &[], "SyntaxError"),
        ("CALL test.pick YIELD a RETURN a", n, "Syntax(ParseError"),
        ("CALL test.pick(1) RETURN a", &[], "SyntaxError"),
        (
            "CALL test.pick(1) YIELD * RETURN a",
            &[],
            "Syntax(ParseError",
        ),
        (
            "CALL test.pick(1) YIELD a, b AS a RETURN a",
            &[],
            "SyntaxError",
        ),
        (
            "WITH 1 AS a CALL test.pick(1) YIELD a RETURN a",
            &[],
            "SyntaxError",
        ),
        (
            "MATCH (i:Item) CALL test.pick(count(i)) YIELD a RETURN a",
            &[],
            "Unsupported(",
        ),
        (
            "MATCH (i:Item) CALL test.pick(i.name) YIELD a RETURN a",
            &[],
            "TypeError",
        ),
        ("CALL test.other()", &[], "ProcedureNotFound"),
    ] {
        let error = run(&db, q, params).unwrap_err();
        assert!(error.contains(code), "{q}: {error}");
    }
}

/// The same for procedures every build has.
#[test]
fn a_call_without_parentheses_takes_its_arguments_from_the_parameters() {
    let (_dir, db) = setup();
    let label = &[("newLabel", Value::Str("Extra".into()))][..];
    run(&db, "CALL db.createLabel", label).unwrap();
    run(&db, "CREATE (:Extra {entity_id: 'x'})", &[]).unwrap();
    for (q, params, code) in [
        ("CALL db.createLabel", &[][..], "ParameterMissing"),
        ("CALL db.index.vector.queryNodes", &[], "ParameterMissing"),
        (
            "CALL db.index.vector.queryNodes YIELD node RETURN node",
            &[],
            "Syntax(ParseError",
        ),
        (
            "CALL db.index.vector.queryNodes('i', 'ten', [1.0])",
            &[],
            "SyntaxError",
        ),
        (
            "CALL db.idx.fulltext.queryNodes('Item', 5)",
            &[],
            "SyntaxError",
        ),
    ] {
        let error = run(&db, q, params).unwrap_err();
        assert!(error.contains(code), "{q}: {error}");
    }
    assert_eq!(run(&db, "CALL db.labels", &[]).unwrap().len(), 2);
}
