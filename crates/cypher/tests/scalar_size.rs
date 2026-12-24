use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, parse, ExecError, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn db() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

#[test]
fn sizes_strings_lists_null_nested_values_and_parameters() {
    let (_dir, db) = db();
    let params = BTreeMap::from([(
        "items".into(),
        Value::List(vec![Value::Null, Value::Int(1)]),
    )]);
    let output = execute(&db, "RETURN size('é🧠'), size('é'), size(''), size([1, null, [2]]), size([]), size(null), size([size('abc')]), SiZe($items)", &params).unwrap();
    assert_eq!(
        output.rows,
        vec![vec![
            Out::Value(Value::Int(2)),
            Out::Value(Value::Int(2)),
            Out::Value(Value::Int(0)),
            Out::Value(Value::Int(3)),
            Out::Value(Value::Int(0)),
            Out::Value(Value::Null),
            Out::Value(Value::Int(1)),
            Out::Value(Value::Int(2)),
        ]]
    );
}

#[test]
fn property_predicates_unwind_and_count_arguments_use_size() {
    let (_dir, db) = db();
    execute(
        &db,
        "CREATE (c:Customer {entity_id: 'c1', name: 'é🧠'})",
        &BTreeMap::new(),
    )
    .unwrap();
    let output = execute(
        &db,
        "MATCH (c:Customer) WHERE size(c.name) = 2 RETURN size(c.name), size(c.email)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        output.rows,
        vec![vec![Out::Value(Value::Int(2)), Out::Value(Value::Null)]]
    );
    let output = execute(
        &db,
        "UNWIND ['a', 'é🧠', null] AS item RETURN size(item)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        output.rows,
        vec![
            vec![Out::Value(Value::Int(1))],
            vec![Out::Value(Value::Int(2))],
            vec![Out::Value(Value::Null)]
        ]
    );
    let output = execute(
        &db,
        "UNWIND ['a', null] AS item RETURN count(size(item))",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(output.rows, vec![vec![Out::Value(Value::Int(1))]]);
    let grouped = execute(
        &db,
        "UNWIND ['a', 'b', 'cc', null] AS x RETURN size(x), count(*)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(grouped.rows.len(), 3);
    for expected in [
        vec![Out::Value(Value::Int(1)), Out::Value(Value::Int(2))],
        vec![Out::Value(Value::Int(2)), Out::Value(Value::Int(1))],
        vec![Out::Value(Value::Null), Out::Value(Value::Int(1))],
    ] {
        assert!(grouped.rows.contains(&expected));
    }
}

#[test]
fn rejects_invalid_types_names_arity_and_nested_aggregates() {
    let (_dir, db) = db();
    for query in [
        "RETURN size(1)",
        "RETURN size({a: 1})",
        "RETURN size(true)",
        "RETURN size(size('a'))",
        "RETURN size(unknown)",
        "MATCH (c:Customer) RETURN size(unknown)",
    ] {
        assert!(
            matches!(
                execute(&db, query, &BTreeMap::new()),
                Err(ExecError::Statement { .. })
            ),
            "{query}"
        );
    }
    assert!(matches!(
        execute(&db, "RETURN size($missing)", &BTreeMap::new()),
        Err(ExecError::ParameterMissing(_))
    ));
    execute(
        &db,
        "CREATE (c:Customer {entity_id: 'c1'})",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(matches!(
        execute(&db, "MATCH (c:Customer) RETURN size(c)", &BTreeMap::new()),
        Err(ExecError::Statement { .. })
    ));
    for query in [
        "RETURN size()",
        "RETURN size(1, 2)",
        "RETURN size(*)",
        "RETURN foo('a')",
    ] {
        assert!(parse(query).is_err(), "{query}");
    }
    // An aggregate may sit inside a function, but aggregates cannot nest.
    assert_eq!(
        execute(&db, "RETURN size(collect(1))", &BTreeMap::new())
            .unwrap()
            .rows,
        vec![vec![Out::Value(Value::Int(1))]]
    );
    assert!(execute(&db, "RETURN count(size(count(*)))", &BTreeMap::new()).is_err());
    let deep = format!("RETURN {}null{}", "size(".repeat(100), ")".repeat(100));
    assert!(parse(&deep).is_err());
}

#[test]
fn size_in_set_persists_and_an_invalid_argument_rolls_back_create() {
    let (_dir, db) = db();
    execute(
        &db,
        "CREATE (c:Customer {entity_id: 'valid'}) SET c.components = size([1, 2, 3])",
        &BTreeMap::new(),
    )
    .unwrap();
    let output = execute(
        &db,
        "MATCH (c:Customer {entity_id: 'valid'}) RETURN c.components",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(output.rows, vec![vec![Out::Value(Value::Int(3))]]);
    assert!(matches!(
        execute(
            &db,
            "CREATE (c:Customer {entity_id: 'invalid'}) SET c.components = size(42)",
            &BTreeMap::new(),
        ),
        Err(ExecError::Statement { .. }),
    ));
    // A node property is row-dependent: this error happens during execution,
    // after CREATE has staged the node, rather than during constant validation.
    assert!(matches!(
        execute(
            &db,
            "CREATE (c:Customer {entity_id: 'runtime-invalid', components: 42}) SET c.components = size(c.components)",
            &BTreeMap::new(),
        ),
        Err(ExecError::Statement { .. }),
    ));
    let absent = execute(
        &db,
        "MATCH (c:Customer {entity_id: 'runtime-invalid'}) RETURN count(*)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(absent.rows, vec![vec![Out::Value(Value::Int(0))]]);
    let output = execute(
        &db,
        "MATCH (c:Customer {entity_id: 'invalid'}) RETURN count(*)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(output.rows, vec![vec![Out::Value(Value::Int(0))]]);
}

/// `collect` then `UNWIND`: the list is not copied into each row it makes, unless a later clause
/// reads it. Copied, 40,000 items are 1.6 billion copies: minutes.
#[test]
fn a_list_unwound_and_no_longer_read_costs_its_length() {
    let (_dir, db) = db();
    let run = |query: &str| {
        let output =
            execute(&db, query, &BTreeMap::new()).unwrap_or_else(|e| panic!("{query}: {e}"));
        output.rows
    };
    let began = std::time::Instant::now();
    for query in [
        "UNWIND range(1, 40000) AS i WITH collect(i) AS all UNWIND all AS one RETURN sum(one)",
        "UNWIND range(1, 40000) AS i WITH collect(i) AS all
         CALL { WITH all UNWIND all AS one RETURN sum(one) AS s } RETURN s",
    ] {
        assert_eq!(
            run(query),
            [[Out::Value(Value::Int(800_020_000))]],
            "{query}"
        );
    }
    assert!(began.elapsed().as_secs() < 30, "{:?}", began.elapsed());
    // Still read later, by name or by `*`: it is there.
    let list = "WITH [1, 2, 3] AS all UNWIND all AS one ";
    for (rest, expected) in [
        ("RETURN sum(one + size(all))", 15),
        ("WITH * RETURN sum(size(all))", 9),
        (
            "WITH one WHERE one > 1 UNWIND [one] AS all RETURN sum(all)",
            5,
        ),
        (
            "CALL { WITH all UNWIND all AS x RETURN sum(x) AS s } RETURN sum(s)",
            18,
        ),
        ("CALL (*) { RETURN size(all) AS s } RETURN sum(s)", 9),
        ("CALL { WITH * RETURN size(all) AS s } RETURN sum(s)", 9),
        (
            "CALL (all) { UNWIND all AS x RETURN sum(x) AS s } RETURN sum(s + size(all))",
            27,
        ),
        ("WITH one, all ORDER BY size(all), one RETURN sum(one)", 6),
        ("RETURN sum(COUNT { UNWIND all AS x RETURN x })", 9),
        ("RETURN sum(reduce(s = 0, x IN all | s + x))", 18),
    ] {
        let query = format!("{list}{rest}");
        assert_eq!(run(&query), [[Out::Value(Value::Int(expected))]], "{query}");
    }
    let Out::Value(Value::List(_)) = &run(&format!("{list}RETURN * LIMIT 1"))[0][0] else {
        panic!("RETURN * keeps the list");
    };
}
