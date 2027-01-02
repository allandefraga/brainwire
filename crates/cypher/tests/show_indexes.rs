use std::collections::BTreeMap;

use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{
    execute, execute_with_limits, parse, ExecError, ExecutionLimits, Out, QueryAccess,
    QueryMemoryPool, QueryTransaction,
};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let mut db = Database::open(dir.path(), &resources).unwrap();
    db.enable_relationship_index_format(&resources).unwrap();
    for query in [
        "CALL db.createLabel('Item')",
        "CALL db.createRelationshipType('EVENT', 'Item', 'Item')",
        "CREATE INDEX item_name FOR (n:Item) ON (n.name)",
        "CREATE INDEX event_at FOR ()-[r:EVENT]-() ON (r.at)",
    ] {
        execute(&db, query, &BTreeMap::new()).unwrap();
    }
    (dir, db)
}

#[test]
fn standalone_show_indexes_lists_every_kind() {
    let expected = parse("SHOW ALL INDEXES").unwrap();
    for query in ["SHOW INDEXES", "show indexes;", "sHoW InDeXeS // inventory"] {
        assert_eq!(parse(query).unwrap(), expected, "{query}");
    }
}

#[test]
fn show_constraints_has_the_neo4j_columns_and_no_row() {
    let (_dir, db) = setup();
    let ask = |query| execute(&db, query, &BTreeMap::new()).unwrap();
    for query in [
        "SHOW CONSTRAINTS",
        "SHOW ALL CONSTRAINTS",
        "SHOW CONSTRAINT",
    ] {
        let result = ask(query);
        assert_eq!(
            result.fields[..5],
            ["id", "name", "type", "entityType", "labelsOrTypes"]
        );
        assert!(result.rows.is_empty());
    }
    let result = ask("SHOW CONSTRAINTS YIELD name, type WHERE type = 'UNIQUENESS' RETURN name");
    assert_eq!(result.fields, ["name"]);
    assert!(parse("SHOW VECTOR CONSTRAINTS").is_err());
}

#[test]
fn unsupported_show_variants_fail_instead_of_silently_changing_semantics() {
    for query in [
        "SHOW NODE INDEXES",
        "SHOW RANGE FULLTEXT INDEXES",
        "SHOW INDEXES YIELD",
        "SHOW INDEXES YIELD * WHERE name = 'a' WHERE name = 'b'",
        "SHOW INDEXES YIELD name RETURN name UNION RETURN 'other'",
        "SHOW INDEXES YIELD name RETURN name MATCH (n) RETURN n",
        "SHOW INDEXES YIELD name CREATE (:Item) RETURN name",
        "SHOW INDEXES RETURN name",
        "SHOW INDEXES()",
        "SHOW INDEXES UNION CALL db.indexes()",
        "RETURN 1 UNION SHOW INDEXES",
        "MATCH (n) SHOW INDEXES",
        "SHOW INDEXES; RETURN 1",
    ] {
        let error = parse(query).expect_err(query);
        assert!(error.offset <= query.len(), "{query}: {error}");
    }
}

#[test]
fn show_indexes_yield_filters_ready_node_and_relationship_properties() {
    let (_dir, db) = setup();
    db.build_pending_indexes().unwrap();
    for (label, property) in [("Item", "name"), ("EVENT", "at")] {
        let result = execute(
            &db,
            "SHOW INDEXES YIELD labelsOrTypes, properties WHERE $lbl IN labelsOrTypes RETURN properties",
            &BTreeMap::from([("lbl".into(), Value::Str(label.into()))]),
        ).unwrap();
        assert_eq!(result.fields, ["properties"]);
        assert_eq!(
            result.rows,
            vec![vec![Out::Value(Value::List(vec![Value::Str(
                property.into()
            )]))]]
        );
    }
    let result = execute(&db,
        "SHOW INDEXES YIELD labelsOrTypes AS kinds, properties AS fields WHERE 'Absent' IN kinds RETURN fields",
        &BTreeMap::new()).unwrap();
    assert!(result.rows.is_empty());
}

#[test]
fn show_indexes_yield_keeps_native_states_and_reader_memory_contracts() {
    let (_dir, db) = setup();
    for ready in [false, true] {
        if ready {
            db.build_pending_indexes().unwrap();
        }
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let result = tx.run_with_access(
            "SHOW INDEXES YIELD name AS indexName, state, entityType WHERE indexName = 'item_name' RETURN indexName, state, entityType",
            &BTreeMap::new(), QueryAccess { write: false, instance_admin: false }).unwrap();
        assert_eq!(
            result.rows,
            vec![vec![
                Out::Value(Value::Str("item_name".into())),
                Out::Value(Value::Str(
                    if ready {
                        "scalar_equality_ready"
                    } else {
                        "populating"
                    }
                    .into()
                )),
                Out::Value(Value::Str("NODE".into())),
            ]]
        );
        let alias = tx.run_with_access(
            "CALL db.showIndexes() YIELD name AS indexName, state, entityType WHERE indexName = 'item_name' RETURN indexName, state, entityType",
            &BTreeMap::new(), QueryAccess { write: false, instance_admin: false }).unwrap();
        assert_eq!(alias, result);
    }
    let error = execute_with_limits(
        &db,
        "SHOW INDEXES YIELD properties RETURN properties",
        &BTreeMap::new(),
        ExecutionLimits {
            memory_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(matches!(error, ExecError::MemoryLimit { .. }));
    assert!(execute(
        &db,
        "SHOW INDEXES YIELD unknown RETURN unknown",
        &BTreeMap::new()
    )
    .is_err());
    assert!(execute(
        &db,
        "CALL db.indexes() YIELD labelsOrTypes RETURN labelsOrTypes",
        &BTreeMap::new()
    )
    .is_err());
    for query in [
        "SHOW INDEXES YIELD name AS field, state AS field RETURN field",
        "SHOW INDEXES YIELD labelsOrTypes WHERE $missing IN labelsOrTypes RETURN labelsOrTypes",
    ] {
        assert!(execute(&db, query, &BTreeMap::new()).is_err(), "{query}");
    }
}

#[test]
fn db_indexes_keeps_its_columns_rows_and_population_states() {
    let (_dir, db) = setup();
    for ready in [false, true] {
        if ready {
            db.build_pending_indexes().unwrap();
        }
        let actual = execute(&db, "CALL db.indexes()", &BTreeMap::new()).unwrap();
        // Pinned to the columns before full-text: a client built then
        // accepts exactly these and refuses a sixth.
        assert_eq!(
            actual.fields,
            ["label", "property", "state", "name", "entityType"]
        );
        for (name, entity, state) in [
            (
                "item_name",
                "node",
                if ready {
                    "scalar_equality_ready"
                } else {
                    "populating"
                },
            ),
            (
                "event_at",
                "relationship",
                if ready {
                    "scalar_range_ready"
                } else {
                    "populating"
                },
            ),
        ] {
            assert!(
                actual.rows.iter().any(|row| {
                    row[3] == Out::Value(Value::Str(name.into()))
                        && row[4] == Out::Value(Value::Str(entity.into()))
                        && row[2] == Out::Value(Value::Str(state.into()))
                }),
                "missing {name} state {state}: {:?}",
                actual.rows
            );
        }
    }
}

#[test]
fn show_indexes_preserves_reader_access_and_memory_error_contract() {
    let (_dir, db) = setup();
    let read = QueryAccess {
        write: false,
        instance_admin: false,
    };
    let mut transaction = QueryTransaction::begin(&db).unwrap();
    let expected = transaction
        .run_with_access("CALL db.showIndexes()", &BTreeMap::new(), read)
        .unwrap();
    let actual = transaction
        .run_with_access("SHOW INDEXES", &BTreeMap::new(), read)
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(transaction.commit().unwrap(), None);

    let limits = ExecutionLimits {
        memory_bytes: 1,
        ..Default::default()
    };
    let expected =
        execute_with_limits(&db, "CALL db.showIndexes()", &BTreeMap::new(), limits).unwrap_err();
    let actual = execute_with_limits(&db, "SHOW INDEXES", &BTreeMap::new(), limits).unwrap_err();
    match (actual, expected) {
        (
            ExecError::MemoryLimit { limit: actual, .. },
            ExecError::MemoryLimit {
                limit: expected, ..
            },
        ) => assert_eq!(actual, expected),
        (actual, expected) => panic!("different error contracts: {actual:?}, {expected:?}"),
    }
}

#[test]
fn projected_inventory_accounts_for_lists_and_releases_pool_after_refusal() {
    let (_dir, db) = setup();
    let query = "SHOW INDEXES YIELD labelsOrTypes, properties RETURN labelsOrTypes, properties";
    let pool = std::sync::Arc::new(QueryMemoryPool::new(1 << 20));
    let run = || {
        let mut tx = QueryTransaction::begin_with_pool(
            &db,
            ExecutionLimits {
                memory_bytes: 8 << 10,
                ..Default::default()
            },
            std::sync::Arc::clone(&pool),
        )
        .unwrap();
        let output = tx.run(query, &BTreeMap::new());
        drop(tx);
        assert_eq!(pool.usage().reserved_bytes, 0);
        output
    };
    assert_eq!(run().unwrap().rows.len(), 2);
    for n in 0..32 {
        execute(
            &db,
            &format!("CREATE INDEX extra_{n} FOR (n:Item) ON (n.extra_{n})"),
            &BTreeMap::new(),
        )
        .unwrap();
    }
    assert!(matches!(
        run(),
        Err(ExecError::MemoryLimit { limit: 8192, .. })
    ));
}

fn s(v: &str) -> Out {
    Out::Value(Value::Str(v.into()))
}

fn v(v: Value) -> Out {
    Out::Value(v)
}

const SHOW: &str = "SHOW INDEXES YIELD name, state, type, entityType, labelsOrTypes, properties, \
    populationPercent, options, documents, truncatedDocuments WHERE name = 'item_text' \
    RETURN state, type, entityType, labelsOrTypes, properties, populationPercent, options, \
    documents, truncatedDocuments";

fn full_text_db() -> (tempfile::TempDir, Database) {
    let (dir, db) = setup();
    execute(
        &db,
        "CREATE FULLTEXT INDEX item_text FOR (n:Item) ON EACH [n.name, n.body]",
        &BTreeMap::new(),
    )
    .unwrap();
    (dir, db)
}

fn options() -> Value {
    Value::Map(BTreeMap::from([
        ("analyzer".into(), Value::Str("standard-folding".into())),
        ("k1".into(), Value::Float(1.2)),
        ("b".into(), Value::Float(0.75)),
    ]))
}

fn strs(items: &[&str]) -> Value {
    Value::List(items.iter().map(|i| Value::Str((*i).into())).collect())
}

#[test]
fn show_indexes_lists_fulltext_with_counters() {
    let (_dir, db) = full_text_db();
    let populating = execute(&db, SHOW, &BTreeMap::new()).unwrap();
    assert_eq!(
        populating.rows,
        vec![vec![
            s("populating"),
            s("FULLTEXT"),
            s("NODE"),
            v(strs(&["Item"])),
            v(strs(&["name", "body"])),
            v(Value::Float(0.0)),
            v(options()),
            v(Value::Int(0)),
            v(Value::Int(0)),
        ]]
    );
    // Three documents, one over the distinct-term limit (flagged truncated).
    let big = (0..4097)
        .map(|n| format!("w{n}"))
        .collect::<Vec<_>>()
        .join(" ");
    let params = BTreeMap::from([("big".into(), Value::Str(big))]);
    execute(
        &db,
        "UNWIND [['a','alpha'],['b','beta'],['c',$big]] AS r CREATE (:Item {entity_id: r[0], name: r[1]})",
        &params,
    )
    .unwrap();
    db.build_pending_indexes().unwrap();
    let expected = vec![vec![
        s("fulltext_ready"),
        s("FULLTEXT"),
        s("NODE"),
        v(strs(&["Item"])),
        v(strs(&["name", "body"])),
        v(Value::Float(100.0)),
        v(options()),
        v(Value::Int(3)),
        v(Value::Int(1)),
    ]];
    assert_eq!(execute(&db, SHOW, &BTreeMap::new()).unwrap().rows, expected);

    // Corpus statistics are global: a reader under visibility sees null.
    let mut tx = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: vec!["reader".into()],
            ..Default::default()
        })
        .unwrap();
    let mut row = tx.run(SHOW, &BTreeMap::new()).unwrap().rows.remove(0);
    assert_eq!(row.split_off(7), vec![v(Value::Null), v(Value::Null)]);
    assert_eq!(row[0], s("fulltext_ready"));

    // `db.indexes` keeps its columns and leaves full-text out, so a client
    // built before full-text never sees a state it rejects.
    let legacy = execute(&db, "CALL db.indexes()", &BTreeMap::new()).unwrap();
    assert_eq!(
        legacy.fields,
        ["label", "property", "state", "name", "entityType"]
    );
    assert_eq!(legacy.rows.len(), 2);
    assert!(legacy.rows.iter().all(|r| r[3] != s("item_text")));
}

#[test]
fn existing_rows_carry_range_type_and_empty_options() {
    let (_dir, db) = setup();
    db.build_pending_indexes().unwrap();
    let rows = execute(
        &db,
        "SHOW INDEXES YIELD name, type, populationPercent, options, documents, truncatedDocuments \
         RETURN name, type, populationPercent, options, documents, truncatedDocuments",
        &BTreeMap::new(),
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row[1], s("RANGE"));
        assert_eq!(row[2], v(Value::Float(100.0)));
        assert_eq!(row[3], v(Value::Map(BTreeMap::new())));
        assert_eq!(row[4..], [v(Value::Null), v(Value::Null)]);
    }
    let (_dir, db) = setup(); // not built yet: populating has no percent
    let rows = execute(
        &db,
        "SHOW INDEXES YIELD populationPercent RETURN populationPercent",
        &BTreeMap::new(),
    )
    .unwrap()
    .rows;
    assert!(rows.iter().all(|r| r[0] == v(Value::Null)));
}

#[test]
fn list_available_analyzers() {
    let (_dir, db) = setup();
    let rows = execute(
        &db,
        "CALL db.index.fulltext.listAvailableAnalyzers() YIELD analyzer, description, stopwords RETURN analyzer, description, stopwords",
        &BTreeMap::new(),
    )
    .unwrap()
    .rows;
    let names: Vec<_> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        names,
        [
            s("standard-folding"),
            s("standard-no-stop-words"),
            s("standard-emoji")
        ]
    );
    for row in &rows {
        assert!(matches!(&row[1], Out::Value(Value::Str(d)) if !d.is_empty()));
        assert_eq!(row[2], v(Value::List(vec![])));
    }
    // A plain reader may list them.
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run_with_access(
        "CALL db.index.fulltext.listAvailableAnalyzers() YIELD analyzer RETURN analyzer",
        &BTreeMap::new(),
        QueryAccess {
            write: false,
            instance_admin: false,
        },
    )
    .unwrap();
}

#[test]
fn show_indexes_takes_a_kind_every_column_and_a_filter_without_return() {
    let (_dir, db) = full_text_db();
    let run = |q: &str| execute(&db, q, &BTreeMap::new()).unwrap();
    let every = run("CALL db.showIndexes()");
    assert_eq!(every.fields.len(), 10);
    let kind = |k: &str| -> Vec<Vec<Out>> {
        let kind = Out::Value(Value::Str(k.into()));
        every
            .rows
            .iter()
            .filter(|r| r[5] == kind)
            .cloned()
            .collect()
    };
    assert_eq!(kind("FULLTEXT").len(), 1);
    assert!(!kind("RANGE").is_empty() && kind("VECTOR").is_empty());
    for (query, rows) in [
        ("SHOW ALL INDEXES", every.rows.clone()),
        ("SHOW INDEXES YIELD *", every.rows.clone()),
        ("show fulltext index", kind("FULLTEXT")),
        ("SHOW RANGE INDEXES YIELD *", kind("RANGE")),
        ("SHOW VECTOR INDEXES", vec![]),
        ("SHOW INDEXES WHERE type = 'FULLTEXT'", kind("FULLTEXT")),
        (
            "SHOW INDEXES YIELD * WHERE name = 'item_text' RETURN *",
            kind("FULLTEXT"),
        ),
    ] {
        let shown = run(query);
        assert_eq!(shown.rows.len(), rows.len(), "{query}");
        if !query.ends_with("RETURN *") {
            assert_eq!(shown.fields, every.fields, "{query}");
            assert_eq!(shown.rows, rows, "{query}");
        }
    }
    let names = run("SHOW FULLTEXT INDEXES YIELD name, state");
    assert_eq!(names.fields, ["name", "state"]);
    assert_eq!(names.rows[0][0], Out::Value(Value::Str("item_text".into())));
    let counted =
        run("SHOW ALL INDEXES YIELD type RETURN type, count(*) AS n ORDER BY type LIMIT 1");
    assert_eq!(counted.rows.len(), 1);
    // The parser's argument is not an interface.
    for args in ["'HASH'", "1", "'RANGE', 'VECTOR'", "$kind"] {
        let q = format!("CALL db.showIndexes({args})");
        assert!(execute(&db, &q, &BTreeMap::new()).is_err(), "{q}");
    }
}
