use std::collections::BTreeMap;

use brainwire_core::{
    keys::{put_bytes, put_u16},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{execute, Out, QueryTransaction};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{find_by_entity_id, merge_node},
    txn::Cf,
};

fn setup(indexed: bool, values: &[Value]) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let fields = if indexed { "[\"x\",\"y\"]" } else { "[]" };
    let schema: GraphMapping = serde_json::from_str(&format!(r#"{{"version":"1","nodes":[{{"label":"Item","properties":["x","y"],"indexed_fields":{fields}}}],"edges":[]}}"#)).unwrap();
    let catalog = db.apply_ontology(&schema).unwrap();
    let mut tx = db.begin();
    for (i, value) in values.iter().enumerate() {
        merge_node(
            &mut tx,
            &catalog,
            "Item",
            &format!("item-{i:04}"),
            &BTreeMap::from([("x".into(), value.clone())]),
        )
        .unwrap();
    }
    tx.commit().unwrap();
    (dir, db)
}

fn rows(db: &Database, query: &str, params: BTreeMap<String, Value>) -> Vec<Vec<Out>> {
    execute(db, query, &params).unwrap().rows
}

#[test]
fn numeric_range_matches_scan_at_exact_integer_boundaries() {
    let values = [
        i64::MIN,
        i64::MIN + 1,
        -9_007_199_254_740_993,
        -1,
        0,
        1,
        9_007_199_254_740_991,
        9_007_199_254_740_992,
        9_007_199_254_740_993,
        i64::MAX - 1,
        i64::MAX,
    ]
    .map(Value::Int);
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    for bound in &values {
        for op in [">", ">=", "<", "<="] {
            let query = format!(
                "MATCH (n:Item) WHERE n.x {op} $bound RETURN n.entity_id ORDER BY n.entity_id"
            );
            let params = BTreeMap::from([("bound".into(), bound.clone())]);
            assert_eq!(
                rows(&indexed, &query, params.clone()),
                rows(&scan, &query, params),
                "{query} {bound:?}"
            );
        }
    }
}

#[test]
fn numeric_range_does_not_omit_stored_infinity() {
    let values = [
        Value::Float(f64::NEG_INFINITY),
        Value::Int(0),
        Value::Float(f64::INFINITY),
    ];
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    for bound in [
        Value::Int(0),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(f64::INFINITY),
    ] {
        for op in [">", ">=", "<", "<="] {
            let query = format!(
                "MATCH (n:Item) WHERE n.x {op} $bound RETURN n.entity_id ORDER BY n.entity_id"
            );
            let params = BTreeMap::from([("bound".into(), bound.clone())]);
            assert_eq!(
                rows(&indexed, &query, params.clone()),
                rows(&scan, &query, params),
                "{query} {bound:?}"
            );
        }
    }
}

#[test]
fn prefix_limit_stops_before_a_later_malformed_synthetic_index_key() {
    let (_dir, db) = setup(true, &[Value::Str("a".into()), Value::Str("b".into())]);
    let ty = db.catalog().unwrap().unwrap().node_type("Item").unwrap().id;
    let mut key = Vec::new();
    put_u16(&mut key, ty.0);
    put_bytes(&mut key, b"x");
    key.extend_from_slice(b"sz");
    assert!(key.len() < 8);
    let mut tx = db.begin();
    tx.put(Cf::Idx, key, vec![]);
    tx.commit().unwrap();
    let query = "MATCH (n:Item) WHERE n.x STARTS WITH '' RETURN n.entity_id LIMIT 1";
    assert_eq!(
        rows(&db, query, BTreeMap::new()),
        vec![vec![Out::Value(Value::Str("item-0000".into()))]]
    );
    assert!(execute(
        &db,
        "MATCH (n:Item) WHERE n.x STARTS WITH '' RETURN n.entity_id",
        &BTreeMap::new()
    )
    .is_err());
}

#[test]
fn range_and_prefix_keep_snapshot_and_readiness_fallback() {
    let values = [
        Value::Str("alpha".into()),
        Value::Str("beta".into()),
        Value::Str("alphabet".into()),
    ];
    let (_dir, db) = setup(true, &values);
    let mut old = QueryTransaction::begin(&db).unwrap();
    execute(
        &db,
        "MATCH (n:Item {entity_id:'item-0000'}) SET n.x='zeta'",
        &BTreeMap::new(),
    )
    .unwrap();
    let query =
        "MATCH (n:Item) WHERE n.x STARTS WITH 'alpha' RETURN n.entity_id ORDER BY n.entity_id";
    let original = vec![
        vec![Out::Value(Value::Str("item-0000".into()))],
        vec![Out::Value(Value::Str("item-0002".into()))],
    ];
    assert_eq!(old.run(query, &BTreeMap::new()).unwrap().rows, original);
    let expected = vec![vec![Out::Value(Value::Str("item-0002".into()))]];
    assert_eq!(rows(&db, query, BTreeMap::new()), expected);
    let mut tx = db.begin();
    tx.delete(Cf::Meta, b"scalar-index-v2-ready".to_vec());
    tx.commit().unwrap();
    assert_eq!(rows(&db, query, BTreeMap::new()), expected);
    let range = "MATCH (n:Item) WHERE n.x >= 'alpha' AND n.x < 'gamma' RETURN n.entity_id ORDER BY n.entity_id";
    assert_eq!(
        rows(&db, range, BTreeMap::new()),
        vec![
            vec![Out::Value(Value::Str("item-0001".into()))],
            vec![Out::Value(Value::Str("item-0002".into()))]
        ]
    );
}

#[test]
fn equality_and_in_keep_numeric_overlap_and_nonfinite_fallback() {
    let values = [
        Value::Int(i64::MIN),
        Value::Float(i64::MIN as f64),
        Value::Int(0),
        Value::Float(-0.0),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(f64::INFINITY),
        Value::Int(i64::MAX),
    ];
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    for bound in &values {
        let query = "MATCH (n:Item) WHERE n.x=$bound RETURN n.entity_id ORDER BY n.entity_id";
        let params = BTreeMap::from([("bound".into(), bound.clone())]);
        assert_eq!(
            rows(&indexed, query, params.clone()),
            rows(&scan, query, params),
            "{bound:?}"
        );
    }
    for items in [
        vec![Value::Int(i64::MIN), Value::Float(i64::MIN as f64)],
        vec![Value::Int(0), Value::Float(-0.0), Value::Int(0)],
        values.to_vec(),
    ] {
        let query = "MATCH (n:Item) WHERE n.x IN $items RETURN n.entity_id ORDER BY n.entity_id";
        let params = BTreeMap::from([("items".into(), Value::List(items))]);
        assert_eq!(
            rows(&indexed, query, params.clone()),
            rows(&scan, query, params)
        );
    }
}

#[test]
fn text_range_limit_stops_before_a_later_malformed_synthetic_index_key() {
    let (_dir, db) = setup(true, &[Value::Str("a".into()), Value::Str("b".into())]);
    let ty = db.catalog().unwrap().unwrap().node_type("Item").unwrap().id;
    let mut key = Vec::new();
    put_u16(&mut key, ty.0);
    put_bytes(&mut key, b"x");
    key.extend_from_slice(b"sz");
    assert!(key.len() < 8);
    let mut tx = db.begin();
    tx.put(Cf::Idx, key, vec![]);
    tx.commit().unwrap();
    let query = "MATCH (n:Item) WHERE n.x >= 'a' AND n.x < '{' RETURN n.entity_id LIMIT 1";
    assert_eq!(
        rows(&db, query, BTreeMap::new()),
        vec![vec![Out::Value(Value::Str("item-0000".into()))]]
    );
    assert!(execute(
        &db,
        "MATCH (n:Item) WHERE n.x >= 'a' AND n.x < '{' RETURN n.entity_id",
        &BTreeMap::new()
    )
    .is_err());
}

#[test]
fn indexed_limit_filters_acl_before_stopping_and_reads_own_overlay() {
    use brainwire_core::acl::{NodeAcl, ReadVisibility};
    use brainwire_store::graph::{find_by_entity_id, set_node_acl};
    let (_dir, db) = setup(
        true,
        &[
            Value::Str("alpha".into()),
            Value::Str("alphabet".into()),
            Value::Str("beta".into()),
        ],
    );
    let ty = db.catalog().unwrap().unwrap().node_type("Item").unwrap().id;
    let mut tx = db.begin();
    for (id, principal) in [
        ("item-0000", "bob"),
        ("item-0001", "alice"),
        ("item-0002", "alice"),
    ] {
        let node = find_by_entity_id(&tx, id, Some(ty)).unwrap()[0];
        set_node_acl(
            &mut tx,
            node,
            &NodeAcl {
                allow: vec![principal.into()],
                ..Default::default()
            },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let mut tx = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        })
        .unwrap();
    for predicate in ["n.x STARTS WITH 'alpha'", "n.x >= 'alpha' AND n.x < 'beta'"] {
        assert_eq!(
            tx.run(
                &format!("MATCH (n:Item) WHERE {predicate} RETURN n.entity_id LIMIT 1"),
                &BTreeMap::new()
            )
            .unwrap()
            .rows,
            vec![vec![Out::Value(Value::Str("item-0001".into()))]]
        );
    }
    let mut writer = QueryTransaction::begin(&db).unwrap();
    writer
        .run(
            "MATCH (n:Item {entity_id:'item-0002'}) SET n.x='alpine'",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(writer.run("MATCH (n:Item) WHERE n.x STARTS WITH 'alp' RETURN n.entity_id ORDER BY n.entity_id",&BTreeMap::new()).unwrap().rows.len(),3);
    writer.rollback();
    assert_eq!(
        rows(
            &db,
            "MATCH (n:Item) WHERE n.x STARTS WITH 'alp' RETURN n.entity_id",
            BTreeMap::new()
        )
        .len(),
        2
    );
}

#[test]
fn comparable_non_string_ranges_match_scan_instead_of_silent_empty() {
    let values = [
        Value::Bool(false),
        Value::Bool(true),
        Value::List(vec![Value::Int(1)]),
        Value::List(vec![Value::Int(1), Value::Int(2)]),
        Value::List(vec![Value::Int(2)]),
        Value::Str("a".into()),
    ];
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    for bound in &values {
        for op in [">", ">=", "<", "<="] {
            let query = format!(
                "MATCH (n:Item) WHERE n.x {op} $bound RETURN n.entity_id ORDER BY n.entity_id"
            );
            let params = BTreeMap::from([("bound".into(), bound.clone())]);
            assert_eq!(
                rows(&indexed, &query, params.clone()),
                rows(&scan, &query, params),
                "{query} {bound:?}"
            );
        }
    }
    let query = "MATCH (n:Item) WHERE n.x >= $lower AND n.x <= $upper RETURN n.entity_id";
    let params = BTreeMap::from([
        ("lower".into(), Value::Bool(false)),
        ("upper".into(), Value::Str("z".into())),
    ]);
    assert_eq!(
        rows(&indexed, query, params.clone()),
        rows(&scan, query, params)
    );
}

/// Every pair of bounds over a list that crosses each edge of the key format: signs, zeros,
/// integers next to 2^53 and 2^63, floats beyond i64, infinities, and values that are not numbers.
#[test]
fn a_number_range_with_two_bounds_matches_the_scan() {
    let values = [
        Value::Float(f64::NEG_INFINITY),
        Value::Float(-1e300),
        Value::Int(i64::MIN),
        Value::Float(-9.3e18),
        Value::Int(-9_007_199_254_740_993),
        Value::Float(-2.5),
        Value::Int(-2),
        Value::Float(-1.5),
        Value::Int(-1),
        Value::Float(-f64::MIN_POSITIVE),
        Value::Float(-0.0),
        Value::Int(0),
        Value::Float(f64::MIN_POSITIVE),
        Value::Float(0.5),
        Value::Int(1),
        Value::Float(1.5),
        Value::Int(9_007_199_254_740_993),
        Value::Float(9_007_199_254_740_994.0),
        Value::Int(i64::MAX - 1),
        Value::Int(i64::MAX),
        Value::Float(9_223_372_036_854_775_808.0),
        Value::Float(1e300),
        Value::Float(f64::INFINITY),
        Value::Str("1".into()),
        Value::Bool(true),
        Value::List(vec![Value::Int(1)]),
        Value::Null,
    ];
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    let mut found = 0;
    for ops in [(">=", "<="), (">", "<"), (">=", "<"), (">", "<=")] {
        let query = format!(
            "MATCH (n:Item) WHERE n.x {} $a AND n.x {} $b RETURN n.entity_id ORDER BY n.entity_id",
            ops.0, ops.1
        );
        for a in &values {
            for b in &values {
                let params = BTreeMap::from([("a".into(), a.clone()), ("b".into(), b.clone())]);
                let got = rows(&indexed, &query, params.clone());
                assert_eq!(got, rows(&scan, &query, params), "{a:?} {} {b:?}", ops.0);
                found += got.len();
            }
        }
    }
    assert!(found > 1000, "{found}");
    for op in [">", ">=", "<", "<="] {
        let query =
            format!("MATCH (n:Item) WHERE n.x {op} $a RETURN n.entity_id ORDER BY n.entity_id");
        for a in &values {
            let params = BTreeMap::from([("a".into(), a.clone())]);
            let got = rows(&indexed, &query, params.clone());
            assert_eq!(got, rows(&scan, &query, params), "{op} {a:?}");
        }
    }
    brainwire_store::graph::check_invariants(&indexed).unwrap();
}

/// An index built by an older version holds no infinities, and does not say so: a range open at
/// one end still finds them. Built again, it holds them.
#[test]
fn an_older_index_scans_for_a_range_open_at_one_end() {
    use brainwire_store::{graph::visit_index_range, txn::Cf};
    let values = [Value::Int(1), Value::Float(f64::INFINITY)];
    let (_dir, db) = setup(true, &values);
    let served = |db: &Database| {
        let catalog = db.catalog().unwrap().unwrap();
        let mut found = 0;
        let count = |_| {
            found += 1;
            Ok::<_, brainwire_store::graph::GraphError>(())
        };
        let ty = &catalog.node_types[0];
        let lower = Some(&Value::Int(0));
        let served = visit_index_range(&db.begin(), ty, "x", lower, None, None, count).unwrap();
        served.then_some(found)
    };
    assert_eq!(served(&db), Some(2));

    let mut catalog = db.catalog().unwrap().unwrap();
    catalog.node_types[0].extended_indexes.clear();
    let mut tx = db.begin();
    let key = tx.scan_prefix(Cf::Meta, b"catalog").unwrap().remove(0).0;
    tx.put(Cf::Meta, key, serde_json::to_vec(&catalog).unwrap());
    let infinity = f64::INFINITY.to_bits().to_be_bytes();
    for (key, _) in tx.scan_prefix(Cf::Idx, &[]).unwrap() {
        if key.windows(8).any(|part| part == infinity) {
            tx.delete(Cf::Idx, key);
        }
    }
    tx.commit().unwrap();
    brainwire_store::graph::check_invariants(&db).unwrap();
    assert_eq!(served(&db), None);
    let found = || {
        rows(
            &db,
            "MATCH (n:Item) WHERE n.x > 0 RETURN n.entity_id",
            BTreeMap::new(),
        )
    };
    assert_eq!(found().len(), 2);
    // Its writes stay as that index has them.
    execute(
        &db,
        "MATCH (n:Item) WHERE n.x = 1 SET n.x = -1.0 / 0.0",
        &BTreeMap::new(),
    )
    .unwrap();
    brainwire_store::graph::check_invariants(&db).unwrap();

    for query in [
        "DROP INDEX index_Item_x",
        "CREATE INDEX FOR (n:Item) ON (n.x)",
    ] {
        execute(&db, query, &BTreeMap::new()).unwrap();
        db.build_pending_indexes().unwrap();
    }
    assert_eq!(served(&db), Some(1));
    assert_eq!(found().len(), 1);
    brainwire_store::graph::check_invariants(&db).unwrap();
}

/// More rows than one batch: a narrow range streams, a wide one falls back to the scan, and
/// both stop at LIMIT and see the writes of their own transaction.
#[test]
fn a_large_number_range_streams_or_scans() {
    let (_dir, db) = setup(true, &[]);
    execute(
        &db,
        "UNWIND range(1, 80000) AS i CREATE (:Item {entity_id: toString(i), x: i})",
        &BTreeMap::new(),
    )
    .unwrap();
    let count = |q: &str| rows(&db, q, BTreeMap::new());
    let int = |n| vec![vec![Out::Value(Value::Int(n))]];
    for (from, to) in [
        (100, 200),
        (1, 17_000),
        (1_000, 19_000),
        (0, 90_000),
        (5, 4),
    ] {
        let expected = (to.min(80_000) - from.max(1) + 1).max(0);
        assert_eq!(
            count(&format!(
                "MATCH (n:Item) WHERE n.x >= {from} AND n.x <= {to} RETURN count(DISTINCT n.x)"
            )),
            int(expected),
            "{from}..{to}"
        );
        assert_eq!(
            count(&format!(
                "MATCH (n:Item) WHERE {from} <= n.x <= {to} WITH n LIMIT 7 RETURN count(n)"
            )),
            int(expected.min(7))
        );
    }
    for (one, expected) in [
        ("> 79990", 10),
        ("<= 25", 25),
        (">= 60000", 20_001),
        ("< 9e99", 80_000),
    ] {
        let q = format!("MATCH (n:Item) WHERE n.x {one} RETURN count(n)");
        assert_eq!(count(&q), int(expected), "{one}");
    }
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run(
        "MATCH (n:Item) WHERE n.x > 10 AND n.x < 20001 SET n.x = -n.x",
        &BTreeMap::new(),
    )
    .unwrap();
    let q = "MATCH (n:Item) WHERE n.x >= -20000 AND n.x <= 10 RETURN count(n)";
    assert_eq!(tx.run(q, &BTreeMap::new()).unwrap().rows, int(20_000));
}

#[test]
fn a_list_is_found_by_its_elements() {
    let words =
        |words: &[&str]| Value::List(words.iter().map(|w| Value::Str((*w).into())).collect());
    let long = |start: i64| Value::List((start..start + 300).map(Value::Int).collect());
    let values = [
        words(&["deploy", "api", "deploy"]),
        words(&["api"]),
        words(&[]),
        Value::Null,
        Value::List(vec![
            Value::Null,
            Value::Int(1),
            words(&["deploy"]),
            Value::Bool(true),
        ]),
        Value::List(vec![
            Value::Float(1.0),
            Value::Float(1.5),
            Value::Float(f64::INFINITY),
        ]),
        words(&["api", "deployed"]),
        long(0),
        long(1000),
    ];
    let probes = [
        Value::Str("deploy".into()),
        Value::Str("dep".into()),
        Value::Int(1),
        Value::Float(1.0),
        Value::Float(1.5),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NAN),
        Value::Int(1299),
        Value::Bool(true),
        Value::Null,
        words(&["deploy"]),
    ];
    let ((_a, indexed), (_b, plain)) = (setup(true, &values), setup(false, &values));
    let found = |db: &Database, q: &str, probe: &Value| {
        execute(db, q, &BTreeMap::from([("v".into(), probe.clone())]))
            .unwrap()
            .rows
    };
    let same = |why: &str| {
        for probe in &probes {
            for q in [
                "MATCH (n:Item) WHERE $v IN n.x RETURN n.entity_id ORDER BY n.entity_id",
                "MATCH (n:Item) WHERE $v IN n.x AND n.entity_id > 'item-0001' RETURN count(n)",
                "UNWIND [$v, 'api'] AS v MATCH (n:Item) WHERE v IN n.x RETURN v, n.entity_id ORDER BY v, n.entity_id",
                "MATCH (n:Item) WHERE n.x = $v RETURN n.entity_id ORDER BY n.entity_id",
            ] {
                assert_eq!(found(&indexed, q, probe), found(&plain, q, probe), "{why} {q} {probe:?}");
            }
        }
        brainwire_store::graph::check_invariants(&indexed).unwrap();
    };
    same("written");
    for db in [&indexed, &plain] {
        for q in [
            "MATCH (n:Item {entity_id:'item-0000'}) SET n.x = ['api', 'new']",
            "MATCH (n:Item {entity_id:'item-0001'}) SET n.x = 'deploy'",
            "MATCH (n:Item {entity_id:'item-0001'}) SET n.x = ['deploy']",
            "MATCH (n:Item {entity_id:'item-0006'}) SET n.x = n.x + ['deploy']",
            "MATCH (n:Item {entity_id:'item-0005'}) REMOVE n.x",
            "MATCH (n:Item {entity_id:'item-0007'}) SET n.x = [1]",
            "MATCH (n:Item {entity_id:'item-0008'}) DETACH DELETE n",
        ] {
            execute(db, q, &BTreeMap::new()).unwrap();
            brainwire_store::graph::check_invariants(db).unwrap();
        }
    }
    same("changed");
    // An index from before v0.46 holds no list: the label is scanned.
    let mut catalog = indexed.catalog().unwrap().unwrap();
    let ty = &catalog.node_types[0];
    let count = |ty: &_| {
        let value = Value::Str("deploy".into());
        let mut n = 0;
        let read = brainwire_store::graph::visit_by_list_element(
            &indexed.begin(),
            ty,
            "x",
            &value,
            |_| {
                n += 1;
                Ok::<_, brainwire_store::graph::GraphError>(())
            },
        );
        read.unwrap().then_some(n)
    };
    assert_eq!(count(ty), Some(2));
    catalog.node_types[0].extended_indexes.clear();
    assert_eq!(count(&catalog.node_types[0]), None);
}

#[test]
fn a_common_value_reads_the_label_and_a_rare_one_the_index() {
    let write = "UNWIND range(1, 80000) AS i CREATE (:Item {entity_id: toString(i), x: CASE WHEN i <= 40000 THEN [i % 2, 'k' + toString(i % 1000)] ELSE null END, y: i % 3})";
    let ((_a, indexed), (_b, plain)) = (setup(true, &[]), setup(false, &[]));
    for db in [&indexed, &plain] {
        execute(db, write, &BTreeMap::new()).unwrap();
    }
    let any = |f: &str| format!("MATCH (n:Item) WHERE {f}");
    let id = "toInteger(n.entity_id)";
    for (index, scan) in [
        ("1 IN n.x", format!("{id} <= 40000 AND {id} % 2 = 1")),
        ("'k7' IN n.x", format!("{id} <= 40000 AND {id} % 1000 = 7")),
        ("'none' IN n.x", "false".to_string()),
        ("n.y = 2", format!("{id} % 3 = 2")),
        ("n.y >= 1", format!("{id} % 3 >= 1")),
    ] {
        for end in [
            "RETURN count(n), min(n.entity_id), sum(toInteger(n.entity_id))",
            "RETURN n.entity_id ORDER BY toInteger(n.entity_id) DESC LIMIT 5",
            "WITH n LIMIT 3 RETURN count(n)",
            "WITH n.entity_id AS id ORDER BY id RETURN collect(id)",
        ] {
            let (a, b) = (
                format!("{} {end}", any(index)),
                format!("{} {end}", any(&scan)),
            );
            assert_eq!(
                rows(&indexed, &a, BTreeMap::new()),
                rows(&plain, &b, BTreeMap::new()),
                "{a}"
            );
        }
    } // A scalar where the query wants a list is the same error however common the value is.
    execute(
        &indexed,
        "MATCH (n:Item {entity_id: '9'}) SET n.x = 5",
        &BTreeMap::new(),
    )
    .unwrap();
    for value in ["1", "'k7'"] {
        let q = format!("MATCH (n:Item) WHERE {value} IN n.x RETURN count(n)");
        let error = execute(&indexed, &q, &BTreeMap::new()).unwrap_err();
        assert!(
            error.to_string().contains("IN does not accept integer"),
            "{error}"
        );
    }
}

#[test]
fn a_value_with_no_index_entry_still_sends_a_list_lookup_to_the_scan() {
    let list = Value::List(vec![Value::Str("a".into()), Value::Int(1)]);
    for other in [
        Value::Float(f64::NAN),
        Value::Map(BTreeMap::from([("a".into(), Value::Int(1))])),
    ] {
        let values = [list.clone(), other.clone()];
        let ((_a, indexed), (_b, plain)) = (setup(true, &values), setup(false, &values));
        let q = "MATCH (n:Item) WHERE 'a' IN n.x RETURN n.entity_id";
        let error = |db: &Database| {
            let error = execute(db, q, &BTreeMap::new()).unwrap_err();
            error.to_string()
        };
        assert_eq!(error(&indexed), error(&plain), "{other:?}");
        brainwire_store::graph::check_invariants(&indexed).unwrap();
        // Its entry goes with it.
        for db in [&indexed, &plain] {
            let gone = "MATCH (n:Item {entity_id: 'item-0001'}) SET n.x = []";
            execute(db, gone, &BTreeMap::new()).unwrap();
            assert_eq!(rows(db, q, BTreeMap::new()).len(), 1);
            brainwire_store::graph::check_invariants(db).unwrap();
        }
    }
}

#[test]
fn a_node_is_in_no_indexed_property() {
    let values = [
        Value::List(vec![Value::Int(1)]),
        Value::Int(1),
        Value::Str("a".into()),
    ];
    let ((_a, indexed), (_b, plain)) = (setup(true, &values), setup(false, &values));
    let ((_c, lists), (_d, plain_lists)) = (setup(true, &values[..1]), setup(false, &values[..1]));
    for f in [
        "n.x = m",
        "n.x = [m]",
        "n.x IN [m, 1]",
        "n.x > m",
        "m IN n.x",
        "[m] IN n.x",
    ] {
        let q = format!("MATCH (m:Item) WITH m LIMIT 1 MATCH (n:Item) WHERE {f} RETURN count(n)");
        for (a, b) in [(&indexed, &plain), (&lists, &plain_lists)] {
            let run = |db| {
                let ran = execute(db, &q, &BTreeMap::new());
                ran.map(|r| r.rows).map_err(|e| e.to_string())
            };
            assert_eq!(run(a), run(b), "{q}");
        }
    }
}

#[test]
fn a_list_lookup_gives_way_to_a_better_access() {
    let (_dir, db) = setup(true, &[]);
    let write = "UNWIND range(1, 4000) AS i CREATE (:Item {entity_id: 'i' + toString(10000 + i), x: ['a', 'k' + toString(i), CASE WHEN i > 3000 THEN 'new' ELSE 'old' END], y: i})";
    execute(&db, write, &BTreeMap::new()).unwrap();
    let access = |q: &str| {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let plan = tx.run(&format!("EXPLAIN {q}"), &BTreeMap::new()).unwrap();
        let plan = format!("{:?}", plan.rows);
        let names = [
            "IndexHas(x)",
            "IndexRange(y)",
            "IndexEq(y)",
            "EntityRange",
            "Scan",
        ];
        let found = names.into_iter().find(|name| plan.contains(name));
        found.unwrap_or_else(|| panic!("{plan}"))
    };
    let page = "RETURN n.entity_id ORDER BY n.entity_id LIMIT 5";
    for (q, expected) in [
        ("'a' IN n.x RETURN count(n)".to_string(), "IndexHas(x)"),
        (
            "n.y > 3990 AND 'a' IN n.x RETURN count(n)".into(),
            "IndexRange(y)",
        ),
        // The label in order fills the page long before the index has named every node.
        (format!("'a' IN n.x {page}"), "EntityRange"),
        (format!("'new' IN n.x {page}"), "IndexHas(x)"),
        (format!("'old' IN n.x {page}"), "EntityRange"),
        // The newest rows are the last ids: the index names them at once.
        (format!("n.y > 3000 {page}"), "IndexRange(y)"),
        (format!("'k7' IN n.x {page}"), "IndexHas(x)"),
        (format!("n.y = 7 {page}"), "IndexEq(y)"),
    ] {
        let q = format!("MATCH (n:Item) WHERE {q}");
        assert_eq!(access(&q), expected, "{q}");
    }
    let q = format!("MATCH (n:Item) WHERE 'a' IN n.x AND n.y > 100 {page}");
    let ids: Vec<_> = (101..106)
        .map(|i| vec![Out::Value(Value::Str(format!("i{}", 10000 + i)))])
        .collect();
    assert_eq!(rows(&db, &q, BTreeMap::new()), ids);
    // An index from before v0.46 holds no list.
    let mut catalog = db.catalog().unwrap().unwrap();
    catalog.node_types[0].extended_indexes.clear();
    let mut tx = db.begin();
    let bytes = serde_json::to_vec(&catalog).unwrap();
    tx.put(Cf::Meta, b"catalog".to_vec(), bytes);
    tx.commit().unwrap();
    assert_eq!(
        access("MATCH (n:Item) WHERE 'a' IN n.x RETURN count(n)"),
        "Scan"
    );
}

/// An index keeps the first 256 bytes of a text and a digest: every comparison still answers as
/// a scan does, over texts that differ before, at and after that point, and an index that keeps
/// whole texts (v0.45 and earlier) still answers and stays exact under writes.
#[test]
fn long_texts_answer_as_a_scan_and_stay_small_in_the_index() {
    let head = "a".repeat(255);
    let mut texts: Vec<String> = ["", "a", "\0", "b\u{1}", "a\0a", "zz"]
        .map(String::from)
        .to_vec();
    for end in ["", "\0", "\u{1}", "\u{2}", "a", "b", "\u{e9}", "\u{10ffff}"] {
        for tail in ["", "\0", "\u{1}", "a", "b", "\u{10ffff}"] {
            texts.push(format!("{head}{end}{tail}"));
        }
        texts.push(format!("{head}{end}{}", "long ".repeat(900)));
    }
    let mut values: Vec<Value> = texts.iter().cloned().map(Value::Str).collect();
    values.push(Value::List(vec![values[10].clone(), values[14].clone()]));
    let (_a, indexed) = setup(true, &values);
    let (_b, scan) = setup(false, &values);
    let entries = |db: &Database| db.begin().scan_prefix(Cf::Idx, &[]).unwrap();
    assert!(entries(&indexed).iter().all(|(key, _)| key.len() < 800));

    // The same graph with whole texts in the index, as an older release wrote them.
    let (_c, older) = setup(true, &values);
    let mut catalog = older.catalog().unwrap().unwrap();
    catalog.node_types[0].extended_indexes.clear();
    let mut tx = older.begin();
    let key = tx.scan_prefix(Cf::Meta, b"catalog").unwrap().remove(0).0;
    tx.put(Cf::Meta, key, serde_json::to_vec(&catalog).unwrap());
    for (key, _) in entries(&older) {
        tx.delete(Cf::Idx, key);
    }
    for (i, value) in texts.iter().enumerate() {
        let id = find_by_entity_id(&tx, &format!("item-{i:04}"), None).unwrap()[0];
        let mut key = Vec::new();
        put_u16(&mut key, catalog.node_types[0].id.0);
        put_bytes(&mut key, b"x");
        key.push(b's');
        put_bytes(&mut key, value.as_bytes());
        key.extend(id.0.to_be_bytes());
        tx.put(Cf::Idx, key, vec![]);
    }
    tx.commit().unwrap();

    let same = || {
        for db in [&indexed, &older] {
            brainwire_store::graph::check_invariants(db).unwrap();
            for text in &texts {
                let params = BTreeMap::from([("v".into(), Value::Str(text.clone()))]);
                for test in [
                    "n.x = $v",
                    "n.x IN [$v, 'zz']",
                    "n.x < $v",
                    "n.x <= $v",
                    "n.x > $v",
                    "n.x >= $v",
                    "n.x > 'a' AND n.x < $v",
                    "n.x STARTS WITH $v",
                ] {
                    let q = format!(
                        "MATCH (n:Item) WHERE {test} RETURN n.entity_id ORDER BY n.entity_id"
                    );
                    let expected = rows(&scan, &q, params.clone());
                    assert_eq!(rows(db, &q, params.clone()), expected, "{test} {text:?}");
                }
            }
        }
    };
    same();
    // A long text becomes another with the same head, a short one, and nothing; and back.
    for write in [
        "MATCH (n:Item) WHERE n.entity_id > 'item-0030' AND n.x STARTS WITH 'aaa' SET n.x = n.x + 'q'",
        "MATCH (n:Item) WHERE n.entity_id > 'item-0040' SET n.x = 'short'",
        "MATCH (n:Item) WHERE n.entity_id > 'item-0050' DETACH DELETE n",
        "MATCH (n:Item {x: 'short'}) SET n.x = $v",
    ] {
        for db in [&indexed, &older, &scan] {
            let v = BTreeMap::from([("v".into(), Value::Str(texts[14].clone()))]);
            execute(db, write, &v).unwrap();
        }
        same();
    }
    let member = "MATCH (n:Item) WHERE $v IN n.y RETURN n.entity_id ORDER BY n.entity_id";
    for db in [&indexed, &scan] {
        let lists = "MATCH (n:Item) SET n.y = [n.x, 'k']";
        execute(db, lists, &BTreeMap::new()).unwrap();
        brainwire_store::graph::check_invariants(db).unwrap();
    }
    for text in &texts {
        let params = BTreeMap::from([("v".into(), Value::Str(text.clone()))]);
        let expected = rows(&scan, member, params.clone());
        assert_eq!(rows(&indexed, member, params), expected, "{text:?}");
    }
}
