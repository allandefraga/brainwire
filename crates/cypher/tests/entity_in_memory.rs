use std::{collections::BTreeMap, sync::Arc};

use brainwire_core::{
    acl::{NodeAcl, ReadVisibility},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{
    execute, execute_with_limits, ExecError, ExecutionLimits, Out, QueryMemoryPool,
    QueryTransaction,
};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{find_by_entity_id, merge_node, set_node_acl},
};

fn setup(count: usize) -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Item","properties":[]}],"edges":[]}"#,
    )
    .unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    let mut tx = db.begin();
    for i in 0..count {
        merge_node(
            &mut tx,
            &catalog,
            "Item",
            &format!("item-{i:04}"),
            &BTreeMap::new(),
        )
        .unwrap();
    }
    tx.commit().unwrap();
    (dir, db)
}

fn params(count: usize) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        "ids".into(),
        Value::List(
            (0..count)
                .map(|i| Value::Str(format!("item-{i:04}")))
                .collect(),
        ),
    )])
}

const COUNT: &str = "MATCH (n:Item) WHERE n.entity_id IN $ids RETURN count(n)";

#[test]
fn entity_in_candidates_obey_the_query_pool_and_release_on_failure() {
    let (_dir, db) = setup(1024);
    let pool = Arc::new(QueryMemoryPool::new(300 * 1024));
    let mut tx = QueryTransaction::begin_with_pool(
        &db,
        ExecutionLimits {
            memory_bytes: 1 << 20,
            timeout: None,
        },
        Arc::clone(&pool),
    )
    .unwrap();
    assert!(matches!(
        tx.run(COUNT, &params(1024)),
        Err(ExecError::MemoryPoolExhausted { .. })
    ));
    drop(tx);
    assert_eq!(pool.usage().reserved_bytes, 0);
    assert!(pool.usage().peak_bytes <= 300 * 1024);
    assert_eq!(
        execute(&db, "MATCH (n:Item) RETURN count(n)", &BTreeMap::new())
            .unwrap()
            .rows,
        vec![vec![Out::Value(Value::Int(1024))]]
    );
}

#[test]
fn entity_in_memory_failure_rolls_back_prior_writes() {
    let (_dir, db) = setup(1024);
    let mut tx = QueryTransaction::begin_with_limits(
        &db,
        ExecutionLimits {
            memory_bytes: 300 * 1024,
            timeout: None,
        },
    )
    .unwrap();
    tx.run("CREATE (:Item {entity_id:'pending'})", &BTreeMap::new())
        .unwrap();
    assert!(matches!(
        tx.run(COUNT, &params(1024)),
        Err(ExecError::MemoryLimit { .. })
    ));
    assert!(tx.commit().is_err());
    assert_eq!(
        execute(
            &db,
            "MATCH (n:Item {entity_id:'pending'}) RETURN count(n)",
            &BTreeMap::new()
        )
        .unwrap()
        .rows,
        vec![vec![Out::Value(Value::Int(0))]]
    );
}

#[test]
fn duplicate_and_nonstring_members_preserve_visibility_without_duplicate_rows() {
    let (_dir, db) = setup(3);
    let catalog = db.catalog().unwrap().unwrap();
    let mut tx = db.begin();
    for i in 0..3 {
        let id = find_by_entity_id(
            &tx,
            &format!("item-{i:04}"),
            Some(catalog.node_type("Item").unwrap().id),
        )
        .unwrap()[0];
        let principal = if i == 1 { "bob" } else { "alice" };
        set_node_acl(
            &mut tx,
            id,
            &NodeAcl {
                allow: vec![principal.into()],
                ..Default::default()
            },
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let mut ids = vec![Value::Str("item-0002".into()); 200];
    ids.extend([
        Value::Str("item-0000".into()),
        Value::Str("item-0001".into()),
        Value::Null,
        Value::Int(2),
    ]);
    let input = BTreeMap::from([("ids".into(), Value::List(ids))]);
    let mut reader = QueryTransaction::begin(&db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        reader
            .run(
                "MATCH (n:Item) WHERE n.entity_id IN $ids RETURN n.entity_id ORDER BY n.entity_id",
                &input
            )
            .unwrap()
            .rows,
        vec![
            vec![Out::Value(Value::Str("item-0000".into()))],
            vec![Out::Value(Value::Str("item-0002".into()))]
        ]
    );
    let result = execute_with_limits(
        &db,
        COUNT,
        &BTreeMap::from([(
            "ids".into(),
            Value::List(vec![Value::Str("item-0000".into()); 200]),
        )]),
        ExecutionLimits {
            memory_bytes: 128 * 1024,
            timeout: None,
        },
    )
    .unwrap();
    assert_eq!(result.rows, vec![vec![Out::Value(Value::Int(1))]]);
}

#[test]
fn entity_in_crosses_batches_and_sees_the_transactions_own_writes() {
    let (_dir, db) = setup(3000);
    let mut tx = QueryTransaction::begin(&db).unwrap();
    tx.run("CREATE (:Item {entity_id:'fresh'})", &BTreeMap::new())
        .unwrap();
    tx.run(
        "MATCH (n:Item {entity_id:'item-0007'}) DELETE n",
        &BTreeMap::new(),
    )
    .unwrap();
    // 2,500 stored ids (duplicated), a deleted one, a created one, a missing one.
    let mut ids: Vec<Value> = (0..2500)
        .rev()
        .map(|i| Value::Str(format!("item-{i:04}")))
        .collect();
    ids.extend((0..100).map(|i| Value::Str(format!("item-{i:04}"))));
    ids.extend(["fresh", "missing"].map(|s| Value::Str(s.into())));
    let input = BTreeMap::from([("ids".into(), Value::List(ids))]);
    assert_eq!(
        tx.run(COUNT, &input).unwrap().rows,
        vec![vec![Out::Value(Value::Int(2500))]]
    );
    // 'fresh' exists only in the overlay and sorts before every item id.
    let first = tx
        .run(
            "MATCH (n:Item) WHERE n.entity_id IN $ids RETURN n.entity_id ORDER BY n.entity_id LIMIT 1",
            &input,
        )
        .unwrap();
    assert_eq!(
        first.rows,
        vec![vec![Out::Value(Value::Str("fresh".into()))]]
    );
    // 'item-0007' is deleted in the overlay: asking for it alone finds nothing.
    let gone = BTreeMap::from([(
        "ids".into(),
        Value::List(vec![Value::Str("item-0007".into())]),
    )]);
    assert_eq!(
        tx.run(COUNT, &gone).unwrap().rows,
        vec![vec![Out::Value(Value::Int(0))]]
    );
}

#[test]
fn large_parameter_lists_answer_membership_like_small_ones() {
    let (_dir, db) = setup(1);
    let list = |extra: Option<Value>| {
        let mut items: Vec<Value> = (0..40).map(|i| Value::Str(format!("s{i}"))).collect();
        items.push(Value::Int(7));
        items.extend(extra);
        BTreeMap::from([("l".into(), Value::List(items))])
    };
    // 40 probes of the same list: the first ones scan, the rest use the index.
    let ask = |input: &BTreeMap<String, Value>, probe: &str| {
        let rows = execute(
            &db,
            &format!("UNWIND range(1, 40) AS i RETURN {probe} IN $l AS r"),
            input,
        )
        .unwrap()
        .rows;
        assert!(rows.windows(2).all(|w| w[0] == w[1]), "{probe}");
        rows[..1].to_vec()
    };
    let plain = list(None);
    let with_null = list(Some(Value::Null));
    let value = |v: Value| vec![vec![Out::Value(v)]];
    assert_eq!(ask(&plain, "'s39'"), value(Value::Bool(true)));
    assert_eq!(ask(&plain, "'nope'"), value(Value::Bool(false)));
    assert_eq!(ask(&plain, "7"), value(Value::Bool(true)));
    assert_eq!(ask(&with_null, "'s3'"), value(Value::Bool(true)));
    assert_eq!(ask(&with_null, "'nope'"), value(Value::Null));
}

#[test]
fn two_large_parameter_lists_and_a_parallel_scan_agree_with_a_linear_scan() {
    // Enough nodes for a parallel label scan; each node probes two big lists,
    // more than IN_SET_PROBES times, so both indexes get built.
    let (_dir, db) = setup(60_000);
    let list = |step: usize| {
        Value::List(
            (0..60_000)
                .step_by(step)
                .map(|i| Value::Str(format!("item-{i:04}")))
                .chain([Value::Int(1)])
                .collect(),
        )
    };
    let input = BTreeMap::from([("x".into(), list(3)), ("y".into(), list(5))]);
    let count = |q: &str| execute(&db, q, &input).unwrap().rows;
    // multiples of 3 and of 5 below 60,000: 20,000 and 12,000; both: 4,000.
    let both =
        count("MATCH (n:Item) WHERE n.entity_id IN $x AND n.entity_id IN $y RETURN count(n)");
    assert_eq!(both, vec![vec![Out::Value(Value::Int(4_000))]]);
    let either =
        count("MATCH (n:Item) WHERE n.entity_id IN $x OR n.entity_id IN $y RETURN count(n)");
    assert_eq!(either, vec![vec![Out::Value(Value::Int(28_000))]]);
    // A non-indexed property keeps the scan: same answer through the hash path.
    let via_prop = count("MATCH (n:Item) WHERE n.entity_id + '' IN $x RETURN count(n)");
    assert_eq!(via_prop, vec![vec![Out::Value(Value::Int(20_000))]]);
}

#[test]
fn the_in_index_is_an_optional_cache_charged_when_the_budget_allows_it() {
    let (_dir, db) = setup(1);
    let ids = Value::List(
        (0..200_000)
            .map(|i| Value::Str(format!("member-{i:07}")))
            .collect(),
    );
    let input = BTreeMap::from([("l".into(), ids)]);
    let query = |n: u32| {
        format!(
            "UNWIND range(1, {n}) AS i RETURN count(CASE WHEN 'member-0000007' IN $l THEN 1 END)"
        )
    };
    let count = |n: i64| vec![vec![Out::Value(Value::Int(n))]];
    let limits = |memory_bytes| ExecutionLimits {
        memory_bytes,
        timeout: None,
    };
    // A budget that fits the parameter but not the index: the query still
    // answers, by scanning, exactly as without the index.
    for n in [10, 200] {
        let rows = execute_with_limits(&db, &query(n), &input, limits(52 << 20))
            .unwrap()
            .rows;
        assert_eq!(rows, count(n.into()));
    }
    // With room, the index is built and charged (48 bytes per member, kept
    // for the query): the pool peak rises by at least that.
    let peak = |n: u32| {
        let pool = Arc::new(QueryMemoryPool::new(1 << 30));
        let mut tx =
            QueryTransaction::begin_with_pool(&db, limits(256 << 20), Arc::clone(&pool)).unwrap();
        assert_eq!(tx.run(&query(n), &input).unwrap().rows, count(n.into()));
        drop(tx);
        pool.usage().peak_bytes
    };
    let (scan, indexed) = (peak(10), peak(200));
    assert!(indexed >= scan + 200_000 * 48, "{scan} -> {indexed}");
}
