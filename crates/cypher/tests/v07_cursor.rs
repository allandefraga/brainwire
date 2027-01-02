use brainwire_core::{
    acl::{NodeAcl, ReadVisibility},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{execute, ExecError, ExecutionLimits, Out, QueryTransaction};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{find_by_entity_id, set_node_acl},
};
use std::collections::BTreeMap;

const DOCS: usize = 1_503;
const PAGE_SIZE: usize = 200;

fn visible(index: usize) -> bool {
    !index.is_multiple_of(3) && !index.is_multiple_of(17) && !index.is_multiple_of(19)
}

fn id(index: usize) -> String {
    format!("row-{index:05}")
}

fn setup() -> (tempfile::TempDir, Database) {
    let directory = tempfile::tempdir().unwrap();
    let database =
        Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Doc","properties":[]},{"label":"Noise","properties":[]}],"edges":[]}"#,
    )
    .unwrap();
    database.apply_ontology(&mapping).unwrap();
    let rows = Value::List((0..DOCS).map(|index| Value::Str(id(index))).collect());
    execute(
        &database,
        "UNWIND $ids AS identity CREATE (:Doc {entity_id:identity}), (:Noise {entity_id:identity})",
        &BTreeMap::from([("ids".into(), rows)]),
    )
    .unwrap();
    execute(
        &database,
        "CREATE (:Noise {entity_id:'zz-noise-only'})",
        &BTreeMap::new(),
    )
    .unwrap();
    let catalog = database.catalog().unwrap().unwrap();
    let doc_type = catalog.node_type("Doc").unwrap().id;
    let noise_type = catalog.node_type("Noise").unwrap().id;
    let mut transaction = database.begin();
    for index in 0..DOCS {
        let identity = id(index);
        let noise = find_by_entity_id(&transaction, &identity, Some(noise_type)).unwrap()[0];
        set_node_acl(
            &mut transaction,
            noise,
            &NodeAcl {
                allow: vec!["alice".into()],
                ..Default::default()
            },
        )
        .unwrap();
        if index.is_multiple_of(19) {
            continue;
        }
        let doc = find_by_entity_id(&transaction, &identity, Some(doc_type)).unwrap()[0];
        set_node_acl(
            &mut transaction,
            doc,
            &NodeAcl {
                allow: vec![if index.is_multiple_of(3) {
                    "bob"
                } else {
                    "alice"
                }
                .into()],
                deny: if index.is_multiple_of(17) {
                    vec!["alice".into()]
                } else {
                    vec![]
                },
                ..Default::default()
            },
        )
        .unwrap();
    }
    let noise = find_by_entity_id(&transaction, "zz-noise-only", Some(noise_type)).unwrap()[0];
    set_node_acl(
        &mut transaction,
        noise,
        &NodeAcl {
            allow: vec!["alice".into()],
            ..Default::default()
        },
    )
    .unwrap();
    transaction.commit().unwrap();
    (directory, database)
}

fn restricted(database: &Database, query: &str, params: &BTreeMap<String, Value>) -> Vec<Vec<Out>> {
    let mut transaction = QueryTransaction::begin(database)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        })
        .unwrap();
    let rows = transaction.run(query, params).unwrap().rows;
    assert_eq!(transaction.commit().unwrap(), None);
    rows
}

fn page(database: &Database, after: &str) -> Vec<String> {
    restricted(
        database,
        "MATCH (n:Doc) WHERE n.entity_id > $after RETURN n.entity_id AS id ORDER BY n.entity_id LIMIT 200",
        &BTreeMap::from([("after".into(), Value::Str(after.into()))]),
    )
    .into_iter()
    .map(|row| match row.as_slice() {
        [Out::Value(Value::Str(identity))] => identity.clone(),
        other => panic!("unexpected cursor row: {other:?}"),
    })
    .collect()
}

#[test]
fn acl_seek_pages_preserve_order_visibility_and_complete_cardinality() {
    let (_directory, database) = setup();
    let expected: Vec<_> = (0..DOCS).filter(|index| visible(*index)).map(id).collect();
    assert!(expected.len() > PAGE_SIZE * 3);
    assert_eq!(
        restricted(&database, "MATCH (n:Doc) RETURN count(n)", &BTreeMap::new()),
        vec![vec![Out::Value(Value::Int(expected.len() as i64))]]
    );
    let mut after = String::new();
    let mut actual = vec![];
    let mut sizes = vec![];
    loop {
        let next = page(&database, &after);
        assert!(next.len() <= PAGE_SIZE);
        assert!(next.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(next.iter().all(|identity| identity > &after));
        sizes.push(next.len());
        if next.is_empty() {
            break;
        }
        after = next.last().unwrap().clone();
        actual.extend(next);
        assert!(
            actual.len() <= expected.len(),
            "cursor repeated or leaked rows"
        );
    }
    assert_eq!(actual, expected);
    assert_eq!(&sizes[..3], &[PAGE_SIZE; 3]);
    assert_eq!(sizes.last(), Some(&0));
}

#[test]
fn acl_seek_skips_hidden_boundaries_and_same_ids_in_other_labels() {
    let (_directory, database) = setup();
    let after = id(1_002);
    assert!(!visible(1_002));
    let expected: Vec<_> = (1_003..DOCS)
        .filter(|index| visible(*index))
        .map(id)
        .take(PAGE_SIZE)
        .collect();
    assert_eq!(page(&database, &after), expected);
    assert!(page(&database, &id(DOCS - 1)).is_empty());
}

#[test]
fn unlabelled_limit_zero_and_ordered_skip_keep_visible_rows() {
    let (_directory, database) = setup();
    let query = "MATCH (n) RETURN elementId(n) AS identity ORDER BY identity";
    let all = restricted(&database, query, &BTreeMap::new());
    assert!(all.len() > 401);
    assert!(restricted(&database, &format!("{query} LIMIT 0"), &BTreeMap::new()).is_empty());
    assert_eq!(
        restricted(&database, &format!("{query} LIMIT 1"), &BTreeMap::new()),
        all[..1]
    );
    assert_eq!(
        restricted(
            &database,
            &format!("{query} SKIP 201 LIMIT 200"),
            &BTreeMap::new()
        ),
        all[201..401]
    );
}

#[test]
fn unlabelled_limit_does_not_materialize_a_later_large_node() {
    let directory = tempfile::tempdir().unwrap();
    let database =
        Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"ASmall","properties":[]},{"label":"ZLarge","properties":["payload"]}],"edges":[]}"#,
    )
    .unwrap();
    database.apply_ontology(&mapping).unwrap();
    execute(
        &database,
        "CREATE (:ASmall {entity_id:'first'}), (:ZLarge {entity_id:'later',payload:$payload})",
        &BTreeMap::from([("payload".into(), Value::Str("x".repeat(1 << 20)))]),
    )
    .unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 8_192,
        timeout: None,
    };
    let mut transaction = QueryTransaction::begin_with_limits(&database, limits).unwrap();
    let first = transaction
        .run("MATCH (n) RETURN n LIMIT 1", &BTreeMap::new())
        .unwrap();
    assert!(
        matches!(first.rows.as_slice(), [row] if matches!(row.as_slice(), [Out::Node(node)] if node.label == "ASmall"))
    );
    transaction.commit().unwrap();
    let mut transaction = QueryTransaction::begin_with_limits(&database, limits).unwrap();
    assert!(transaction
        .run("MATCH (n) RETURN n LIMIT 0", &BTreeMap::new())
        .unwrap()
        .rows
        .is_empty());
    transaction.commit().unwrap();
    let mut transaction = QueryTransaction::begin_with_limits(&database, limits).unwrap();
    assert!(matches!(
        transaction.run("MATCH (n) RETURN n SKIP 1 LIMIT 1", &BTreeMap::new()),
        Err(ExecError::MemoryLimit { .. })
    ));
}

fn int(out: &Out) -> i64 {
    match out {
        Out::Value(Value::Int(value)) => *value,
        other => panic!("unexpected number: {other:?}"),
    }
}

#[test]
fn pages_by_node_id_match_a_full_sort_with_acl_filters_and_deletes() {
    // A restricted reader is shown ids that are not in storage order: its pages come from a
    // sort, and only the other caller's read the range.
    pages_by_node_id(restricted, false);
    pages_by_node_id(
        |database, query, params| {
            let mut all = QueryTransaction::begin(database).unwrap();
            all.run(query, params).unwrap().rows
        },
        true,
    );
}

fn pages_by_node_id(
    ask: impl Fn(&Database, &str, &BTreeMap<String, Value>) -> Vec<Vec<Out>>,
    range: bool,
) {
    let (_directory, database) = setup();
    for (filter, order) in [
        ("id(n) > $after", "id(n)"),
        ("$after < id(n) AND n.entity_id ENDS WITH '4'", "i"),
        ("id(n) >= $after + 1", "i"),
    ] {
        let all = ask(
            &database,
            &format!(
                "MATCH (n:Doc) WHERE {filter} RETURN id(n) AS i, n.entity_id AS e ORDER BY {order}"
            ),
            &BTreeMap::from([("after".into(), Value::Int(-1))]),
        );
        let query = format!(
            "MATCH (n:Doc) WHERE {filter} RETURN id(n) AS i, n.entity_id AS e ORDER BY {order} LIMIT 70"
        );
        let plan = format!(
            "{:?}",
            ask(
                &database,
                &format!("EXPLAIN {query}"),
                &BTreeMap::from([("after".into(), Value::Int(-1))])
            )
        );
        assert_eq!(plan.contains("IdRange"), range, "{plan}");
        let (mut after, mut seen) = (-1, vec![]);
        loop {
            let rows = ask(
                &database,
                &query,
                &BTreeMap::from([("after".into(), Value::Int(after))]),
            );
            let Some(last) = rows.last() else { break };
            after = int(&last[0]);
            seen.extend(rows);
        }
        assert!(seen.len() > 70);
        assert_eq!(seen, all);
    }
    // The last row of a page, the next one and an earlier one are deleted before the next page.
    let page = |after: i64| {
        ask(
            &database,
            "MATCH (n:Doc) WHERE id(n) > $after RETURN id(n) AS i, n.entity_id AS e ORDER BY i LIMIT 70",
            &BTreeMap::from([("after".into(), Value::Int(after))]),
        )
        .into_iter()
        .map(|mut row| (int(&row[0]), row.remove(1)))
        .collect::<Vec<_>>()
    };
    let entity = |row: &(i64, Out)| match &row.1 {
        Out::Value(id) => id.clone(),
        other => panic!("unexpected entity id: {other:?}"),
    };
    let first = page(-1);
    let second = page(first[69].0);
    execute(
        &database,
        "UNWIND $ids AS e MATCH (n:Doc {entity_id: e}) DETACH DELETE n",
        &BTreeMap::from([(
            "ids".into(),
            Value::List([&first[3], &first[69], &second[0]].map(entity).to_vec()),
        )]),
    )
    .unwrap();
    assert_eq!(page(first[69].0)[..69], second[1..]);
    // Past the label, and bounds that are not numbers: what the filter says.
    assert!(page(i64::MAX).is_empty());
    for bound in [Value::Null, Value::Str("a".into())] {
        assert!(ask(
            &database,
            "MATCH (n:Doc) WHERE id(n) > $after RETURN id(n) AS i ORDER BY i LIMIT 5",
            &BTreeMap::from([("after".into(), bound)]),
        )
        .is_empty());
    }
}

#[test]
fn a_page_by_node_id_sees_its_own_writes_and_takes_an_optional_hop() {
    let directory = tempfile::tempdir().unwrap();
    let database =
        Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"T","properties":[]},{"label":"U","properties":[]}],
            "edges":[{"type":"BY","from":{"label":"T"},"to":{"label":"U"},"properties":[]}]}"#,
    )
    .unwrap();
    database.apply_ontology(&mapping).unwrap();
    let none = BTreeMap::new();
    execute(
        &database,
        "UNWIND range(0, 99) AS i CREATE (t:T {entity_id: toString(i)}) WITH t, i WHERE i % 2 = 0 \
         CREATE (t)-[:BY]->(:U {entity_id: toString(i)})",
        &none,
    )
    .unwrap();
    let mut open = QueryTransaction::begin(&database).unwrap();
    open.run("CREATE (:T {entity_id: 'mine'})", &none).unwrap();
    let hop = |limit: usize| {
        format!(
            "MATCH (t:T) WHERE id(t) > -1 WITH t ORDER BY id(t) LIMIT {limit} \
             OPTIONAL MATCH (t)-[:BY]->(u:U) RETURN count(t) AS t, count(u.entity_id) AS u"
        )
    };
    let counts = |row: &[Out]| (int(&row[0]), int(&row[1]));
    assert_eq!(counts(&open.run(&hop(11), &none).unwrap().rows[0]), (11, 6));
    assert_eq!(
        counts(&open.run(&hop(1000), &none).unwrap().rows[0]),
        (101, 50)
    );
    let last = open
        .run(
            "MATCH (t:T) RETURN t.entity_id AS e ORDER BY id(t) SKIP 99 LIMIT 5",
            &none,
        )
        .unwrap();
    assert_eq!(last.rows.len(), 2);
    assert_eq!(last.rows[1], vec![Out::Value(Value::Str("mine".into()))]);
}
