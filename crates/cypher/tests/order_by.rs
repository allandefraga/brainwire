use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping =
        serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json")).unwrap();
    db.apply_ontology(&mapping).unwrap();
    (dir, db)
}

fn rows(db: &Database, query: &str) -> Vec<Vec<Out>> {
    execute(db, query, &BTreeMap::new()).unwrap().rows
}

fn s(v: &str) -> Out {
    Out::Value(Value::Str(v.into()))
}

fn i(v: i64) -> Out {
    Out::Value(Value::Int(v))
}

#[test]
fn order_skip_and_limit_page_a_label() {
    let (_dir, db) = setup();
    let params = BTreeMap::from([(
        "rows".into(),
        Value::List(
            (0..300)
                .map(|n| {
                    Value::Map(BTreeMap::from([
                        ("id".into(), Value::Str(format!("c{n:03}"))),
                        ("seg".into(), Value::Str(format!("s{}", n % 3))),
                    ]))
                })
                .collect(),
        ),
    )]);
    execute(
        &db,
        "UNWIND $rows AS r MERGE (c:Customer {entity_id: r.id}) SET c.segment = r.seg",
        &params,
    )
    .unwrap();
    // A sorted page from a scan, past a cursor: the top-k is trimmed while walking.
    assert_eq!(
        rows(&db, "MATCH (c:Customer) WHERE c.entity_id > 'c100' RETURN c.entity_id ORDER BY c.entity_id LIMIT 3"),
        vec![vec![s("c101")], vec![s("c102")], vec![s("c103")]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Customer) RETURN c.entity_id AS id ORDER BY id DESC SKIP 1 LIMIT 2"
        ),
        vec![vec![s("c298")], vec![s("c297")]]
    );
    // A column that takes the name of the node is what ORDER BY reads.
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Customer) WHERE c.entity_id < 'c004'
             WITH {entity_id: 'z' + c.segment} AS c ORDER BY c.entity_id DESC LIMIT 1 RETURN c.entity_id"
        ),
        vec![vec![s("zs2")]]
    );
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Customer) WITH {entity_id: c.segment} AS c ORDER BY c.entity_id LIMIT 2 RETURN c.entity_id"
        ),
        vec![vec![s("s0")], vec![s("s0")]]
    );
    // Grouped counts sort by their alias; nulls sort last ascending.
    assert_eq!(
        rows(
            &db,
            "MATCH (c:Customer) RETURN c.segment AS seg, count(*) AS n ORDER BY seg DESC LIMIT 2"
        ),
        vec![vec![s("s2"), i(100)], vec![s("s1"), i(100)]]
    );
    assert_eq!(
        rows(&db, "UNWIND [3, null, 1, 'x'] AS v RETURN v ORDER BY v"),
        vec![
            vec![s("x")],
            vec![i(1)],
            vec![i(3)],
            vec![Out::Value(Value::Null)]
        ]
    );
    assert_eq!(
        rows(&db, "UNWIND [1, 2, 3] AS v RETURN v SKIP 2"),
        vec![vec![i(3)]]
    );
}

#[test]
fn a_sorted_page_of_whole_nodes_projects_only_the_kept_rows() {
    let (_dir, db) = setup();
    let params = BTreeMap::from([(
        "rows".into(),
        Value::List(
            (0..2000)
                .map(|n| {
                    Value::Map(BTreeMap::from([
                        ("id".into(), Value::Str(format!("n{n:04}"))),
                        ("name".into(), Value::Str("x".repeat(200))),
                    ]))
                })
                .collect(),
        ),
    )]);
    execute(
        &db,
        "UNWIND $rows AS r MERGE (c:Customer {entity_id: r.id}) SET c.name = r.name",
        &params,
    )
    .unwrap();
    let out = rows(
        &db,
        "MATCH (c:Customer) WHERE c.entity_id > 'n1000' RETURN c.entity_id AS id, c ORDER BY id LIMIT 2",
    );
    assert_eq!(out.len(), 2);
    assert_eq!(out[0][0], s("n1001"));
    assert!(
        matches!(&out[1][1], Out::Node(n) if n.props["entity_id"] == Value::Str("n1002".into()))
    );
}

/// A node made without an id has none to show: null, after every text, also after those that do
/// not begin with an ASCII letter.
#[test]
fn a_page_by_entity_id_has_the_nodes_without_one_last() {
    let (_dir, db) = setup();
    let ids = ["a", "z", "\u{7f}", "é", "日本"];
    for id in ids.iter().rev() {
        rows(&db, &format!("CREATE (:Customer {{entity_id: '{id}'}})"));
        rows(&db, "CREATE (:Customer {name: 'none'})");
    }
    let page = |query: &str| -> Vec<Out> {
        let query = format!("MATCH (c:Customer) {query}");
        rows(&db, &query)
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect()
    };
    let none = || Out::Value(Value::Null);
    let all: Vec<Out> = ids
        .map(s)
        .into_iter()
        .chain((0..5).map(|_| none()))
        .collect();
    for limit in 1..=10 {
        for (skip, by) in [
            (0, "c.entity_id"),
            (2, "c.entity_id"),
            (0, "c.entity_id + ''"),
        ] {
            let query = format!("RETURN c.entity_id ORDER BY {by} SKIP {skip} LIMIT {limit}");
            let want: Vec<&Out> = all.iter().skip(skip).take(limit).collect();
            assert_eq!(page(&query).iter().collect::<Vec<_>>(), want, "{query}");
        }
    }
    for (test, want) in [
        ("c.entity_id > 'b'", &all[1..5]),
        ("c.entity_id > 'b' AND c.entity_id < '日'", &all[1..4]),
        ("c.entity_id >= 'é'", &all[3..5]),
        ("c.entity_id STARTS WITH 'é'", &all[3..4]),
        ("c.entity_id <= '~'", &all[..2]),
        ("c.entity_id IS NULL", &all[5..]),
    ] {
        let query = format!("WHERE {test} RETURN c.entity_id ORDER BY c.entity_id LIMIT 9");
        assert_eq!(page(&query), want, "{query}");
    }
}

/// A row that ORDER BY puts past the page is dropped before its other columns are read. The page
/// must be the head of the whole answer, and a column that fails on such a row must still fail.
#[test]
fn a_page_is_the_head_of_the_whole_answer() {
    let (_dir, db) = setup();
    execute(
        &db,
        "UNWIND range(0, 999) AS i CREATE (c:Customer {entity_id: 'c' + right('00' + toString(i), 3)})
         SET c.segment = 's' + toString((i * 7919) % 13), c.name = CASE WHEN i % 5 = 0 THEN null ELSE 'n' + toString(i % 50) END",
        &BTreeMap::new(),
    )
    .unwrap();
    for query in [
        "MATCH (c:Customer) RETURN c.entity_id AS id, c.name AS name, coalesce(c.name, c.segment) AS x ORDER BY c.segment DESC, c.name",
        "MATCH (c:Customer) RETURN c.name AS name, c.segment AS s, c.entity_id AS id ORDER BY s, id DESC",
        // Ties: rows equal in every key keep the order of the scan.
        "MATCH (c:Customer) RETURN c.entity_id AS id ORDER BY c.segment",
        // A column takes the name of the node, and the others still read the node.
        "MATCH (c:Customer) RETURN c.segment AS c, c.entity_id AS id ORDER BY c DESC",
        "MATCH (c:Customer) WITH c.segment AS c, c.name AS n, c AS node ORDER BY c, n RETURN c, n, node.entity_id",
        "MATCH (c:Customer) RETURN c.entity_id AS id, c.name AS n ORDER BY size(c.segment) DESC, right(id, 1)",
    ] {
        let page = |skip: usize, limit: usize| {
            let clause = format!(" SKIP {skip} LIMIT {limit}");
            match query.strip_suffix(" RETURN c, n, node.entity_id") {
                Some(with) => format!("{with}{clause} RETURN c, n, node.entity_id"),
                None => format!("{query}{clause}"),
            }
        };
        let all = rows(&db, query);
        assert_eq!(all.len(), 1000);
        for (skip, limit) in [(0, 1), (0, 7), (5, 40), (300, 100), (990, 50)] {
            let end = (skip + limit).min(1000);
            assert_eq!(rows(&db, &page(skip, limit)), all[skip..end], "{query} {skip} {limit}");
        }
        assert!(rows(&db, &page(0, 0)).is_empty());
    }
    // Only the last customer, which no page of five holds, makes the column fail.
    let failing = "MATCH (c:Customer) RETURN c.entity_id AS id, 1 / (CASE c.entity_id WHEN 'c999' THEN 0 ELSE 1 END) AS x ORDER BY id LIMIT 5";
    let failing = failing.replace("ORDER BY id", "ORDER BY c.segment + id");
    assert!(execute(&db, &failing, &BTreeMap::new()).is_err());
}
