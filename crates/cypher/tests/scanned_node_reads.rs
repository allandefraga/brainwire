//! Label scans decode property and visibility reads from the value the scan
//! already holds. Every query here is answered twice: by a label scan (that
//! path) and by point reads of each node by entity id (the row read path),
//! for an unrestricted and an ACL-restricted reader, with NULL properties,
//! at the parallel-scan threshold, and (unrestricted: visibility-restricted
//! transactions are read-only) with staged writes in the same transaction.
use brainwire_core::{acl::ReadVisibility, schema::GraphMapping, value::Value};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

const NODES: i64 = 50_000; // the parallel label-scan threshold

fn setup() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Item","properties":["n","tag","w"]},
            {"label":"Bin","properties":["k"]}],
            "edges":[{"type":"IN","from":{"label":"Item"},"to":{"label":"Bin"}}]}"#,
    )
    .unwrap();
    db.apply_ontology(&mapping).unwrap();
    let run = |q: &str| execute(&db, q, &BTreeMap::new()).unwrap();
    run("UNWIND range(0, 9) AS k CREATE (:Bin {entity_id: 'bin' + toString(k), k: k})");
    run(&format!(
        "UNWIND range(0, {}) AS i CREATE (:Item {{entity_id: 'item' + toString(i), n: i, \
         tag: CASE WHEN i % 3 = 0 THEN null ELSE 't' + toString(i % 7) END, \
         w: CASE WHEN i % 5 = 0 THEN null ELSE toFloat(i % 11) / 4 END}})",
        NODES - 1
    ));
    run("MATCH (i:Item), (b:Bin) WHERE i.n < 2000 AND i.n % 10 = b.k CREATE (i)-[:IN]->(b)");
    // Every fourth node is readable by alice; the rest have no ACL entry or another principal.
    let acl = |offset: i64, principal: &str| {
        let rows: Vec<Value> = (offset..NODES)
            .step_by(4)
            .map(|i| {
                Value::Map(BTreeMap::from([
                    ("label".into(), Value::Str("Item".into())),
                    ("entityId".into(), Value::Str(format!("item{i}"))),
                    (
                        "allow".into(),
                        Value::List(vec![Value::Str(principal.into())]),
                    ),
                ]))
            })
            .collect();
        for batch in rows.chunks(10_000) {
            let params = BTreeMap::from([("rows".into(), Value::List(batch.to_vec()))]);
            let q = "CALL db.setNodeAcls($rows) YIELD updated RETURN updated";
            execute(&db, q, &params).unwrap();
        }
    };
    acl(0, "alice");
    acl(1, "bob");
    (dir, db)
}

fn sorted(rows: Vec<Vec<Out>>) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

/// Run `queries` in one transaction, after `staged` writes in that same transaction.
fn answers(
    db: &Database,
    visibility: Option<ReadVisibility>,
    staged: Option<&str>,
    queries: &[String],
) -> Vec<Vec<String>> {
    let mut tx = QueryTransaction::begin(db).unwrap();
    if let Some(policy) = visibility {
        tx = tx.with_read_visibility(policy).unwrap();
    }
    let access = QueryAccess {
        write: staged.is_some(),
        instance_admin: false,
    };
    if let Some(write) = staged {
        tx.run_with_access(write, &BTreeMap::new(), access).unwrap();
    }
    let out = queries
        .iter()
        .map(|q| {
            sorted(
                tx.run_with_access(q, &BTreeMap::new(), access)
                    .unwrap()
                    .rows,
            )
        })
        .collect();
    tx.rollback();
    out
}

#[test]
fn scanned_values_answer_like_point_reads() {
    let (_dir, db) = setup();
    let alice = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    // `{scan}` is a label scan; `{point}` reaches the same nodes by entity id.
    let scan = "MATCH (n:Item)";
    let point = format!(
        "UNWIND [i IN range(0, {}) | 'item' + toString(i)] AS id MATCH (n:Item {{entity_id: id}})",
        NODES + 5
    );
    let shapes = [
        "RETURN n.entity_id, n.n, n.tag, n.w, n.acl_allow",
        "WHERE n.tag = 't3' AND n.w IS NULL RETURN n.n",
        "RETURN n.tag AS tag, count(*) AS c, sum(n.n) AS s",
        "RETURN avg(n.w), min(n.w), max(n.w), min(n.n), max(n.n)",
        "WITH n ORDER BY n.n DESC LIMIT 20 RETURN n.entity_id, n.tag",
        "MATCH (n)-[:IN]->(b:Bin) RETURN n.tag, b.k, count(*)",
    ];
    let scans: Vec<String> = shapes.iter().map(|s| format!("{scan} {s}")).collect();
    let points: Vec<String> = shapes.iter().map(|s| format!("{point} {s}")).collect();
    let staged = "MATCH (n:Item) WHERE n.n % 1000 = 7 SET n.tag = 'staged', n.w = null \
                  WITH count(*) AS c CREATE (:Item {entity_id: 'item50003', n: -1, tag: 'staged'})";
    for (visibility, write) in [(None, None), (None, Some(staged)), (Some(alice), None)] {
        let by_scan = answers(&db, visibility.clone(), write, &scans);
        let by_point = answers(&db, visibility.clone(), write, &points);
        for ((query, scan), point) in scans.iter().zip(&by_scan).zip(&by_point) {
            assert_eq!(
                scan, point,
                "{query} visibility={visibility:?} staged={write:?}"
            );
        }
        assert!(by_scan[0].len() >= (NODES / 4) as usize, "{visibility:?}");
    }
}

/// Nodes bound by an entity-id lookup or an expansion read their row once per
/// binding after the first bindings show repeated reads. Each query here is
/// answered by the streaming pipeline (the binding path) and by the same
/// match whose properties are read after an `ORDER BY` barrier, where no
/// binding is current (the per-property point reads of before).
#[test]
fn bound_node_reads_answer_like_point_reads() {
    let (_dir, db) = setup();
    let alice = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    let ids = "UNWIND [i IN range(0, 3000) | 'item' + toString(i % 2900)] + ['missing'] AS id \
               MATCH (n:Item {entity_id: id})";
    let hop = "MATCH (b:Bin {entity_id: 'bin3'})<-[:IN]-(n)";
    let projection = "n.entity_id, n.n, n.tag, n.w, n.acl_allow, n";
    let mut queries = vec![];
    for anchor in [ids, hop] {
        queries.push(format!("{anchor} RETURN {projection}"));
        queries.push(format!(
            "{anchor} WITH n ORDER BY id(n) RETURN {projection}"
        ));
        queries.push(format!("{anchor} WHERE n.tag = 't3' RETURN n.n, n.w"));
        queries.push(format!(
            "{anchor} WITH n ORDER BY id(n) WITH n WHERE n.tag = 't3' RETURN n.n, n.w"
        ));
    }
    let staged = "MATCH (n:Item) WHERE n.n < 2000 AND n.n % 7 = 0 SET n.tag = 't3', n.w = null";
    for (visibility, write) in [(None, None), (None, Some(staged)), (Some(alice), None)] {
        let answers = answers(&db, visibility.clone(), write, &queries);
        for pair in answers.chunks(2).zip(queries.chunks(2)) {
            let (answer, query) = pair;
            assert_eq!(answer[0], answer[1], "{query:?} {visibility:?} {write:?}");
            // Bins carry no ACL, so a restricted reader cannot anchor on one.
            let hidden_anchor = visibility.is_some() && query[0].starts_with("MATCH (b:Bin");
            assert_eq!(
                answer[0].is_empty(),
                hidden_anchor,
                "{query:?} {visibility:?}"
            );
        }
    }
    // A SET in the same statement is read back after it.
    let mut tx = QueryTransaction::begin(&db).unwrap();
    let access = QueryAccess {
        write: true,
        instance_admin: false,
    };
    let rows = tx
        .run_with_access(
            &format!("{ids} SET n.w = 7.5 RETURN n.entity_id, n.w, n.n"),
            &BTreeMap::new(),
            access,
        )
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 3001);
    assert!(rows
        .iter()
        .all(|row| row[1] == Out::Value(Value::Float(7.5))));
    tx.rollback();
}
