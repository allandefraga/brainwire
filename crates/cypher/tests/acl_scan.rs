//! A restricted reader's label scan reads ACL rows beside the node rows and caches each
//! distinct row's decision per policy: answers must match a per-node judgment, on the
//! sequential and the parallel (large label) path, across policies on one thread.
use brainwire_core::acl::NodeAcl;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecError, ExecutionLimits, Out, QueryTransaction, ReadVisibility};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::graph::{merge_node, set_node_acl};
use std::collections::BTreeMap;

fn count(db: &Database, principals: &[&str], query: &str) -> i64 {
    let mut tx = QueryTransaction::begin(db)
        .unwrap()
        .with_read_visibility(ReadVisibility {
            principals: principals.iter().map(|p| p.to_string()).collect(),
            ..ReadVisibility::default()
        })
        .unwrap();
    match tx.run(query, &BTreeMap::new()).unwrap().rows.as_slice() {
        [row] => match row.as_slice() {
            [Out::Value(Value::Int(n))] => *n,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

#[test]
fn restricted_scans_match_per_node_acls_on_small_and_large_labels() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let catalog = db
        .apply_ontology(
            &serde_json::from_str(
                r#"{"version":"1","nodes":[{"label":"Small","properties":["n"]},{"label":"Large","properties":["n"]}]}"#,
            )
            .unwrap(),
        )
        .unwrap();
    let acl = |allow: &[&str]| NodeAcl {
        allow: allow.iter().map(|p| p.to_string()).collect(),
        ..NodeAcl::default()
    };
    // Every third node alice, every third bob, the rest both; every 7th has no ACL row.
    let (mut alice, mut bob) = (BTreeMap::<&str, i64>::new(), BTreeMap::<&str, i64>::new());
    for (label, nodes) in [("Small", 300), ("Large", 60_000)] {
        for first in (0..nodes).step_by(5_000) {
            let mut tx = db.begin();
            for i in first..(first + 5_000).min(nodes) {
                let id = merge_node(
                    &mut tx,
                    &catalog,
                    label,
                    &format!("{label}{i}"),
                    &BTreeMap::from([("n".into(), Value::Int(i))]),
                )
                .unwrap();
                if i % 7 == 0 {
                    continue;
                }
                let who: &[&str] = match i % 3 {
                    _ if i < 5 => &["alice", "bob", "dave"],
                    0 => &["alice"],
                    1 => &["bob"],
                    _ => &["alice", "bob"],
                };
                set_node_acl(&mut tx, id, &acl(who)).unwrap();
                *alice.entry(label).or_default() += i64::from(who.contains(&"alice"));
                *bob.entry(label).or_default() += i64::from(who.contains(&"bob"));
            }
            tx.commit().unwrap();
        }
    }
    // Without the threads of a large scan there is an error to try again, no panic.
    let all = |tx: &mut QueryTransaction<'_>| {
        tx.run("MATCH (n:Large) RETURN count(n.n) AS c", &BTreeMap::new())
    };
    for threads in 0..2 {
        brainwire_core::threads::allow_only(threads);
        let refused = all(&mut QueryTransaction::begin(&db).unwrap());
        brainwire_core::threads::allow_only(usize::MAX);
        let code = brainwire_core::threads::NO_THREADS;
        assert!(
            matches!(&refused, Err(ExecError::External { code: found, .. }) if *found == code),
            "{refused:?}"
        );
    }
    all(&mut QueryTransaction::begin(&db).unwrap()).unwrap();
    for label in ["Small", "Large"] {
        let query = format!("MATCH (n:{label}) RETURN count(n.n) AS c");
        // Alternate policies on this thread: no decision may carry over.
        for _ in 0..2 {
            assert_eq!(count(&db, &["alice"], &query), alice[label], "{label}");
            assert_eq!(count(&db, &["bob"], &query), bob[label], "{label}");
            assert_eq!(count(&db, &["carol"], &query), 0, "{label}");
        }
        // Threads share the memory limit and there are several only on the large label, most of
        // which this reader is not shown: what fits on the small one fits there too.
        for query in ["RETURN collect([n.n, $pad]) AS all", "RETURN n.n, $pad"] {
            let limits = ExecutionLimits {
                memory_bytes: 256 << 10,
                ..Default::default()
            };
            let mut tx = QueryTransaction::begin_with_limits(&db, limits)
                .unwrap()
                .with_read_visibility(ReadVisibility {
                    principals: vec!["dave".into()],
                    ..ReadVisibility::default()
                })
                .unwrap();
            let pad = BTreeMap::from([("pad".to_string(), Value::Str("x".repeat(12 << 10)))]);
            let query = format!("MATCH (n:{label}) {query}");
            tx.run(&query, &pad)
                .unwrap_or_else(|e| panic!("{query}: {e}"));
        }
    }
}
