//! `x IN list` answers from a hash index once a list was tested often enough. It must say what
//! `any(y IN list WHERE x = y)` says, which compares one by one.
use brainwire_core::{
    acl::ReadVisibility,
    temporal::{Temporal, Zone},
    value::Value,
};
use brainwire_cypher::{execute, Out, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn value(state: &mut u64, depth: u32) -> Value {
    let small = (random(state) % 6) as i64;
    let instant = |offset, zone| Temporal::DateTime {
        seconds: small,
        nanos: 0,
        offset,
        zone,
    };
    match random(state) % if depth == 0 { 14 } else { 17 } {
        0..=2 => Value::Int(small),
        3 | 4 => Value::Float(small as f64),
        5 => Value::Float(small as f64 + 0.5),
        6 => {
            let odd = [f64::NAN, -0.0, 9.21e18, -9223372036854775808.0, 1e300];
            Value::Float(odd[small as usize % odd.len()])
        }
        7 => {
            let large = [9_210_000_000_000_000_000, i64::MIN, i64::MAX, 1 << 53];
            Value::Int(large[small as usize % large.len()])
        }
        8 | 9 => Value::Str(format!("{small}")),
        10 => Value::Bool(small % 2 == 0),
        11 => Value::Temporal(Temporal::Date(small)),
        12 => Value::Temporal(instant(3600 * (small as i32 % 2), None)),
        13 => Value::Temporal(instant(0, Zone::read("Europe/Paris"))),
        14 => Value::Null,
        15 => Value::List((0..small % 3).map(|_| value(state, depth - 1)).collect()),
        _ => Value::Map(BTreeMap::from([("k".into(), value(state, depth - 1))])),
    }
}

#[test]
fn membership_by_hash_says_what_a_comparison_one_by_one_says() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    db.apply_ontology(&serde_json::from_str(r#"{"version":"1","nodes":[{"label":"N","properties":["k"]}],"edges":[{"type":"R","from":{"label":"N"},"to":{"label":"N"}}]}"#).unwrap()).unwrap();
    execute(
        &db,
        "UNWIND range(0, 79) AS k CREATE (n:N {entity_id: 'n' + k, k: k % 7}) CREATE (n)-[:R]->(n)",
        &BTreeMap::new(),
    )
    .unwrap();
    for k in 0..80 {
        let reader = if k % 3 == 0 { "bob" } else { "alice" };
        let call = format!("CALL db.setNodeAcl({{label: 'N', entityId: 'n{k}', allow: ['{reader}'], deny: []}}) YIELD updated RETURN updated");
        execute(&db, &call, &BTreeMap::new()).unwrap();
    }
    // The list is the same one in every row, or comes from a parameter or a property.
    let queries = [
        "WITH $list AS l UNWIND $list + $more AS x RETURN x IN l, any(y IN l WHERE x = y)",
        "UNWIND $list + $more AS x RETURN x IN $list, any(y IN $list WHERE x = y)",
        "WITH $list AS l, $more + $list AS m UNWIND l + m AS x RETURN x IN l AND x IN m, any(y IN l WHERE x = y) AND any(y IN m WHERE x = y)",
        "MATCH (n:N) WHERE n.k < 5 WITH collect(n) + $list AS l MATCH (m:N)-[r]->() RETURN m IN l, any(y IN l WHERE m = y)",
        "MATCH (n:N)-[r]->() WHERE n.k < 5 WITH collect(r) AS l MATCH (m:N)-[r]->() RETURN r IN l, any(y IN l WHERE r = y)",
        "MATCH (n:N) WITH collect(n.k * 1.0) + $list AS l MATCH (m:N) WITH l, m WHERE NOT m.k IN l OR m.k > 2 RETURN m.k IN l, any(y IN l WHERE m.k = y)",
    ];
    let policy = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    let mut answers = [0; 3];
    for seed in 1..40u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        // Without nulls in half of the lists: one makes every miss unknown.
        let mut list = |n: usize| {
            let values = std::iter::repeat_with(|| value(&mut state, 2));
            let kept = values.filter(|v| seed % 2 == 0 || *v != Value::Null);
            Value::List(kept.take(n).collect())
        };
        let params = BTreeMap::from([("list".into(), list(40)), ("more".into(), list(60))]);
        for restricted in [false, true] {
            let mut tx = QueryTransaction::begin(&db).unwrap();
            if restricted {
                tx = tx.with_read_visibility(policy.clone()).unwrap();
            }
            let access = QueryAccess {
                write: false,
                instance_admin: false,
            };
            for query in queries {
                let rows = tx.run_with_access(query, &params, access).unwrap().rows;
                assert!(rows.len() > 16, "{query}");
                for (at, row) in rows.iter().enumerate() {
                    assert_eq!(row[0], row[1], "seed {seed} {restricted} row {at}: {query}");
                    answers[match row[0] {
                        Out::Value(Value::Bool(true)) => 0,
                        Out::Value(Value::Bool(false)) => 1,
                        _ => 2,
                    }] += 1;
                }
            }
        }
    }
    assert!(answers.iter().all(|n| *n > 500), "{answers:?}");
}
