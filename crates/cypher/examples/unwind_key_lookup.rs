//! Interleaved timing of `UNWIND $ids AS id MATCH (n:Customer {entity_id: id})`
//! against the same query written so the key batching does not apply
//! (`head([id])`, which is what the engine did before the batching).
//!
//! unwind_key_lookup <dir> <nodes> [rounds]   (builds the store on first use)
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_cypher::QueryTransaction;
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::merge_node,
};

fn key(i: usize) -> String {
    format!("00000000-0000-0000-0000-{i:012}")
}

fn median(mut v: Vec<Duration>) -> f64 {
    v.sort();
    v[v.len() / 2].as_secs_f64() * 1000.0
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = std::path::Path::new(&args[1]);
    let nodes: usize = args[2].parse().unwrap();
    let rounds: usize = args.get(3).map_or(5, |r| r.parse().unwrap());
    let resources = Resources::new(StoreConfig {
        cache_bytes: 1 << 30,
        memtable_bytes: 256 << 20,
        id_block: 1024,
        conflict_history_keys: 1_000_000,
        ..StoreConfig::for_tests()
    });
    let fresh =
        !dir.join("CURRENT").exists() && std::fs::read_dir(dir).map_or(true, |d| d.count() == 0);
    std::fs::create_dir_all(dir).unwrap();
    let db = Database::open(dir, &resources).unwrap();
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Customer","properties":["p1","p2","p3","p4","p5"]}]}"#,
    )
    .unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    if fresh {
        for chunk in 0..nodes.div_ceil(10_000) {
            let mut txn = db.begin();
            for i in chunk * 10_000..((chunk + 1) * 10_000).min(nodes) {
                let props = BTreeMap::from([
                    ("p1".to_string(), Value::Str(format!("customer {i}"))),
                    ("p2".to_string(), Value::Int(i as i64)),
                    (
                        "p3".to_string(),
                        Value::Str(["Lisboa", "Porto", "Recife"][i % 3].into()),
                    ),
                    ("p4".to_string(), Value::Float(i as f64 / 7.0)),
                    ("p5".to_string(), Value::Bool(i % 2 == 0)),
                ]);
                merge_node(&mut txn, &catalog, "Customer", &key(i), &props).unwrap();
            }
            txn.commit().unwrap();
        }
    }
    let step = |n: usize, count: usize| -> Vec<Value> {
        (0..count)
            .map(|k| Value::Str(key(k * (n / count.max(1)))))
            .collect()
    };
    let read = |ids: Vec<Value>, batched: bool| -> Duration {
        let q = if batched {
            "UNWIND $ids AS id MATCH (n:Customer {entity_id: id}) RETURN n.entity_id, n.p1, n.p2, n.p3, n.p4, n.p5"
        } else {
            "UNWIND $ids AS id MATCH (n:Customer {entity_id: head([id])}) RETURN n.entity_id, n.p1, n.p2, n.p3, n.p4, n.p5"
        };
        let params = BTreeMap::from([("ids".to_string(), Value::List(ids))]);
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let start = Instant::now();
        let out = tx.run(q, &params).unwrap();
        let took = start.elapsed();
        std::hint::black_box(out.rows.len());
        took
    };
    if let Ok(secs) = std::env::var("UNWIND_LOOP_SECS") {
        // For `sample <pid>`: repeat the 10,000-id batched read.
        let end = Instant::now() + Duration::from_secs(secs.parse().unwrap());
        while Instant::now() < end {
            read(step(nodes, 10_000), true);
        }
        return;
    }
    println!("shape; old_ms (control); new_ms (batched)");
    for count in [10_000usize, 1_000, 100, 1] {
        let ids = step(nodes, count);
        let (mut old, mut new) = (vec![], vec![]);
        for _ in 0..rounds {
            old.push(read(ids.clone(), false));
            new.push(read(ids.clone(), true));
        }
        println!("read {count} ids: {:.1} -> {:.1}", median(old), median(new));
    }
    // MERGE: 5000 rows, half already present. Not batched: both columns run
    // the same code and show the noise floor.
    let rows: Vec<Value> = (0..5000)
        .map(|k| {
            let i = if k % 2 == 0 {
                k * (nodes / 5000)
            } else {
                nodes + k
            };
            Value::Map(BTreeMap::from([
                ("entity_id".to_string(), Value::Str(key(i))),
                ("p1".to_string(), Value::Str("merged".into())),
            ]))
        })
        .collect();
    let params = BTreeMap::from([("rows".to_string(), Value::List(rows))]);
    let q = "UNWIND $rows AS r MERGE (n:Customer {entity_id: r.entity_id}) SET n.p1 = r.p1";
    let mut times = vec![];
    for _ in 0..rounds {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let start = Instant::now();
        tx.run(q, &params).unwrap();
        times.push(start.elapsed());
    }
    println!(
        "merge 5000 rows (half exist), uncommitted: {:.1} ms",
        median(times)
    );
}
