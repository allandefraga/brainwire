//! Timings of the `algo.*` procedures of docs/graph-algorithms.md on a generated graph.
//! cargo run --release --locked --offline -p brainwire-cypher --example algo_timings -- 1000000
//! Arguments: relationships (about; nodes = relationships / 10), then `small` for the
//! exact closeness, which only fits a graph of a few thousand nodes. Shape: every node has 10
//! outgoing relationships, 8 to nodes of its block of 1,000 and 2 to nodes anywhere, chosen by a
//! fixed hash. Each call runs 3 times, each run loading the projection again.
use brainwire_core::schema::GraphMapping;
use brainwire_cypher::{execute_with_limits, ExecutionLimits};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{merge_edge, merge_node},
};
use std::{collections::BTreeMap, time::Instant};

fn hash(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let wanted: usize = args.next().unwrap_or_else(|| "1000000".into()).parse()?;
    let small = args.next().as_deref() == Some("small");
    let n = wanted / 10;
    let directory = tempfile::tempdir()?;
    let resources = Resources::new(StoreConfig {
        cache_bytes: 256 << 20,
        memtable_bytes: 64 << 20,
        id_block: 1024,
        conflict_history_keys: 50_000,
        fulltext_build_threads: 0,
    });
    let db = Database::open(directory.path(), &resources)?;
    let schema: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"P"}],"edges":[{"type":"T","from":{"label":"P"},"to":{"label":"P"}}]}"#,
    )?;
    let catalog = db.apply_ontology(&schema)?;
    let empty = BTreeMap::new();
    let (mut ids, started) = (Vec::with_capacity(n), Instant::now());
    for start in (0..n).step_by(10_000) {
        let mut tx = db.begin();
        for i in start..(start + 10_000).min(n) {
            ids.push(merge_node(
                &mut tx,
                &catalog,
                "P",
                &format!("p{i}"),
                &empty,
            )?);
        }
        tx.commit()?;
    }
    for start in (0..n).step_by(1_000) {
        let mut tx = db.begin();
        for i in start..(start + 1_000).min(n) {
            let block = i / 1000 * 1000;
            for k in 0..10u64 {
                let h = hash((i as u64) << 8 | k) as usize;
                let to = if k < 8 {
                    (block + h % 1000).min(n - 1)
                } else {
                    h % n
                };
                merge_edge(&mut tx, &catalog, ids[i], "T", ids[to], &empty)?;
            }
        }
        tx.commit()?;
    }
    let import_s = started.elapsed().as_secs_f64();
    let stats = db.stats()?;
    let limits = ExecutionLimits {
        memory_bytes: 24 << 30,
        timeout: None,
    };
    let mut calls = vec![
        ("algo.WCC (the projection alone)", "algo.WCC() YIELD node"),
        ("algo.louvain", "algo.louvain() YIELD node"),
        (
            "algo.nodeSimilarity topK 3",
            "algo.nodeSimilarity({topK: 3}) YIELD node1",
        ),
        ("algo.triangleCount", "algo.triangleCount() YIELD node"),
        ("algo.kCore", "algo.kCore() YIELD node"),
        (
            "algo.eigenvectorCentrality (100 iterations at most)",
            "algo.eigenvectorCentrality() YIELD node",
        ),
        (
            "algo.fastRP dimension 32",
            "algo.fastRP({embeddingDimension: 32}) YIELD node",
        ),
    ];
    if small {
        calls = vec![("algo.closeness", "algo.closeness() YIELD node")];
    }
    let mut report = Vec::new();
    for (name, call) in calls {
        let mut ms = Vec::new();
        let mut rows = 0;
        for _ in 0..3 {
            let started = Instant::now();
            let out =
                execute_with_limits(&db, &format!("CALL {call} RETURN count(*)"), &empty, limits);
            ms.push(started.elapsed().as_secs_f64() * 1000.0);
            match out {
                Ok(out) => rows = out.rows.len(),
                Err(e) => {
                    report.push(serde_json::json!({"call": name, "error": e.to_string()}));
                    ms.clear();
                    break;
                }
            }
        }
        if ms.len() == 3 {
            ms.sort_by(f64::total_cmp);
            report.push(serde_json::json!({"call": name, "medianMs": ms[1], "minMs": ms[0], "maxMs": ms[2], "rows": rows}));
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "profile": if cfg!(debug_assertions) {"debug"} else {"release"},
            "nodes": stats.nodes, "relationships": stats.edges, "importSeconds": import_s,
            "results": report,
        }))?
    );
    Ok(())
}
