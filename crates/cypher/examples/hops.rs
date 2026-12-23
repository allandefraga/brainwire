//! Multi-hop reads on a graph that fits in the block cache: where the CPU of a hop goes.
//! Builds `Person` nodes with about 15 relationships each and a few hubs (once), then prints
//! the median of each query in ms, as one JSON line. The ids are the same in every run.
//!
//! cargo run --release --locked --offline -p brainwire-cypher --example hops -- \
//!     <data-dir> [query-name-filter] [samples] [seconds: loop the filter's queries, to profile]
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use brainwire_core::{
    acl::{NodeAcl, ReadVisibility},
    schema::GraphMapping,
    value::Value,
};
use brainwire_cypher::{ExecutionLimits, QueryMemoryPool, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};

const NODES: u64 = 200_000;
const HUBS: u64 = 10;
const MAPPING: &str = r#"{"version":"1",
  "nodes":[{"label":"Person","properties":["name","age","city","bio"]}],
  "edges":[{"type":"KNOWS","from":{"label":"Person"},"to":{"label":"Person"},"properties":["w"]},
           {"type":"LIKES","from":{"label":"Person"},"to":{"label":"Person"}}]}"#;

/// splitmix64: a fixed, well-spread hash.
fn mix(i: u64) -> u64 {
    let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn build(path: &Path, resources: &Resources) -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Database::open(path, resources)?;
    let catalog = db.apply_ontology(&serde_json::from_str::<GraphMapping>(MAPPING)?)?;
    let mut load = db.bulk_loader(&catalog, &["Person"], &["KNOWS", "LIKES"], 1 << 30)?;
    for i in 0..NODES {
        let props = BTreeMap::from([
            ("name".to_string(), Value::Str(format!("Name {i}"))),
            ("age".to_string(), Value::Int((mix(i) % 72 + 18) as i64)),
            ("city".to_string(), Value::Str(format!("c{}", i % 50))),
            ("bio".to_string(), Value::Str(format!("{:0160x}", mix(i)))),
        ]);
        let acl = NodeAcl {
            allow: vec![format!("group:{}", i % 10)],
            ..NodeAcl::default()
        };
        load.node("Person", &format!("p{i}"), &props, Some(&acl), false)?;
    }
    let none = BTreeMap::new();
    for i in 0..NODES {
        let degree = if i < HUBS { 20_000 } else { 14 };
        let mut seen = std::collections::HashSet::new();
        for k in 0..degree {
            let hash = mix(i * 32_768 + k + (1 << 50));
            // One in 200 points at a hub.
            let to = if hash.is_multiple_of(200) {
                hash / 200 % HUBS
            } else {
                hash / 200 % NODES
            };
            if !seen.insert((k % 7 == 6, to)) {
                continue;
            }
            let (kind, props) = if k % 7 == 6 {
                ("LIKES", none.clone())
            } else {
                (
                    "KNOWS",
                    BTreeMap::from([("w".to_string(), Value::Int((hash % 100) as i64))]),
                )
            };
            let (from, to) = (format!("p{i}"), format!("p{to}"));
            load.edge(&db, kind, ("Person", &from), ("Person", &to), &props, false)?;
        }
    }
    let prepared = load.finish()?;
    db.publish_bulk(prepared)?;
    db.rebuild_counts()?;
    Ok(())
}

/// Processor time of this process: the median survives other work on the machine, and a query
/// that waits for nothing takes as long. A parallel scan adds up its workers.
fn spent() -> Duration {
    extern "C" {
        fn clock() -> std::ffi::c_long;
    }
    // SAFETY: C's `clock` takes nothing and only reads a counter, in millionths of a second
    // on Linux and macOS.
    Duration::from_micros(unsafe { clock() } as u64)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let dir = Path::new(
        args.first()
            .ok_or("usage: hops <data-dir> [filter] [samples] [s]")?,
    );
    let filter = args.get(1).map_or("", String::as_str);
    let samples: usize = args.get(2).map_or(Ok(9), |n| n.parse())?;
    let cache: usize = std::env::var("CACHE_MB").map_or(Ok(1024), |n| n.parse())?;
    let profile: Option<u64> = args.get(3).map(|n| n.parse()).transpose()?;
    let resources = Resources::new(StoreConfig {
        cache_bytes: cache << 20,
        memtable_bytes: 64 << 20,
        ..StoreConfig::for_tests()
    });
    if !dir.join("CURRENT").exists() {
        build(dir, &resources)?;
    }
    let db = Database::open(dir, &resources)?;
    let from = "UNWIND $ids AS i MATCH (a:Person {entity_id:i})";
    // name, pattern and tail, ids, restricted reader. The middle nodes have names because
    // FalkorDB, given `()`, returns each pair of ends once instead of every path.
    let queries: &[(&str, &str, u64, bool)] = &[
        ("point", " RETURN sum(a.age)", 500, false),
        ("h1_count", "-[:KNOWS]->(b) RETURN count(*)", 300, false),
        ("h1_sum", "-[:KNOWS]->(b) RETURN sum(b.age)", 300, false),
        (
            "h2_count",
            "-[:KNOWS]->(m)-[:KNOWS]->(b) RETURN count(*)",
            40,
            false,
        ),
        (
            "h2_sum",
            "-[:KNOWS]->(m)-[:KNOWS]->(b) RETURN sum(b.age)",
            40,
            false,
        ),
        (
            "h3_count",
            "-[:KNOWS]->(m)-[:KNOWS]->(n)-[:KNOWS]->(b) RETURN count(*)",
            5,
            false,
        ),
        (
            "h3_distinct",
            "-[:KNOWS]->(m)-[:KNOWS]->(n)-[:KNOWS]->(b) RETURN count(DISTINCT b)",
            5,
            false,
        ),
        (
            "h3_sum",
            "-[:KNOWS]->(m)-[:KNOWS]->(n)-[:KNOWS]->(b) RETURN sum(b.age)",
            5,
            false,
        ),
        (
            "h3_where",
            "-[:KNOWS]->(m)-[:KNOWS]->(n)-[:KNOWS]->(b) WHERE b.age < 30 RETURN count(b)",
            5,
            false,
        ),
        (
            "h2_rows",
            "-[:KNOWS]->(m)-[:KNOWS]->(b) RETURN b.name",
            40,
            false,
        ),
        ("h2_untyped", "-->(m)-->(b) RETURN sum(b.age)", 40, false),
        (
            "h2_in",
            "<-[:KNOWS]-(m)<-[:KNOWS]-(b) RETURN sum(b.age)",
            40,
            false,
        ),
        ("var_1_3", "-[:KNOWS*1..3]->(b) RETURN count(*)", 5, false),
        (
            "var_1_3_sum",
            "-[:KNOWS*1..3]->(b) RETURN sum(b.age)",
            5,
            false,
        ),
        ("acl_h1_sum", "-[:KNOWS]->(b) RETURN sum(b.age)", 300, true),
        (
            "acl_h2_count",
            "-[:KNOWS]->(m)-[:KNOWS]->(b) RETURN count(*)",
            60,
            true,
        ),
        (
            "acl_h3_sum",
            "-[:KNOWS]->(m)-[:KNOWS]->(n)-[:KNOWS]->(b) RETURN sum(b.age)",
            10,
            true,
        ),
        (
            "acl_var_1_3",
            "-[:KNOWS*1..3]->(b) RETURN count(*)",
            10,
            true,
        ),
        (
            "scan_h1_sum",
            "MATCH (a:Person)-[:KNOWS]->(b) WHERE a.age = 30 RETURN sum(b.age)",
            0,
            false,
        ),
    ];
    let reader = ReadVisibility {
        principals: (0..5).map(|i| format!("group:{i}")).collect(),
        ..ReadVisibility::default()
    };
    // As the server runs a query: a deadline and a shared memory pool.
    let limits = ExecutionLimits {
        memory_bytes: 512 << 20,
        timeout: Some(Duration::from_secs(600)),
    };
    let pool = Arc::new(QueryMemoryPool::new(1 << 30));
    let run = |text: &str,
               ids: u64,
               acl: bool,
               round: u64|
     -> Result<Duration, Box<dyn std::error::Error>> {
        let list = (0..ids)
            .map(|k| {
                Value::Str(format!(
                    "p{}",
                    mix(round * 1_000 + k) % (NODES - HUBS) + HUBS
                ))
            })
            .collect();
        let params = BTreeMap::from([("ids".to_string(), Value::List(list))]);
        let started = spent();
        let mut txn = QueryTransaction::begin_with_pool(&db, limits, Arc::clone(&pool))?;
        if acl {
            txn = txn.with_read_visibility(reader.clone())?;
        }
        let answer = std::hint::black_box(txn.run(text, &params)?);
        let spent = spent() - started;
        if samples == 1 {
            eprintln!("{} rows, first {:?}", answer.rows.len(), answer.rows[0]);
        }
        Ok(spent)
    };
    let mut out = serde_json::Map::new();
    for (name, tail, ids, acl) in queries {
        if !name.starts_with(filter) {
            continue;
        }
        let text = if *ids == 0 {
            tail.to_string()
        } else {
            format!("{from}{tail}")
        };
        if let Some(seconds) = profile {
            let started = Instant::now();
            let mut round = 0;
            while started.elapsed().as_secs() < seconds {
                run(&text, *ids, *acl, round % 8)?;
                round += 1;
            }
            continue;
        }
        let samples = if *ids == 0 { samples.min(3) } else { samples };
        for round in 0..samples as u64 {
            run(&text, *ids, *acl, round)?;
        }
        let mut times = (0..samples as u64)
            .map(|round| Ok(run(&text, *ids, *acl, round)?.as_secs_f64() * 1e3))
            .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
        times.sort_by(f64::total_cmp);
        out.insert(
            name.to_string(),
            serde_json::json!((times[times.len() / 2] * 1e3).round() / 1e3),
        );
    }
    println!("{}", serde_json::Value::Object(out));
    Ok(())
}
