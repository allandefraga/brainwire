//! Times the bulk loader on a synthetic graph far larger than its memory budget
//! (docs/online-bulk-load.md): `nodes` Item nodes, then `rels` keyless LINKS relationships
//! between them, in random order.
//!
//! cargo run --release --locked --offline -p brainwire-store --example bulk_scale -- \
//!     <new-dir> <nodes> <rels> <budget-MiB> [two|one] [threads] [LINKS|ORDERS]
//!
//! `two` (the default) publishes the nodes first and loads the relationships in a second
//! session; `one` loads both in one session. `threads` threads (default 1) prepare the
//! relationships. `ORDERS` loads a type with a merge key instead of `LINKS`, without one.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::{collections::BTreeMap, error::Error, path::Path, time::Instant};

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_store::bulk::{BulkLoader, EdgeRow, NodeRow};
use brainwire_store::db::{Database, Resources, StoreConfig};

const MAPPING: &str = r#"{"version":"1",
  "nodes":[{"label":"Item","properties":["name","group"],"indexed_fields":["group"]}],
  "edges":[{"type":"LINKS","from":{"label":"Item"},"to":{"label":"Item"},
            "properties":["weight","note"]},
           {"type":"ORDERS","from":{"label":"Item"},"to":{"label":"Item"},
            "properties":["edge_key","weight","note"],"merge_key_fields":["edge_key"]}]}"#;

fn mix(i: u64) -> u64 {
    // splitmix64: a fixed, well-spread hash.
    let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Every node's key looks like a hash, as keys from a source often do.
fn key(i: u64) -> String {
    format!("{:016x}{i:08x}", mix(i))
}

/// The i-th pair: all distinct, sources in a scattered order.
fn pair(i: u64, nodes: u64) -> (u64, u64) {
    let src = (i % nodes) * 1_000_003 % nodes;
    let dst = (src + 1 + mix(src) % 997 + (i / nodes) * 1009) % nodes;
    (src, dst)
}

const BATCH: u64 = 10_000;

fn load_nodes(load: &mut BulkLoader, nodes: u64) -> Result<(), Box<dyn Error>> {
    for from in (0..nodes).step_by(BATCH as usize) {
        let rows: Vec<_> = (from..nodes.min(from + BATCH))
            .map(|i| {
                let props = BTreeMap::from([
                    ("name".to_string(), Value::Str(format!("item {i}"))),
                    ("group".to_string(), Value::Int((mix(i) % 5000) as i64)),
                ]);
                (key(i), props)
            })
            .collect();
        let rows = rows.iter().map(|(key, props)| NodeRow {
            key,
            props,
            acl: None,
            repeated: false,
        });
        let batch = load.reader().nodes("Item", rows);
        load.add_nodes(batch).1?;
    }
    Ok(())
}

/// `threads` threads prepare the rows; the loader takes one batch at a time.
fn load_rels(
    db: &Database,
    load: &mut BulkLoader,
    rel: &str,
    (nodes, rels): (u64, u64),
    threads: u64,
) -> Result<(), Box<dyn Error>> {
    let reader = load.reader();
    let load = Mutex::new(load);
    let failed = AtomicBool::new(false);
    std::thread::scope(|s| {
        for thread in 0..threads {
            let (reader, load, failed) = (reader.clone(), &load, &failed);
            s.spawn(move || {
                for from in (thread * BATCH..rels).step_by((threads * BATCH) as usize) {
                    let rows: Vec<_> = (from..rels.min(from + BATCH))
                        .map(|i| {
                            let (src, dst) = pair(i, nodes);
                            let mut props = BTreeMap::from([
                                ("weight".to_string(), Value::Int((mix(i) % 100_000) as i64)),
                                ("note".to_string(), Value::Str(format!("n{}", i % 1000))),
                            ]);
                            if rel == "ORDERS" {
                                props.insert("edge_key".to_string(), Value::Str(key(i)));
                            }
                            (key(src), key(dst), props)
                        })
                        .collect();
                    let rows: Vec<_> = rows
                        .iter()
                        .map(|(src, dst, props)| EdgeRow {
                            src,
                            dst,
                            props,
                            repeated: false,
                        })
                        .collect();
                    let batch = reader.edges(db, rel, ("Item", "Item"), &rows);
                    let missing = batch.missing.len();
                    let added = load.lock().expect("no panic").add_edges(batch);
                    if missing > 0 || added.1.is_err() {
                        eprintln!("{missing} missing, {added:?}");
                        failed.store(true, Ordering::Relaxed);
                        return;
                    }
                }
            });
        }
    });
    if failed.into_inner() {
        return Err("the load failed".into());
    }
    Ok(())
}

fn publish(db: &mut Database, load: BulkLoader, what: &str) -> Result<(), Box<dyn Error>> {
    let started = Instant::now();
    let prepared = load.finish()?;
    let finished = started.elapsed().as_secs_f64();
    let started = Instant::now();
    db.publish_bulk(prepared)?;
    println!(
        "{what}: finish {finished:.1} s, publish {:.1} s",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn size(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => size(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, nodes, rels, budget, rest @ ..] = args.as_slice() else {
        eprintln!(
            "bulk_scale <new-dir> <nodes> <rels> <budget-MiB> [two|one] [threads] [LINKS|ORDERS]"
        );
        std::process::exit(2);
    };
    let (nodes, rels): (u64, u64) = (nodes.parse()?, rels.parse()?);
    let budget = budget.parse::<usize>()? << 20;
    let one = rest.first().is_some_and(|m| m == "one");
    let threads = rest.get(1).map_or(Ok(1), |n| n.parse())?;
    let rel = rest.get(2).map_or("LINKS", String::as_str);
    let resources = Resources::new(StoreConfig {
        cache_bytes: 128 << 20,
        memtable_bytes: 64 << 20,
        ..StoreConfig::for_tests()
    });
    let mut db = Database::open(Path::new(dir), &resources)?;
    let catalog = db.apply_ontology(&serde_json::from_str::<GraphMapping>(MAPPING)?)?;
    let watched = dir.clone();
    std::thread::spawn(move || {
        let (mut peak, dir) = (0, Path::new(&watched));
        loop {
            let now = size(dir);
            if now > peak + (64 << 20) {
                peak = now;
                println!("  disk {} MiB", peak >> 20);
            }
            std::thread::sleep(std::time::Duration::from_millis(250));
        }
    });
    let whole = Instant::now();
    let rel_names: &[&str] = if one { &[rel] } else { &[] };
    let mut load = db.bulk_loader(&catalog, &["Item"], rel_names, budget)?;
    let started = Instant::now();
    load_nodes(&mut load, nodes)?;
    println!("nodes: sent in {:.1} s", started.elapsed().as_secs_f64());
    if !one {
        publish(&mut db, load, "nodes")?;
        load = db.bulk_loader(&catalog, &[], &[rel], budget)?;
    }
    let started = Instant::now();
    load_rels(&db, &mut load, rel, (nodes, rels), threads)?;
    println!("rels: sent in {:.1} s", started.elapsed().as_secs_f64());
    publish(&mut db, load, "rels")?;
    println!(
        "total {:.1} s, stored {} MiB",
        whole.elapsed().as_secs_f64(),
        size(Path::new(dir)) >> 20
    );
    let txn = db.begin();
    let mut links = 0u64;
    let ty = catalog.node_type("Item").expect("declared").id;
    let rel = catalog.edge_type(rel).expect("declared").id;
    let sample = brainwire_store::graph::find_typed_entity_id(&txn, &key(0), ty)?;
    brainwire_store::graph::visit_edges_of_type::<brainwire_store::graph::GraphError>(
        &txn,
        brainwire_store::txn::Cf::Out,
        sample.expect("loaded"),
        rel,
        |_| {
            links += 1;
            Ok(())
        },
    )?;
    println!("node 0 has {links} relationships");
    Ok(())
}
