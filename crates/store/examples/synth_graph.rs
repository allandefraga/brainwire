//! Builds a reproducible synthetic graph for the large-store benchmarks (docs/sizing.md):
//! `users` User nodes, `tickets` Ticket nodes, one OPENED_BY per ticket and five FOLLOWS
//! per user, bulk loaded
//! into `<data-dir>/<graph>`, then recounted. Every 1000th ticket belongs to the hot user
//! u0; the rest spread over the users by a fixed hash. Users come from table `crm.users`
//! and tickets from `sales.tickets` (node ACLs), so a table-scoped reader can block one.
//!
//! cargo run --release --locked --offline -p brainwire-store --example synth_graph -- \
//!     <data-dir> <graph> <users> <tickets> [bulk-memory-MiB]
use std::{collections::BTreeMap, error::Error, time::Instant};

use brainwire_core::{acl::NodeAcl, schema::GraphMapping, value::Value};
use brainwire_store::db::{Database, Resources, StoreConfig};

const MAPPING: &str = r#"{"version":"1",
  "nodes":[{"label":"User","properties":["id","name","city","segment"],"indexed_fields":["id"]},
           {"label":"Ticket","properties":["id","status","priority","amount_cents"],"indexed_fields":["id"]}],
  "edges":[{"type":"OPENED_BY","from":{"label":"Ticket"},"to":{"label":"User"},
            "properties":["edge_key"],"merge_key_fields":["edge_key"]},
           {"type":"FOLLOWS","from":{"label":"User"},"to":{"label":"User"},
            "properties":["edge_key"],"merge_key_fields":["edge_key"]}]}"#;

const FOLLOWS: u64 = 5;

fn mix(i: u64) -> u64 {
    // splitmix64: a fixed, well-spread hash.
    let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn acl(table: &str) -> NodeAcl {
    NodeAcl {
        allow: vec!["reader".into()],
        sources: vec![table.into()],
        ..NodeAcl::default()
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, graph, users, tickets, rest @ ..] = args.as_slice() else {
        eprintln!("synth_graph <data-dir> <graph> <users> <tickets> [bulk-memory-MiB]");
        std::process::exit(2);
    };
    let (users, tickets): (u64, u64) = (users.parse()?, tickets.parse()?);
    let budget = rest.first().map_or(Ok(2048), |m| m.parse::<usize>())? << 20;
    let resources = Resources::new(StoreConfig {
        cache_bytes: 256 << 20,
        memtable_bytes: 256 << 20,
        ..StoreConfig::for_tests()
    });
    let db = Database::open(&std::path::Path::new(dir).join(graph), &resources)?;
    let catalog = db.apply_ontology(&serde_json::from_str::<GraphMapping>(MAPPING)?)?;
    let started = Instant::now();
    let mut load = db.bulk_loader(
        &catalog,
        &["User", "Ticket"],
        &["OPENED_BY", "FOLLOWS"],
        budget,
    )?;
    let (user_acl, ticket_acl) = (acl("crm.users"), acl("sales.tickets"));
    let statuses = ["open", "pending", "solved", "closed"];
    let priorities = ["low", "normal", "urgent"];
    let segments = ["smb", "mid", "enterprise", "public", "partner"];
    for i in 0..users {
        let key = format!("u{i}");
        let props = BTreeMap::from([
            ("id".to_string(), Value::Str(key.clone())),
            ("name".to_string(), Value::Str(format!("User {i}"))),
            (
                "city".to_string(),
                Value::Str(format!("city{}", mix(i) % 1000)),
            ),
            (
                "segment".to_string(),
                Value::Str(segments[(mix(i) % 5) as usize].into()),
            ),
        ]);
        load.node("User", &key, &props, Some(&user_acl), false)?;
    }
    // Each user follows FOLLOWS users (a graph with cycles, for 3-4 hop reads).
    for i in 0..users {
        for k in 0..FOLLOWS {
            let other = mix(i * FOLLOWS + k + (1 << 50)) % users;
            let edge = BTreeMap::from([("edge_key".to_string(), Value::Str(format!("f{i}.{k}")))]);
            let (from, to) = (format!("u{i}"), format!("u{other}"));
            load.edge(&db, "FOLLOWS", ("User", &from), ("User", &to), &edge, false)?;
        }
    }
    for i in 0..tickets {
        let key = format!("t{i}");
        let h = mix(i + (1 << 40));
        let props = BTreeMap::from([
            ("id".to_string(), Value::Str(key.clone())),
            (
                "status".to_string(),
                Value::Str(statuses[(h % 4) as usize].into()),
            ),
            (
                "priority".to_string(),
                Value::Str(priorities[(h / 4 % 3) as usize].into()),
            ),
            (
                "amount_cents".to_string(),
                Value::Int((h / 12 % 100_000) as i64),
            ),
        ]);
        load.node("Ticket", &key, &props, Some(&ticket_acl), false)?;
        let owner = if i % 1000 == 0 { 0 } else { mix(i) % users };
        let edge = BTreeMap::from([("edge_key".to_string(), Value::Str(key.clone()))]);
        load.edge(
            &db,
            "OPENED_BY",
            ("Ticket", &key),
            ("User", &format!("u{owner}")),
            &edge,
            false,
        )?;
    }
    let prepared = load.finish()?;
    let mut db = db;
    db.publish_bulk(prepared)?;
    let loaded = started.elapsed();
    let started = Instant::now();
    db.rebuild_counts()?;
    println!(
        "{{\"users\":{users},\"tickets\":{tickets},\"load_s\":{:.1},\"recount_s\":{:.1}}}",
        loaded.as_secs_f64(),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}
