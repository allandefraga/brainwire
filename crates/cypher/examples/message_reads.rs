//! Reads over chat messages for an unrestricted reader, a restricted one and one who also
//! carries document grants, on a synthetic graph;
//! setup is outside timings. Each message carries the member list of its channel.
//! cargo run --release --locked --offline -p brainwire-cypher --example message_reads -- 200000
use std::{collections::BTreeMap, sync::Arc, time::Instant};

use brainwire_core::{acl::NodeAcl, schema::GraphMapping, value::Value};
use brainwire_cypher::{
    execute, ExecutionLimits, QueryMemoryPool, QueryTransaction, ReadVisibility,
};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{merge_node, set_node_acl},
};

const CHANNELS: usize = 200;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes: usize = std::env::args().nth(1).map_or(Ok(200_000), |n| n.parse())?;
    let directory = tempfile::tempdir()?;
    let resources = Resources::new(StoreConfig {
        cache_bytes: 512 << 20,
        memtable_bytes: 64 << 20,
        id_block: 1024,
        conflict_history_keys: 50_000,
        fulltext_build_threads: 0,
    });
    let database = Database::open(directory.path(), &resources)?;
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Msg","properties":["channel","created","text","tags"],"indexed_fields":["channel","created"]}]}"#,
    )?;
    let catalog = database.apply_ontology(&mapping)?;
    let allow: Vec<Vec<String>> = (0..CHANNELS)
        .map(|c| match c % 10 {
            0..=5 => vec!["connector:chat".into()],
            // The restricted reader is in one of the four private channels of each ten.
            6 => (0..24).map(|m| format!("user:chat:U{m}")).collect(),
            _ => (1..25)
                .map(|m| format!("user:chat:U{}", c * 100 + m))
                .collect(),
        })
        .collect();
    let words = [
        "deploy", "erro", "cliente", "contrato", "reuniao", "prazo", "painel", "banco",
    ];
    for first in (0..nodes).step_by(1000) {
        let mut transaction = database.begin();
        for i in first..(first + 1000).min(nodes) {
            let channel = i * 7919 % CHANNELS;
            let mut text: Vec<String> = (0..12)
                .map(|w| format!("{}{}", words[(i + w) % 8], (i * 31 + w * 17) % 5000))
                .collect();
            if i % 3 == 0 {
                text.push("comum".into());
            }
            if i % 5000 == 0 {
                text.push("raro".into());
            }
            let id = merge_node(
                &mut transaction,
                &catalog,
                "Msg",
                &format!("M{i}"),
                &BTreeMap::from([
                    ("channel".into(), Value::Int(channel as i64)),
                    ("created".into(), Value::Int(1_700_000_000 + i as i64 * 60)),
                    ("text".into(), Value::Str(text.join(" "))),
                    (
                        "tags".into(),
                        Value::List(vec![Value::Str(words[i % 8].into())]),
                    ),
                ]),
            )?;
            let acl = NodeAcl {
                allow: allow[channel].clone(),
                connector_ids: vec!["chat".into()],
                ..NodeAcl::default()
            };
            set_node_acl(&mut transaction, id, &acl)?;
        }
        transaction.commit()?;
    }
    let none = BTreeMap::new();
    execute(
        &database,
        "CREATE FULLTEXT INDEX msg_text IF NOT EXISTS FOR (m:Msg) ON EACH [m.text]",
        &none,
    )?;
    let search = |q: &str| {
        format!("CALL db.index.fulltext.queryNodes('msg_text', '{q}', {{limit: 50}}) YIELD node, score RETURN count(node)")
    };
    database.build_pending_indexes()?;
    let limits = ExecutionLimits {
        memory_bytes: 512 << 20,
        timeout: None,
    };
    let restricted = ReadVisibility {
        principals: vec!["user:chat:U0".into(), "connector:chat".into()],
        allowed_connectors: Some(vec!["chat".into()]),
        ..ReadVisibility::default()
    };
    // The same reader, who also carries document grants (none).
    let granted = ReadVisibility {
        knowledge_grants: Some(Vec::new()),
        ..restricted.clone()
    };
    let (from, to) = (1_700_000_000, 1_700_000_000 + nodes as i64 * 60 / 50);
    println!(
        "{:<14} {:>10} {:>10} {:>10}  ms, best of 3, {nodes} messages",
        "read", "admin", "restricted", "+ grants"
    );
    for (name, query) in [
        (
            "tag scan",
            "MATCH (m:Msg) WHERE 'deploy' IN m.tags RETURN count(m)".to_owned(),
        ),
        (
            "group",
            "MATCH (m:Msg) RETURN m.channel, count(*) ORDER BY m.channel".to_owned(),
        ),
        (
            "period",
            format!("MATCH (m:Msg) WHERE m.created >= {from} AND m.created < {to} RETURN count(m)"),
        ),
        (
            "channel",
            "MATCH (m:Msg {channel: 6}) RETURN count(m)".to_owned(),
        ),
        ("search rare", search("raro")),
        ("search common", search("comum")),
        ("search two", search("+comum raro")),
    ] {
        let mut best = [f64::MAX; 3];
        for (i, visibility) in [None, Some(&restricted), Some(&granted)]
            .into_iter()
            .enumerate()
        {
            for _ in 0..3 {
                let pool = Arc::new(QueryMemoryPool::new(limits.memory_bytes));
                let started = Instant::now();
                let mut transaction = QueryTransaction::begin_with_pool(&database, limits, pool)?;
                if let Some(visibility) = visibility {
                    transaction = transaction.with_read_visibility(visibility.clone())?;
                }
                transaction.run(&query, &none)?;
                best[i] = best[i].min(started.elapsed().as_secs_f64() * 1000.0);
            }
        }
        println!(
            "{name:<14} {:>10.1} {:>10.1} {:>10.1}",
            best[0], best[1], best[2]
        );
    }
    Ok(())
}
