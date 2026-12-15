//! Runs one Cypher read on an existing store and prints its time, peak query memory and rows.
//! cargo run --release --locked --offline -p brainwire-cypher --example query_store -- \
//!     <store-dir> <query-budget-MiB> <query> [runs]
//! `READER=<principal>` runs as a restricted reader; `SPILL_DIR` enables spilling.
use std::{collections::BTreeMap, sync::Arc, time::Instant};

use brainwire_cypher::{ExecutionLimits, QueryMemoryPool, QueryTransaction, ReadVisibility};
use brainwire_store::db::{Database, Resources, StoreConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, budget, query, rest @ ..] = args.as_slice() else {
        eprintln!("query_store <store-dir> <query-budget-MiB> <query> [runs]");
        std::process::exit(2);
    };
    let runs: usize = rest.first().map_or(Ok(3), |r| r.parse())?;
    if let Ok(spill) = std::env::var("SPILL_DIR") {
        brainwire_cypher::configure_spill(spill.into(), 20 << 30)?;
    }
    let resources = Resources::new(StoreConfig {
        cache_bytes: 1 << 30,
        memtable_bytes: 64 << 20,
        ..StoreConfig::for_tests()
    });
    let database = Database::open(std::path::Path::new(dir), &resources)?;
    let limits = ExecutionLimits {
        memory_bytes: budget.parse::<usize>()? << 20,
        timeout: None,
    };
    let reader = std::env::var("READER").ok();
    for _ in 0..runs {
        let pool = Arc::new(QueryMemoryPool::new(limits.memory_bytes));
        let started = Instant::now();
        let mut transaction = QueryTransaction::begin_with_pool(&database, limits, pool.clone())?;
        if let Some(reader) = &reader {
            transaction = transaction.with_read_visibility(ReadVisibility {
                principals: vec![reader.clone()],
                ..ReadVisibility::default()
            })?;
        }
        let result = transaction.run(query, &BTreeMap::new());
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        match result {
            Ok(output) => println!(
                "{ms:.0} ms peak {} MiB rows {} first {:?}",
                pool.usage().peak_bytes >> 20,
                output.rows.len(),
                output.rows.iter().take(5).collect::<Vec<_>>()
            ),
            Err(error) => println!("{ms:.0} ms error: {error}"),
        }
    }
    Ok(())
}
