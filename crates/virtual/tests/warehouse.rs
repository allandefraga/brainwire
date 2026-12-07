#![cfg(feature = "duckdb")]
//! Warehouse sources against a PostgreSQL stand-in of Redshift and a mock of the Databricks
//! Statement Execution API, compared row for row with the same data in a DuckDB file.
//!
//! Needs the containers and fixtures of `scripts/warehouse_it.sh`, which exports the variables
//! read here and sets `BRAINWIRE_WAREHOUSE_IT=required`. Without it every test prints a line and
//! returns, so a plain `cargo test` stays hermetic. Run with `--test-threads=1`: some tests change
//! process-wide settings (the row cap, credentials in the environment).
use brainwire_core::acl::ReadVisibility;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Env {
    oracle: String,
    pg_port: String,
    dbx: String,
}

fn env() -> Option<Env> {
    if std::env::var_os("BRAINWIRE_WAREHOUSE_IT").is_none() {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set (run scripts/warehouse_it.sh)");
        return None;
    }
    let var = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("{k} must be set"));
    Some(Env {
        oracle: var("WH_ORACLE"),
        pg_port: var("PGPORT"),
        dbx: var("WH_DATABRICKS_HOST"),
    })
}

const TABLES: &str = r#"{"customers": "shop.customers", "products": "shop.products",
  "orders": "shop.orders", "slow": "shop.slow_customers"}"#;

fn mapping(source: &str, slow: bool) -> String {
    let slow = if slow {
        r#",{"label": "Slow", "table": "slow", "key": ["id"], "properties": {"name": "name"},
            "acl": {"allow": "acl_allow"}}"#
    } else {
        ""
    };
    format!(
        r#"{{"version": "1", "source": {source}, "governed": true,
  "nodes": [
    {{"label": "Customer", "table": "customers", "key": ["id"],
     "properties": {{"name": "name", "region": "region", "score": "score", "active": "active",
                     "joined": "joined"}},
     "acl": {{"allow": "acl_allow"}}}},
    {{"label": "Product", "table": "products", "key": ["sku"], "properties": {{"title": "title"}},
     "acl": {{"allow": "acl_allow"}}}}{slow}
  ],
  "edges": [
    {{"type": "ORDERED", "table": "orders", "key": ["order_id"],
     "source": {{"label": "Customer", "columns": ["customer_id"]}},
     "target": {{"label": "Product", "columns": ["sku"]}},
     "properties": {{"qty": "qty"}}}}
  ]}}"#
    )
}

impl Env {
    fn redshift(&self) -> String {
        format!(
            r#"{{"kind": "redshift", "host": "127.0.0.1", "port": {}, "database": "postgres",
               "user": "postgres", "tables": {TABLES}}}"#,
            self.pg_port
        )
    }

    fn databricks(&self) -> String {
        format!(
            r#"{{"kind": "databricks", "host": "{}", "warehouse_id": "wh1", "catalog": "main",
               "schema": "shop", "tables": {TABLES}}}"#,
            self.dbx
        )
    }

    fn graph(&self, name: &str, source: &str, slow: bool) -> Result<VirtualGraph, String> {
        let m = VirtualMapping::from_json(&mapping(source, slow)).map_err(|e| e.to_string())?;
        VirtualGraph::open(name, m, &options()).map_err(|e| e.to_string())
    }

    fn oracle(&self) -> VirtualGraph {
        let src = format!(r#"{{"kind": "duckdb", "path": "{}"}}"#, self.oracle);
        let text = mapping(&src, false);
        VirtualGraph::open(
            "oracle",
            VirtualMapping::from_json(&text).unwrap(),
            &options(),
        )
        .unwrap()
    }

    fn mock(&self, method: &str, path: &str, body: Option<&str>) -> serde_json::Value {
        let url = format!("http://{}{path}", self.dbx);
        let resp = match body {
            Some(b) => ureq::post(&url).content_type("application/json").send(b),
            None if method == "GET" => ureq::get(&url).call(),
            None => ureq::post(&url).send_empty(),
        };
        let text = resp.unwrap().body_mut().read_to_string().unwrap();
        serde_json::from_str(&text).unwrap()
    }

    fn pg(&self) -> postgres::Client {
        postgres::Client::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres dbname=postgres password={}",
                self.pg_port,
                std::env::var("PGPASSWORD").unwrap()
            ),
            postgres::NoTls,
        )
        .unwrap()
    }
}

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 256,
        threads: 2,
        extension_dir: None,
        spill: None,
    }
}

fn budget_with(timeout: Option<Duration>, cancel: Arc<AtomicBool>) -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits {
            timeout,
            ..ExecutionLimits::default()
        },
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        cancel,
    )
    .unwrap()
}

fn try_run(txn: &mut VirtualTxn, q: &str) -> Result<Vec<Vec<Out>>, String> {
    let mut b = budget_with(None, Arc::new(AtomicBool::new(false)));
    txn.run(q, &BTreeMap::new(), &mut b)
        .map(|r| r.rows)
        .map_err(|e| e.to_string())
}

fn rows(g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str) -> Vec<String> {
    try_run(&mut g.begin(v).unwrap(), q)
        .unwrap_or_else(|e| panic!("{}: {q}: {e}", g.name()))
        .iter()
        .map(|r| format!("{r:?}"))
        .collect()
}

const CORPUS: &[&str] = &[
    "MATCH (c:Customer {id: 7}) RETURN c.name, c.region, c.score, c.active, c.joined",
    "MATCH (c:Customer {entity_id: '42'}) RETURN c.name",
    "MATCH (c:Customer)-[o:ORDERED]->(p:Product) WHERE c.id = 7 RETURN c.name, o.qty, p.title ORDER BY o.order_id",
    "MATCH (c:Customer {id: 7})-[:ORDERED]->(p:Product)<-[:ORDERED]-(d:Customer) RETURN d.id, count(*) AS n ORDER BY d.id",
    "MATCH (c:Customer) WHERE c.region = 'north' AND c.score >= 50 AND c.active RETURN c.id ORDER BY c.id",
    "MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN c.region AS r, count(o) AS n, sum(o.qty) AS q ORDER BY r",
    "MATCH (c:Customer) RETURN c.name ORDER BY c.score DESC LIMIT 5",
    "MATCH (c:Customer) WHERE c.joined > '2024-06-01' RETURN count(c)",
    "MATCH (p:Product) WHERE p.sku IN ['SKU-01', 'SKU-02', 'SKU-05'] RETURN p.sku, p.title ORDER BY p.sku",
    "MATCH (c:Customer) WHERE c.id IN [1, 2, 3, 50] OPTIONAL MATCH (c)-[o:ORDERED]->(p:Product) RETURN c.id, count(p) ORDER BY c.id",
    "MATCH (c:Customer) WHERE c.name STARTS WITH 'cust-01' RETURN c.id ORDER BY c.id",
    "MATCH (p:Product) RETURN p.title ORDER BY p.title LIMIT 3",
    // An anchor that matches nothing: the hop's semi-join list is empty.
    "MATCH (c:Customer {id: 99999})-[o:ORDERED]->(p:Product) RETURN count(o)",
    "MATCH (p:Product {sku: 'SKU-03'})<-[o:ORDERED]-(c:Customer) WHERE c.region = 'nowhere' RETURN count(o)",
];

fn readers() -> Vec<Option<ReadVisibility>> {
    vec![
        None,
        Some(ReadVisibility {
            principals: vec!["group:all".into()],
            ..Default::default()
        }),
        Some(ReadVisibility {
            principals: vec!["group:vip".into(), "user:u1".into()],
            ..Default::default()
        }),
        Some(ReadVisibility {
            deny_all: true,
            ..Default::default()
        }),
    ]
}

fn same_as_oracle(e: &Env, g: &VirtualGraph) {
    let oracle = e.oracle();
    for v in readers() {
        for q in CORPUS {
            assert_eq!(
                rows(g, v.as_ref(), q),
                rows(&oracle, v.as_ref(), q),
                "{} differs from the oracle for {v:?}: {q}",
                g.name()
            );
        }
    }
}

#[test]
fn redshift_returns_the_oracle_rows() {
    let Some(e) = env() else { return };
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    same_as_oracle(&e, &g);
    // Something must have come back, or the comparison proves nothing.
    assert_eq!(
        rows(&g, None, "MATCH (c:Customer) RETURN count(c)").len(),
        1
    );
    assert!(rows(&g, None, CORPUS[2]).len() > 1);
}

#[test]
fn databricks_returns_the_oracle_rows_through_arrow_chunks() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    same_as_oracle(&e, &g);
    let seen = e.mock("GET", "/mock/state", None);
    let scans: Vec<&serde_json::Value> = seen["seen"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["statement"].as_str().unwrap().contains("VERSION AS OF"))
        .collect();
    assert!(!scans.is_empty());
    for s in scans {
        assert_eq!(s["format"], "ARROW_STREAM");
        assert_eq!(s["disposition"], "EXTERNAL_LINKS");
        // Every value is a named parameter, never text in the statement.
        assert!(!s["statement"].as_str().unwrap().contains("SKU-0"), "{s}");
    }
}

#[test]
fn explain_shows_the_pushed_statements() {
    let Some(e) = env() else { return };
    for (name, src, needle) in [
        ("rs", e.redshift(), "\"id\" = $1"),
        ("dbx", e.databricks(), "`id` = :p0"),
    ] {
        let g = e.graph(name, &src, false).unwrap();
        let out = try_run(
            &mut g.begin(None).unwrap(),
            "EXPLAIN MATCH (c:Customer {id: 7})-[:ORDERED]->(p) RETURN p.title",
        )
        .unwrap();
        let Out::Value(brainwire_core::value::Value::Str(text)) = &out[0][3] else {
            panic!("{out:?}")
        };
        assert!(text.contains("-- bw_scan_0 <- SELECT"), "{text}");
        assert!(text.contains(needle), "{text}");
        // EXPLAIN reads nothing from the warehouse, and never shows a value.
        assert!(!text.contains(" 7 ") && !text.contains("= 7"), "{text}");
    }
}

/// A write after the first read of a transaction is invisible to its later reads.
#[test]
fn one_snapshot_per_transaction() {
    let Some(e) = env() else { return };
    let q = "MATCH (c:Customer {id: 1}) RETURN c.name";
    let name = |r: Vec<Vec<Out>>| format!("{:?}", r[0][0]);
    // Redshift: one session, REPEATABLE READ on the stand-in.
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let mut txn = g.begin(None).unwrap();
    assert!(name(try_run(&mut txn, q).unwrap()).contains("cust-001"));
    let mut pg = e.pg();
    pg.batch_execute("UPDATE shop.customers SET name = 'changed' WHERE id = 1")
        .unwrap();
    let still = name(try_run(&mut txn, q).unwrap());
    let next = name(try_run(&mut g.begin(None).unwrap(), q).unwrap());
    pg.batch_execute("UPDATE shop.customers SET name = 'cust-001' WHERE id = 1")
        .unwrap();
    assert!(still.contains("cust-001"), "{still}");
    assert!(next.contains("changed"), "{next}");
    // Databricks: each table pinned to its Delta version on first use.
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let mut txn = g.begin(None).unwrap();
    assert!(name(try_run(&mut txn, q).unwrap()).contains("cust-001"));
    let commit = |v: &str| {
        let sql = format!("UPDATE {{t}} SET name = '{v}' WHERE id = 1");
        e.mock(
            "POST",
            "/mock/commit",
            Some(&serde_json::json!({"table": "customers", "sql": sql}).to_string()),
        );
    };
    commit("changed");
    let still = name(try_run(&mut txn, q).unwrap());
    let next = name(try_run(&mut g.begin(None).unwrap(), q).unwrap());
    commit("cust-001");
    assert!(still.contains("cust-001"), "{still}");
    assert!(next.contains("changed"), "{next}");
}

#[test]
fn a_scan_over_the_row_cap_fails_with_a_client_error() {
    let Some(e) = env() else { return };
    brainwire_virtual::warehouse::set_max_rows(50);
    type Rows = Result<Vec<Vec<Out>>, String>;
    let results: Vec<(Rows, Rows)> = [e.redshift(), e.databricks()]
        .iter()
        .map(|src| {
            let g = e.graph("cap", src, false).unwrap();
            (
                try_run(
                    &mut g.begin(None).unwrap(),
                    "MATCH (c:Customer) RETURN count(c)",
                ),
                try_run(
                    &mut g.begin(None).unwrap(),
                    "MATCH (c:Customer {id: 3}) RETURN c.name",
                ),
            )
        })
        .collect();
    brainwire_virtual::warehouse::set_max_rows(1_000_000);
    for (wide, anchored) in results {
        let err = wide.unwrap_err();
        assert!(err.contains("virtual_warehouse_max_rows (50)"), "{err}");
        assert!(err.contains("customers"), "{err}");
        assert_eq!(anchored.unwrap().len(), 1);
    }
}

#[test]
fn a_deadline_cancels_the_remote_statement() {
    let Some(e) = env() else { return };
    // Redshift: a view that sleeps 50 ms a row (15 s in all).
    let g = e.graph("rs", &e.redshift(), true).unwrap();
    let mut txn = g.begin(None).unwrap();
    let started = Instant::now();
    let mut b = budget_with(
        Some(Duration::from_millis(500)),
        Arc::new(AtomicBool::new(false)),
    );
    let err = txn
        .run("MATCH (s:Slow) RETURN count(s)", &BTreeMap::new(), &mut b)
        .map(|_| ())
        .unwrap_err();
    assert!(err.to_string().contains("deadline"), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let mut pg = e.pg();
    let mut busy = || {
        pg.simple_query(
            "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' \
             AND query LIKE '%slow_customers%' AND query NOT LIKE '%pg_stat_activity%'",
        )
        .unwrap()
        .into_iter()
        .find_map(|m| match m {
            postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap()
    };
    let mut left = busy();
    for _ in 0..50 {
        if left == "0" {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        left = busy();
    }
    assert_eq!(left, "0", "the remote statement is still running");
    // The aborted remote transaction is not silently replaced by a new snapshot.
    let later = try_run(&mut txn, "MATCH (c:Customer {id: 1}) RETURN c.name").unwrap_err();
    assert!(later.contains("start a new transaction"), "{later}");

    // Databricks: statements stay RUNNING; a reset (the cancellation flag) cancels them.
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 30000}"#));
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = cancel.clone();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        flag.store(true, Ordering::Release);
    });
    let started = Instant::now();
    let mut b = budget_with(None, cancel);
    let r = g
        .begin(None)
        .unwrap()
        .run(
            "MATCH (c:Customer {id: 2}) RETURN c.name",
            &BTreeMap::new(),
            &mut b,
        )
        .map(|_| ());
    t.join().unwrap();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 0}"#));
    assert!(r.is_err());
    assert!(started.elapsed() < Duration::from_secs(8));
    let state = e.mock("GET", "/mock/state", None);
    assert!(
        !state["cancelled"].as_array().unwrap().is_empty(),
        "{state}"
    );
}

#[test]
fn auth_errors_are_clear_and_never_print_the_secret() {
    let Some(e) = env() else { return };
    let good = std::env::var("PGPASSWORD").unwrap();
    std::env::set_var("PGPASSWORD", "wrong-pass-123");
    let err = e.graph("rs", &e.redshift(), false).map(|_| ()).unwrap_err();
    std::env::set_var("PGPASSWORD", &good);
    assert!(err.contains("rejected the login"), "{err}");
    assert!(!err.contains("wrong-pass-123"), "{err}");

    let token = std::env::var("DATABRICKS_TOKEN").unwrap();
    std::env::set_var("DATABRICKS_TOKEN", "dapi-not-the-token");
    let err = e
        .graph("dbx", &e.databricks(), false)
        .map(|_| ())
        .unwrap_err();
    assert!(err.contains("rejected the credentials"), "{err}");
    assert!(!err.contains("dapi-not-the-token"), "{err}");
    // OAuth M2M: no token, a client id and secret the mock accepts.
    std::env::remove_var("DATABRICKS_TOKEN");
    std::env::set_var(
        "DATABRICKS_CLIENT_ID",
        std::env::var("MOCK_DATABRICKS_CLIENT_ID").unwrap(),
    );
    std::env::set_var(
        "DATABRICKS_CLIENT_SECRET",
        std::env::var("MOCK_DATABRICKS_CLIENT_SECRET").unwrap(),
    );
    let m2m = e.graph("dbx", &e.databricks(), false);
    std::env::remove_var("DATABRICKS_CLIENT_ID");
    std::env::remove_var("DATABRICKS_CLIENT_SECRET");
    std::env::set_var("DATABRICKS_TOKEN", &token);
    let g = m2m.unwrap();
    assert_eq!(
        rows(&g, None, "MATCH (c:Customer {id: 9}) RETURN c.name").len(),
        1
    );
}

#[test]
fn semi_joins_return_the_oracle_rows() {
    let Some(e) = env() else { return };
    // The customers' keys restrict the orders scan (an IN list), and the result is unchanged.
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let out = rows(
        &g,
        None,
        "MATCH (c:Customer) WHERE c.id IN [5, 6] MATCH (c)-[o:ORDERED]->(p:Product) RETURN count(o)",
    );
    let oracle = rows(
        &e.oracle(),
        None,
        "MATCH (c:Customer) WHERE c.id IN [5, 6] MATCH (c)-[o:ORDERED]->(p:Product) RETURN count(o)",
    );
    assert_eq!(out, oracle);
}

/// The server opens graphs (and may run queries) on async runtime threads; the PostgreSQL
/// client starts its own runtime, which must never happen on such a thread.
#[test]
fn a_redshift_graph_opens_and_reads_inside_an_async_runtime() {
    let Some(e) = env() else { return };
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let out = rt.block_on(async {
        let g = e.graph("rs", &e.redshift(), false).unwrap();
        let mut txn = g.begin(None).unwrap();
        let r = try_run(&mut txn, "MATCH (c:Customer {id: 3}) RETURN c.name").unwrap();
        drop(txn);
        r
    });
    assert_eq!(out.len(), 1);
}
