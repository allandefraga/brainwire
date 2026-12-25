#![cfg(feature = "duckdb-engine")]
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
        // On a line of its own: the script's `^skipped:` check must see it under --nocapture.
        eprintln!("\nskipped: BRAINWIRE_WAREHOUSE_IT is not set (run scripts/warehouse_it.sh)");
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
  "orders": "shop.orders", "slow": "shop.slow_customers", "entries": "shop.entries"}"#;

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
                     "joined": "joined", "ratio": "ratio", "seen_at": "seen_at", "nick": "nick"}},
     "acl": {{"allow": "acl_allow"}}}},
    {{"label": "Product", "table": "products", "key": ["sku"],
     "properties": {{"title": "title", "weight": "weight"}},
     "acl": {{"allow": "acl_allow"}}}},
    {{"label": "Entry", "table": "entries", "key": ["id"],
     "properties": {{"amount": "amount", "grp": "grp", "units": "units", "flag": "flag",
                     "price": "price"}},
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
    // An aggregate inside an expression: no LIMIT may reach the scan (review C2).
    "MATCH (c:Customer) RETURN count(c) + 0 AS n LIMIT 5",
    "MATCH (c:Customer) RETURN CASE WHEN count(c) > 10 THEN 'many' ELSE 'few' END AS k LIMIT 1",
    // String comparisons the stand-ins make case-insensitive, 'AB' against 'ab' (review I1).
    "MATCH (c:Customer) WHERE c.nick <> 'ab' RETURN c.id ORDER BY c.id LIMIT 3",
    "MATCH (c:Customer) WHERE c.nick = 'ab' RETURN c.id LIMIT 1",
    "MATCH (c:Customer) WHERE c.nick IN ['ab', 'n3'] RETURN c.id ORDER BY c.id",
    "MATCH (c:Customer) WHERE c.nick IS NULL RETURN count(c)",
    // Floats that need 16 or 17 digits, and a REAL column (review I2).
    "MATCH (c:Customer) WHERE c.ratio = 0.3333333333333333 RETURN c.id, c.ratio",
    "MATCH (p:Product) WHERE p.weight > 2.0 RETURN p.sku, p.weight ORDER BY p.sku LIMIT 5",
    // A REAL against an integer past 2^24: DuckDB compares in float4 (16777217 is 16777216
    // there), Redshift in float8, so a pushed filter would drop the 16777216 row for good.
    "MATCH (p:Product) WHERE p.weight = 16777217 RETURN p.sku",
    "MATCH (p:Product) WHERE p.weight >= 16777217 RETURN p.sku ORDER BY p.sku",
    "MATCH (p:Product) WHERE p.weight IN [16777217, 5] RETURN p.sku ORDER BY p.sku",
    // A REAL against decimals: one value compares in float8 everywhere (exact); an IN list is
    // cast to float4 on PostgreSQL, a superset the local filter trims, so it takes no LIMIT:
    // float32(1.1) (SKU-01) comes first in the table and would use up the LIMIT.
    "MATCH (p:Product) WHERE p.weight > 1.1 RETURN p.sku ORDER BY p.sku",
    "MATCH (p:Product) WHERE p.weight > 1000.5 RETURN p.sku LIMIT 1",
    "MATCH (p:Product) WHERE p.weight IN [1.1, 2.2] RETURN p.sku ORDER BY p.sku",
    "MATCH (p:Product) WHERE p.weight IN [1.1, 16777216.0] RETURN p.sku LIMIT 1",
    // A DOUBLE compares in float8 everywhere: any float is pushed.
    "MATCH (c:Customer) WHERE c.score > 0.3 RETURN c.id ORDER BY c.id LIMIT 5",
    "MATCH (c:Customer) WHERE c.score IN [0.1, 0.2, 1.5] RETURN c.id ORDER BY c.id",
    // TIMESTAMPTZ, read as UTC text and compared (review I3).
    "MATCH (c:Customer) WHERE c.id <= 3 RETURN c.id, c.ratio, c.seen_at ORDER BY c.id",
    "MATCH (c:Customer) WHERE c.seen_at > '2024-01-05' RETURN count(c)",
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
        // Document grants: a Databricks aggregate under them runs at the warehouse.
        Some(ReadVisibility {
            principals: vec!["group:all".into()],
            knowledge_grants: Some(vec![format!("knowledge-doc:{}", "a".repeat(64))]),
            ..Default::default()
        }),
    ]
}

fn same_as_oracle(e: &Env, g: &VirtualGraph) {
    let oracle = e.oracle();
    // Every difference, not only the first: one defect must not hide another.
    let mut diffs = vec![];
    for v in readers() {
        for q in CORPUS {
            let (got, want) = (rows(g, v.as_ref(), q), rows(&oracle, v.as_ref(), q));
            if got != want {
                diffs.push(format!("{v:?}: {q}\n  got  {got:?}\n  want {want:?}"));
            }
        }
    }
    assert!(
        diffs.is_empty(),
        "{} differs from the oracle:\n{}",
        g.name(),
        diffs.join("\n")
    );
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

/// A string max stays local (collation), so the reduction reads every row in pages.
const FULL_SCAN: &str = "MATCH (c:Customer) RETURN count(c), max(c.name)";
const PLAIN_SCAN: &str = "MATCH (c:Customer) RETURN c.name";

#[test]
fn a_scan_over_the_row_cap_fails_with_a_client_error() {
    let Some(e) = env() else { return };
    brainwire_virtual::warehouse::set_max_rows(50);
    type Rows = Result<Vec<Vec<Out>>, String>;
    let results: Vec<(Rows, Rows, Rows, Rows, Rows)> = [e.redshift(), e.databricks()]
        .iter()
        .map(|src| {
            let g = e.graph("cap", src, false).unwrap();
            let run = |q: &str| try_run(&mut g.begin(None).unwrap(), q);
            assert_eq!(
                run("MATCH (c:Customer) RETURN c.name ORDER BY c.name LIMIT 3")
                    .unwrap()
                    .len(),
                3
            );
            assert_eq!(
                run("MATCH (c:Customer) RETURN count(DISTINCT c.name)")
                    .unwrap()
                    .len(),
                1
            );
            (
                run(PLAIN_SCAN),
                run(FULL_SCAN),
                run("MATCH (c:Customer {id: 3}) RETURN c.name"),
                // The warehouse counts: one row comes back, under any cap.
                run("MATCH (c:Customer) RETURN count(c)"),
                // The cap bounds the grouped rows: 300 groups are over it.
                run("MATCH (c:Customer) RETURN c.id, count(*)"),
            )
        })
        .collect();
    brainwire_virtual::warehouse::set_max_rows(1_000_000);
    for (wide, reduced, anchored, pushed, groups) in results {
        let err = wide.unwrap_err();
        assert!(err.contains("virtual_warehouse_max_rows (50)"), "{err}");
        assert!(err.contains("customers"), "{err}");
        assert_eq!(
            format!("{:?}", reduced.unwrap()),
            "[[Value(Int(300)), Value(Str(\"cust-300\"))]]"
        );
        assert_eq!(anchored.unwrap().len(), 1);
        assert_eq!(format!("{:?}", pushed.unwrap()), "[[Value(Int(300))]]");
        let err = groups.unwrap_err();
        assert!(err.contains("virtual_warehouse_max_rows (50)"), "{err}");
    }
}

/// A scan reading more bytes than the limit fails while it reads (N4).
#[test]
fn a_scan_over_the_byte_limit_fails_with_a_client_error() {
    let Some(e) = env() else { return };
    brainwire_virtual::warehouse::set_max_scan_bytes(20_000);
    let results: Vec<_> = [e.redshift(), e.databricks()]
        .iter()
        .map(|src| {
            let g = e.graph("bytes", src, false).unwrap();
            (
                try_run(&mut g.begin(None).unwrap(), PLAIN_SCAN),
                try_run(
                    &mut g.begin(None).unwrap(),
                    "MATCH (c:Customer {id: 3}) RETURN c.name",
                ),
            )
        })
        .collect();
    // A plain scan is a few tens of KB on the wire: under a 200,000-byte limit it must pass,
    // however many columns (Arrow buffers) its batches have (R2-1).
    brainwire_virtual::warehouse::set_max_scan_bytes(200_000);
    let under: Vec<_> = [e.redshift(), e.databricks()]
        .iter()
        .map(|src| {
            let g = e.graph("bytes", src, false).unwrap();
            try_run(&mut g.begin(None).unwrap(), PLAIN_SCAN)
        })
        .collect();
    brainwire_virtual::warehouse::set_max_scan_bytes(1 << 30);
    for (wide, anchored) in results {
        let err = wide.unwrap_err();
        assert!(err.contains("more than 20000 bytes"), "{err}");
        assert_eq!(anchored.unwrap().len(), 1);
    }
    for r in under {
        assert_eq!(r.unwrap().len(), 300);
    }
}

#[test]
fn a_deadline_cancels_the_remote_statement() {
    let Some(e) = env() else { return };
    // Redshift: a view that sleeps 50 ms a row (15 s in all). The count is a pushed aggregate;
    // a string max keeps the second statement a plain scan of the rows.
    let g = e.graph("rs", &e.redshift(), true).unwrap();
    for q in [
        "MATCH (s:Slow) RETURN count(s)",
        "MATCH (s:Slow) RETURN count(s), max(s.name)",
    ] {
        let mut txn = g.begin(None).unwrap();
        let started = Instant::now();
        let mut b = budget_with(
            Some(Duration::from_millis(500)),
            Arc::new(AtomicBool::new(false)),
        );
        let err = txn
            .run(q, &BTreeMap::new(), &mut b)
            .map(|_| ())
            .unwrap_err();
        assert!(err.to_string().contains("deadline"), "{q}: {err}");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "{q}: {:?}",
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
        assert_eq!(left, "0", "{q}: the remote statement is still running");
        // The aborted remote transaction is not silently replaced by a new snapshot.
        let later = try_run(&mut txn, "MATCH (c:Customer {id: 1}) RETURN c.name").unwrap_err();
        assert!(later.contains("start a new transaction"), "{q}: {later}");
    }

    // Databricks: a reset (the cancellation flag) cancels the running scan.
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let mut txn = g.begin(None).unwrap();
    // The first read pins the table, so the delayed statement below is the scan itself.
    try_run(&mut txn, "MATCH (c:Customer {id: 2}) RETURN c.name").unwrap();
    let before = e.seen().len();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 30000}"#));
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = cancel.clone();
    let t = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        flag.store(true, Ordering::Release);
    });
    let started = Instant::now();
    let mut b = budget_with(None, cancel);
    let r = txn
        .run(
            "MATCH (c:Customer {id: 3}) RETURN c.name",
            &BTreeMap::new(),
            &mut b,
        )
        .map(|_| ());
    t.join().unwrap();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 0}"#));
    let err = r.unwrap_err().to_string();
    assert!(err.contains("query cancelled"), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    e.assert_scan_cancelled(before);
}

impl Env {
    /// The statements the mock received, in order.
    fn seen(&self) -> Vec<serde_json::Value> {
        self.mock("GET", "/mock/state", None)["seen"]
            .as_array()
            .unwrap()
            .clone()
    }

    /// A scan statement submitted after `before` was cancelled through the API.
    fn assert_scan_cancelled(&self, before: usize) {
        let state = self.mock("GET", "/mock/state", None);
        let cancelled = state["cancelled"].as_array().unwrap();
        let scans: Vec<&serde_json::Value> = state["seen"].as_array().unwrap()[before..]
            .iter()
            .filter(|s| s["statement"].as_str().unwrap().contains("VERSION AS OF"))
            .collect();
        assert!(
            scans.iter().any(|s| cancelled.contains(&s["id"])),
            "no scan of this test was cancelled: {state}"
        );
    }

    fn pg_log(&self) -> String {
        let out = std::process::Command::new("docker")
            .args(["logs", &std::env::var("WH_PG_CONTAINER").unwrap()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr)
    }
}

/// The API holds a submitted statement for `wait_timeout`; the client must not wait there
/// past a deadline (review I4).
#[test]
fn a_databricks_deadline_cancels_the_running_scan_promptly() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let mut txn = g.begin(None).unwrap();
    try_run(&mut txn, "MATCH (c:Customer {id: 4}) RETURN c.name").unwrap();
    let before = e.seen().len();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 30000}"#));
    let started = Instant::now();
    let mut b = budget_with(
        Some(Duration::from_millis(500)),
        Arc::new(AtomicBool::new(false)),
    );
    let r = txn
        .run(
            "MATCH (c:Customer {id: 5}) RETURN c.name",
            &BTreeMap::new(),
            &mut b,
        )
        .map(|_| ());
    let elapsed = started.elapsed();
    e.mock("POST", "/mock/config", Some(r#"{"delay_ms": 0}"#));
    let err = r.unwrap_err().to_string();
    assert!(err.contains("deadline"), "{err}");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    e.assert_scan_cancelled(before);
}

/// Only a table without Delta history (a view) reads its latest state; any other failure of
/// `DESCRIBE HISTORY` fails the read (review I5).
#[test]
fn a_databricks_history_failure_fails_the_read_unless_the_table_is_a_view() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let q = "MATCH (c:Customer {id: 6}) RETURN c.name";
    let config = |err: &str| {
        let body = serde_json::json!({ "history_error": err }).to_string();
        e.mock("POST", "/mock/config", Some(&body));
    };
    config("[INSUFFICIENT_PERMISSIONS] User does not have permission MODIFY on table.");
    let denied = try_run(&mut g.begin(None).unwrap(), q);
    config("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'DESCRIBE HISTORY' expects a table.");
    let view = try_run(&mut g.begin(None).unwrap(), q);
    config("");
    let err = denied.unwrap_err();
    assert!(err.contains("INSUFFICIENT_PERMISSIONS"), "{err}");
    assert_eq!(view.unwrap().len(), 1);
    // EXPLAIN in that transaction shows the pin.
    let mut txn = g.begin(None).unwrap();
    try_run(&mut txn, q).unwrap();
    let out = try_run(&mut txn, &format!("EXPLAIN {q}")).unwrap();
    assert!(format!("{out:?}").contains("VERSION AS OF"), "{out:?}");
}

/// A list longer than one statement's worth, with a duplicate and with two values the
/// warehouse treats as equal ('AB', 'ab'), returns each row once (review C1).
#[test]
fn a_long_in_list_returns_each_row_once() {
    let Some(e) = env() else { return };
    let ids: Vec<String> = (1..=10_050).chain([1]).map(|i| i.to_string()).collect();
    let by_id = format!(
        "MATCH (c:Customer) WHERE c.id IN [{}] RETURN count(c) AS n, sum(c.id) AS s",
        ids.join(", ")
    );
    // `2.0` equals 2 on an integer column: one value, not one per part (N2).
    let by_float = format!(
        "MATCH (c:Customer) WHERE c.id IN [{}, 2.0] RETURN count(c) AS n, sum(c.id) AS s",
        (1..=10_050)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    );
    let nicks: Vec<String> = std::iter::once("'AB'".to_string())
        .chain((0..10_050).map(|i| format!("'zz{i}'")))
        .chain(["'ab'".to_string()])
        .collect();
    let by_nick = format!(
        "MATCH (c:Customer) WHERE c.nick IN [{}] RETURN c.id ORDER BY c.id",
        nicks.join(", ")
    );
    let oracle = e.oracle();
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("big", &src, false).unwrap();
        for q in [&by_id, &by_float, &by_nick] {
            assert_eq!(rows(&g, None, q), rows(&oracle, None, q), "{}", &q[..60]);
        }
    }
}

/// A Databricks IN list over 256 values is one statement with one parameter, not one
/// statement per 256 values (review I7).
#[test]
fn a_long_databricks_in_list_is_one_statement() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let ids: Vec<String> = (1..=300).map(|i| i.to_string()).collect();
    let before = e.seen().len();
    let q = format!(
        "MATCH (c:Customer) WHERE c.id IN [{}] RETURN count(c)",
        ids.join(", ")
    );
    assert_eq!(rows(&g, None, &q), rows(&e.oracle(), None, &q));
    let scans = e.seen()[before..]
        .iter()
        .filter(|s| {
            let s = s["statement"].as_str().unwrap();
            s.contains("VERSION AS OF") && s.contains("`customers`")
        })
        .count();
    assert_eq!(scans, 1);
}

/// A secret goes only to the host the environment names (review M3).
#[test]
fn credentials_go_only_to_the_host_the_environment_names() {
    let Some(e) = env() else { return };
    let host = std::env::var("PGHOST").unwrap();
    std::env::set_var("PGHOST", "other.example");
    let err = e.graph("rs", &e.redshift(), false).map(|_| ()).unwrap_err();
    // PGPASSWORD is for another host, but a ~/.pgpass line for this one still works (N1).
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pgpass");
    let line = format!(
        "127.0.0.1:{}:postgres:postgres:{}\n",
        e.pg_port,
        std::env::var("PGPASSWORD").unwrap()
    );
    std::fs::write(&file, line).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    std::env::set_var("PGPASSFILE", &file);
    let by_pgpass = e.graph("rs", &e.redshift(), false).map(|_| ());
    std::env::remove_var("PGPASSFILE");
    std::env::set_var("PGHOST", &host);
    assert!(err.contains("PGHOST"), "{err}");
    by_pgpass.unwrap();
    let host = std::env::var("DATABRICKS_HOST").unwrap();
    std::env::set_var("DATABRICKS_HOST", "https://other.example");
    let err = e
        .graph("dbx", &e.databricks(), false)
        .map(|_| ())
        .unwrap_err();
    std::env::set_var("DATABRICKS_HOST", &host);
    assert!(err.contains("DATABRICKS_HOST"), "{err}");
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
    // (Rows: a count over the join would go to the warehouse whole.)
    let q = "MATCH (c:Customer) WHERE c.id IN [5, 6] MATCH (c)-[o:ORDERED]->(p:Product) \
             RETURN o.order_id AS o ORDER BY o";
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let oracle = rows(&e.oracle(), None, q);
    let before = e.pg_log().lines().count();
    assert_eq!(rows(&g, None, q), oracle);
    // This query's orders scan was restricted to the two customers' keys.
    let log = e.pg_log();
    assert!(
        log.lines()
            .skip(before)
            .any(|l| l.contains("FROM \"shop\".\"orders\"")
                && (l.contains("\"customer_id\" IN (5, 6)")
                    || l.contains("\"customer_id\" IN (6, 5)"))),
        "no restricted orders scan in this query's PostgreSQL log"
    );
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let before = e.seen().len();
    assert_eq!(rows(&g, None, q), oracle);
    assert!(e.seen()[before..].iter().any(|s| {
        let s = s["statement"].as_str().unwrap();
        s.contains("`orders`") && s.contains("`customer_id` IN (")
    }));
}

/// A reduction read through the cursor answers as one read of the table, in a few round trips:
/// the pages grow from 1,000 rows, each `FETCH` staying within a single-node cluster's maximum.
#[test]
fn a_redshift_reduction_pages_by_bytes_not_by_a_thousand_rows() {
    let Some(e) = env() else { return };
    let table = format!("paged_{}", std::process::id());
    e.pg()
        .batch_execute(&format!(
            "CREATE TABLE shop.{table} (id bigint, name varchar(64));
             INSERT INTO shop.{table} SELECT i, 'n' || lpad(i::text, 6, '0') FROM generate_series(1, 9500) i;"
        ))
        .unwrap();
    let source = format!(
        r#"{{"kind": "redshift", "host": "127.0.0.1", "port": {}, "database": "postgres",
           "user": "postgres", "tables": {{"paged": "shop.{table}"}}}}"#,
        e.pg_port
    );
    let m = VirtualMapping::from_json(&format!(
        r#"{{"version": "1", "source": {source}, "nodes": [{{"label": "Paged", "table": "paged",
            "key": ["id"], "properties": {{"name": "name"}}}}]}}"#
    ))
    .unwrap();
    let g = VirtualGraph::open("paged", m, &options()).unwrap();
    let before = e.pg_log().lines().count();
    let r = try_run(
        &mut g.begin(None).unwrap(),
        "MATCH (p:Paged) RETURN count(p), min(p.name), max(p.name)",
    );
    let log = e.pg_log();
    e.pg()
        .batch_execute(&format!("DROP TABLE shop.{table}"))
        .unwrap();
    assert_eq!(
        format!("{:?}", r.unwrap()),
        r#"[[Value(Int(9500)), Value(Str("n000001")), Value(Str("n009500"))]]"#
    );
    let log: Vec<&str> = log.lines().skip(before).collect();
    let declared = log
        .iter()
        .position(|l| l.contains("DECLARE bw_copy") && l.contains(&table))
        .expect("the reduction reads through a cursor");
    // The log is shared with tests running alongside: only this backend's lines.
    let backend = log[declared].split_once('[').unwrap().1;
    let backend = format!("[{}]", backend.split_once(']').unwrap().0);
    let trips: Vec<usize> = log[declared..]
        .iter()
        .filter(|l| l.contains(&backend))
        .take_while(|l| !l.contains("CLOSE bw_copy"))
        .filter(|l| l.contains("statement: FETCH FORWARD"))
        .map(|l| l.matches("FETCH FORWARD 1000 ").count())
        .collect();
    assert_eq!(trips, [1, 4, 16], "{log:?}");
}

/// The server opens graphs (and may run queries) on async runtime threads; the PostgreSQL
/// client starts its own runtime, which must never happen on such a thread.
#[test]
fn a_redshift_graph_opens_and_reads_inside_an_async_runtime() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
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

/// The session settings and `BEGIN` travel as two statements: one implicit block must not decide
/// whether the snapshot transaction exists (N3). A REAL column is read widened to FLOAT8, since
/// Redshift prints a float4 with 8 digits and 9 are needed (I2-R); the PostgreSQL stand-in
/// prints shortest-exact output, so the statement text is what this checks.
#[test]
fn the_redshift_session_and_real_columns_are_read_exactly() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let before = e.pg_log().lines().count();
    let q = "MATCH (p:Product) WHERE p.weight = 1000.0000610351562 RETURN p.sku, p.weight";
    assert_eq!(rows(&g, None, q), rows(&e.oracle(), None, q));
    let log = e.pg_log();
    let new: Vec<&str> = log.lines().skip(before).collect();
    assert!(
        new.iter()
            .any(|l| l.ends_with("statement: BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")),
        "BEGIN was not sent on its own: {new:?}"
    );
    assert!(
        new.iter()
            .any(|l| l.contains("CAST(\"weight\" AS FLOAT8) AS \"weight\"")),
        "the REAL column was not widened: {new:?}"
    );
}

/// Every statement (and every hybrid bind batch) loads its own scans into DuckDB temp tables.
/// Those of the previous load must be freed, not kept until the transaction ends: DuckDB keeps
/// a table dropped inside an open transaction until it commits (review I1). With a 16 MiB
/// DuckDB and no spill, one full scan of `customers` fits; a hundred kept ones do not.
#[test]
fn repeated_scans_in_one_transaction_keep_duckdb_memory_flat() {
    let Some(e) = env() else { return };
    let small = DuckOptions {
        memory_limit_mib: 16,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    for src in [e.redshift(), e.databricks()] {
        let m = VirtualMapping::from_json(&mapping(&src, false)).unwrap();
        let g = VirtualGraph::open("flat", m, &small).unwrap();
        let mut txn = g.begin(None).unwrap();
        for i in 0..120 {
            let r = try_run(
                &mut txn,
                "MATCH (c:Customer) RETURN count(c), max(c.name), max(c.nick)",
            )
            .unwrap_or_else(|err| panic!("statement {i}: {err}"));
            assert_eq!(format!("{:?}", r[0][0]), "Value(Int(300))");
        }
    }
}

/// The bytes a scan buffers and copies into DuckDB are charged to the query's memory budget
/// (docs/warehouse-sources.md, Limits): a wide scan under a small query budget fails with the
/// memory error, not the row cap; the charge is released when the next statement drops the temp
/// table, so repeated scans under a small pool pass; and nothing stays reserved once the
/// transaction and the budget are gone.
#[test]
fn scan_memory_is_charged_to_the_query_budget_and_released() {
    let Some(e) = env() else { return };
    let begin = |pool: &Arc<QueryMemoryPool>, memory_bytes: usize| {
        ExternalQueryBudget::begin(
            &ExecutionLimits {
                memory_bytes,
                ..ExecutionLimits::default()
            },
            pool,
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap()
    };
    let run = |txn: &mut VirtualTxn, b: &mut ExternalQueryBudget| {
        txn.run(PLAIN_SCAN, &BTreeMap::new(), b)
            .map_err(|err| err.to_string())
    };
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("scanmem", &src, false).unwrap();
        // A wide scan under a 4 KiB query budget: the memory error, with the row cap far away.
        let pool = Arc::new(QueryMemoryPool::new(1 << 30));
        let err = run(&mut g.begin(None).unwrap(), &mut begin(&pool, 4 << 10)).unwrap_err();
        assert!(err.contains("query allocation guard exceeded"), "{err}");
        assert_eq!(pool.usage().reserved_bytes, 0);
        // The smallest pool a scan fits in (in 10% steps): its rows, the staging copy and the
        // table, about three times its size.
        let mut limit = 4 << 10;
        loop {
            let pool = Arc::new(QueryMemoryPool::new(limit));
            match run(&mut g.begin(None).unwrap(), &mut begin(&pool, usize::MAX)) {
                Ok(_) => break,
                Err(err) => assert!(err.contains("pool exhausted"), "{err}"),
            }
            limit += limit / 10;
        }
        // In that pool, many statements of one transaction pass only if each one's table gives
        // its charge back when the next one drops it (kept, they would need four times a scan).
        let pool = Arc::new(QueryMemoryPool::new(limit));
        let mut txn = g.begin(None).unwrap();
        for i in 0..30 {
            run(&mut txn, &mut begin(&pool, usize::MAX))
                .unwrap_or_else(|err| panic!("statement {i}: {err}"));
        }
        // The staging table stays resident (DuckDB frees a dropped table at the commit), so
        // the transaction holds about two thirds of what a scan needs at its peak.
        let held = pool.usage().reserved_bytes;
        assert!(
            held * 10 >= limit * 5,
            "the table and its staging copy are held: {held} of {limit}"
        );
        drop(txn);
        assert_eq!(pool.usage().reserved_bytes, 0, "accounting returns to zero");
    }
}

/// A connection closed before any response (a peer closing a reused keep-alive connection) is
/// retried once, for a statement and for the OAuth token request; a second drop fails the read.
#[test]
fn a_dropped_databricks_connection_is_retried_once() {
    let Some(e) = env() else { return };
    let dropped = |e: &Env| {
        e.mock("GET", "/mock/state", None)["dropped"]
            .as_array()
            .unwrap()
            .len()
    };
    let q = "MATCH (c:Customer {id: 9}) RETURN c.name";
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let before = dropped(&e);
    e.mock(
        "POST",
        "/mock/config",
        Some(r#"{"drop": {"/api/2.0/sql/statements": 1}}"#),
    );
    assert_eq!(rows(&g, None, q), rows(&e.oracle(), None, q));
    assert_eq!(dropped(&e), before + 1);

    e.mock(
        "POST",
        "/mock/config",
        Some(r#"{"drop": {"/api/2.0/sql/statements": 2}}"#),
    );
    let err = try_run(&mut g.begin(None).unwrap(), q).unwrap_err();
    assert!(err.contains("databricks request failed"), "{err}");
    assert_eq!(dropped(&e), before + 3);

    // OAuth M2M: the token request is dropped once, then answered.
    let token = std::env::var("DATABRICKS_TOKEN").unwrap();
    std::env::remove_var("DATABRICKS_TOKEN");
    std::env::set_var(
        "DATABRICKS_CLIENT_ID",
        std::env::var("MOCK_DATABRICKS_CLIENT_ID").unwrap(),
    );
    std::env::set_var(
        "DATABRICKS_CLIENT_SECRET",
        std::env::var("MOCK_DATABRICKS_CLIENT_SECRET").unwrap(),
    );
    e.mock(
        "POST",
        "/mock/config",
        Some(r#"{"drop": {"/oidc/v1/token": 1}}"#),
    );
    let m2m = e.graph("dbx", &e.databricks(), false);
    std::env::remove_var("DATABRICKS_CLIENT_ID");
    std::env::remove_var("DATABRICKS_CLIENT_SECRET");
    std::env::set_var("DATABRICKS_TOKEN", &token);
    let g = m2m.unwrap();
    assert_eq!(rows(&g, None, q).len(), 1);
    assert_eq!(dropped(&e), before + 4);
}

/// Backend process ids Brainwire's Redshift connections hold on the stand-in right now.
fn brainwire_backends(e: &Env) -> Vec<String> {
    let mut pids: Vec<String> = e
        .pg()
        .simple_query(
            "SELECT pid FROM pg_stat_activity WHERE application_name = 'brainwire' ORDER BY pid",
        )
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .collect();
    pids.sort();
    pids
}

/// Waits (up to 5 s) until the stand-in holds `n` Brainwire backends, and returns them.
fn backends_settle_at(e: &Env, n: usize) -> Vec<String> {
    let mut got = brainwire_backends(e);
    for _ in 0..50 {
        if got.len() == n {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        got = brainwire_backends(e);
    }
    got
}

const POINT: &str = "MATCH (c:Customer {id: 1}) RETURN c.name";

/// The pool is process-wide: start every pool test from an empty one with known settings.
fn fresh_pool(idle_secs: u64, size: usize) {
    brainwire_virtual::warehouse::set_pool(idle_secs, size);
    brainwire_virtual::warehouse::close_idle_connections();
}

#[test]
fn a_redshift_connection_is_reused_across_transactions() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    assert_eq!(backends_settle_at(&e, 0).len(), 0);
    try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    let first = backends_settle_at(&e, 1);
    assert_eq!(first.len(), 1, "one connection after the first transaction");
    for _ in 0..3 {
        try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    }
    // The same backend served all of them: nothing else connected.
    assert_eq!(brainwire_backends(&e), first);
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 1);
    // And the pooled connection is idle outside a transaction (nothing left open to hold a
    // snapshot or locks on the warehouse).
    let state = e
        .pg()
        .simple_query(&format!(
            "SELECT state FROM pg_stat_activity WHERE pid = {}",
            first[0]
        ))
        .unwrap()
        .into_iter()
        .find_map(|m| match m {
            postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap();
    assert_eq!(state, "idle", "a pooled connection holds no transaction");
}

#[test]
fn a_failed_or_cancelled_session_is_closed_never_pooled() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let g = e.graph("rs", &e.redshift(), true).unwrap();
    // A cancelled statement (deadline on the slow view).
    {
        let mut txn = g.begin(None).unwrap();
        let mut b = budget_with(
            Some(Duration::from_millis(300)),
            Arc::new(AtomicBool::new(false)),
        );
        let err = txn
            .run("MATCH (s:Slow) RETURN count(s)", &BTreeMap::new(), &mut b)
            .map(|_| ())
            .unwrap_err();
        assert!(err.to_string().contains("deadline"), "{err}");
    }
    assert_eq!(
        backends_settle_at(&e, 0).len(),
        0,
        "a cancelled session lives on"
    );
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 0);
    // The next transaction connects anew and works.
    assert!(rows(&g, None, POINT)[0].contains("cust-001"));
    assert_eq!(backends_settle_at(&e, 1).len(), 1);
}

#[test]
fn pooled_connections_never_share_a_snapshot() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let name = |r: Vec<Vec<Out>>| format!("{:?}", r[0][0]);
    let mut pg = e.pg();
    // Transaction 1 reads and ends: its connection goes to the pool.
    assert!(name(try_run(&mut g.begin(None).unwrap(), POINT).unwrap()).contains("cust-001"));
    pg.batch_execute("UPDATE shop.customers SET name = 'changed' WHERE id = 1")
        .unwrap();
    let first = brainwire_backends(&e);
    assert_eq!(first.len(), 1);
    // Transaction 2 takes that very connection: it sees the committed row.
    let mut second = g.begin(None).unwrap();
    assert!(name(try_run(&mut second, POINT).unwrap()).contains("changed"));
    assert_eq!(
        brainwire_backends(&e),
        first,
        "transaction 2 did not reuse it"
    );
    // While 2 is open and has read, another change commits. 2 keeps its snapshot; transaction 3,
    // on a connection of its own, sees the change.
    pg.batch_execute("UPDATE shop.customers SET name = 'changed again' WHERE id = 1")
        .unwrap();
    let mut third = g.begin(None).unwrap();
    let third_sees = name(try_run(&mut third, POINT).unwrap());
    let second_sees = name(try_run(&mut second, POINT).unwrap());
    pg.batch_execute("UPDATE shop.customers SET name = 'cust-001' WHERE id = 1")
        .unwrap();
    assert!(
        second_sees.contains("changed") && !second_sees.contains("again"),
        "{second_sees}"
    );
    assert!(third_sees.contains("changed again"), "{third_sees}");
}

#[test]
fn idle_connections_are_closed_after_the_idle_time() {
    let Some(e) = env() else { return };
    fresh_pool(1, 8);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    assert_eq!(backends_settle_at(&e, 1).len(), 1);
    // Closed by the reaper, with no transaction asking.
    assert_eq!(
        backends_settle_at(&e, 0).len(),
        0,
        "the idle connection stayed open"
    );
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 0);
    // The next transaction opens a new one.
    assert!(rows(&g, None, POINT)[0].contains("cust-001"));
    fresh_pool(60, 8);
}

#[test]
fn the_pool_keeps_at_most_its_size_of_idle_connections() {
    let Some(e) = env() else { return };
    fresh_pool(60, 2);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    // Four concurrent transactions hold four connections.
    let mut open: Vec<_> = (0..4).map(|_| g.begin(None).unwrap()).collect();
    for t in &mut open {
        try_run(t, POINT).unwrap();
    }
    assert_eq!(brainwire_backends(&e).len(), 4);
    drop(open);
    assert_eq!(backends_settle_at(&e, 2).len(), 2, "two kept, two closed");
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 2);
    // Size 0: no pool at all.
    fresh_pool(60, 0);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    assert_eq!(backends_settle_at(&e, 0).len(), 0);
    fresh_pool(60, 8);
}

#[test]
fn databricks_pins_every_table_of_a_statement_before_its_first_scan() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let before = e.seen().len();
    let q = "MATCH (c:Customer {id: 7})-[o:ORDERED]->(p:Product) RETURN c.name, p.title";
    let mut txn = g.begin(None).unwrap();
    assert_eq!(
        try_run(&mut txn, q).unwrap().len(),
        rows(&e.oracle(), None, q).len()
    );
    let seen = e.seen();
    let kinds: Vec<bool> = seen[before..]
        .iter()
        .map(|s| s["statement"].as_str().unwrap())
        .filter(|s| s.contains("DESCRIBE HISTORY") || s.contains("VERSION AS OF"))
        .map(|s| s.contains("DESCRIBE HISTORY"))
        .collect();
    // Three tables: three pins, all before the first scan.
    assert_eq!(&kinds[..3], &[true, true, true], "{kinds:?}");
    assert!(kinds[3..].iter().all(|pin| !pin), "{kinds:?}");
    // A later statement of the transaction pins nothing again.
    let mark = e.seen().len();
    try_run(&mut txn, q).unwrap();
    assert!(e.seen()[mark..].iter().all(|s| !s["statement"]
        .as_str()
        .unwrap()
        .contains("DESCRIBE HISTORY")));
}

/// Pauses the stand-in's PostgreSQL (its kernel keeps acknowledging TCP, its process answers
/// nothing: a stalled warehouse) and unpauses on drop, and on its own after `max`.
struct Paused(Option<std::thread::JoinHandle<()>>, Arc<AtomicBool>);

impl Paused {
    fn docker(verb: &str) {
        let c = std::env::var("WH_PG_CONTAINER").unwrap();
        let ok = std::process::Command::new("docker")
            .args([verb, &c])
            .output()
            .unwrap()
            .status
            .success();
        assert!(ok, "docker {verb} failed");
    }

    /// Unpauses after `after` (it is the test's recovery moment), or when dropped.
    fn new(after: Duration) -> Self {
        Self::docker("pause");
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        let t = std::thread::spawn(move || {
            let until = Instant::now() + after;
            while Instant::now() < until && !flag.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(50));
            }
            Paused::docker("unpause");
        });
        Self(Some(t), done)
    }

    fn unpause(mut self) {
        self.1.store(true, Ordering::Release);
        self.0.take().unwrap().join().unwrap();
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        if let Some(t) = self.0.take() {
            self.1.store(true, Ordering::Release);
            let _ = t.join();
        }
    }
}

/// A warehouse that stops answering must not hold a Bolt transaction for minutes: the pooled
/// `BEGIN` honours the deadline, the end-of-transaction `ROLLBACK` is bounded and its connection
/// closed, and a `BEGIN` with no deadline gives up on the stalled connection and opens another.
#[test]
fn a_stalled_warehouse_fails_within_seconds_and_nothing_stalled_is_pooled() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 1);

    // 1. A pooled connection, a stalled server, a 1 s deadline: fails in about 2 s, not never.
    let pause = Paused::new(Duration::from_secs(20));
    let mut txn = g.begin(None).unwrap();
    let started = Instant::now();
    let mut b = budget_with(
        Some(Duration::from_secs(1)),
        Arc::new(AtomicBool::new(false)),
    );
    let err = txn
        .run(POINT, &BTreeMap::new(), &mut b)
        .map(|_| ())
        .unwrap_err();
    assert!(err.to_string().contains("deadline"), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    drop(txn);
    pause.unpause();
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 0);

    // 2. A clean transaction ends while the server stalls: the drop returns within seconds
    // and the connection is not kept.
    let mut txn = g.begin(None).unwrap();
    try_run(&mut txn, POINT).unwrap();
    let pause = Paused::new(Duration::from_secs(20));
    let started = Instant::now();
    drop(txn);
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "{:?}",
        started.elapsed()
    );
    pause.unpause();
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 0);

    // 3. No deadline: a pooled connection stalls for a few seconds. The transaction gives up
    // on it and opens a fresh connection, which works once the server answers again.
    try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 1);
    let pause = Paused::new(Duration::from_secs(7));
    let started = Instant::now();
    let rows = try_run(&mut g.begin(None).unwrap(), POINT).unwrap();
    assert!(format!("{rows:?}").contains("cust-001"), "{rows:?}");
    assert!(
        started.elapsed() < Duration::from_secs(14),
        "{:?}",
        started.elapsed()
    );
    pause.unpause();
    fresh_pool(60, 8);
}

/// A statement the warehouse rejects (a server error, not a cancel) closes its connection too.
#[test]
fn a_server_error_closes_the_connection_instead_of_pooling_it() {
    let Some(e) = env() else { return };
    fresh_pool(60, 8);
    let source = format!(
        r#"{{"kind": "redshift", "host": "127.0.0.1", "port": {}, "database": "postgres",
           "user": "postgres", "tables": {{"bad": "shop.failing_customers"}}}}"#,
        e.pg_port
    );
    let text = format!(
        r#"{{"version": "1", "source": {source}, "nodes": [{{"label": "Bad", "table": "bad",
           "key": ["id"], "properties": {{"name": "name"}}}}], "edges": []}}"#
    );
    let g = VirtualGraph::open(
        "rs_bad",
        VirtualMapping::from_json(&text).unwrap(),
        &options(),
    )
    .unwrap();
    let err = try_run(&mut g.begin(None).unwrap(), "MATCH (b:Bad) RETURN count(b)").unwrap_err();
    assert!(err.contains("division by zero"), "{err}");
    assert_eq!(
        backends_settle_at(&e, 0).len(),
        0,
        "an errored session lives on"
    );
    assert_eq!(brainwire_virtual::warehouse::idle_connections(), 0);
}

/// One failing pin fails the statement before any scan is sent.
#[test]
fn a_failing_databricks_pin_fails_the_statement_before_any_scan() {
    let Some(e) = env() else { return };
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let q = "MATCH (c:Customer {id: 7})-[o:ORDERED]->(p:Product) RETURN c.name, p.title";
    let before = e.seen().len();
    let body = serde_json::json!({"history_error": "[INSUFFICIENT_PERMISSIONS] no access"});
    e.mock("POST", "/mock/config", Some(&body.to_string()));
    let r = try_run(&mut g.begin(None).unwrap(), q);
    e.mock("POST", "/mock/config", Some(r#"{"history_error": ""}"#));
    assert!(r.unwrap_err().contains("INSUFFICIENT_PERMISSIONS"));
    let scans = e.seen()[before..]
        .iter()
        .filter(|s| s["statement"].as_str().unwrap().contains("VERSION AS OF"))
        .count();
    assert_eq!(scans, 0, "a scan was sent after a failed pin");
}

/// Aggregates over one table: the warehouse computes them for an unrestricted reader (`true`),
/// DuckDB for a restricted one or for a shape it keeps local (`false`); both return the oracle's
/// rows, NULLs, empty inputs, integer avg, DECIMAL and REAL columns, boolean groups and a sum that
/// overflows only in between included.
const AGGREGATES: &[(&str, bool)] = &[
    // Joins: the warehouse joins and pre-aggregates, the local statement re-aggregates. The
    // product's string key is compared again locally; `nick` ('AB' and 'ab' are one value
    // under the stand-ins' case-insensitive collation) groups by its bytes.
    ("MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN count(o)", true),
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN c.region AS r, count(o) AS n, \
         sum(o.qty) AS q, avg(o.qty) AS a, min(c.score) AS lo, max(o.qty) AS hi ORDER BY r",
        true,
    ),
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN c.nick AS k, count(*) AS n ORDER BY k",
        true,
    ),
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) WHERE c.nick = 'ab' OR c.nick = 'AB' \
         RETURN c.nick AS k, count(o) AS n ORDER BY k",
        true,
    ),
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) WHERE c.nick IN ['ab', 'n3'] AND c.id <= 100 \
         RETURN count(o) AS n, count(DISTINCT p.sku) AS d",
        true,
    ),
    (
        "MATCH (c:Customer)-[:ORDERED]->(p:Product)<-[:ORDERED]-(d:Customer) WHERE c.id = 7 \
         RETURN d.id AS d, count(*) AS n ORDER BY n DESC, d LIMIT 5",
        true,
    ),
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) WHERE c.name STARTS WITH 'cust-01' \
         RETURN p.sku AS s, sum(o.qty) AS q ORDER BY s",
        true,
    ),
    // A float sum depends on the order of additions: local.
    (
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN sum(c.score)",
        false,
    ),
    ("MATCH (c:Customer) RETURN count(c)", true),
    (
        "MATCH (c:Customer) RETURN count(*), count(c.nick), count(c.score), sum(c.id), avg(c.id), \
         min(c.id), max(c.id), min(c.score), max(c.ratio)",
        true,
    ),
    // Nothing matches: count 0, sum 0, avg and min NULL; with a group key, no row.
    (
        "MATCH (c:Customer) WHERE c.id > 1000 RETURN count(c), sum(c.id), avg(c.id), min(c.id)",
        true,
    ),
    ("MATCH (c:Customer) WHERE c.id > 1000 RETURN c.active, count(c)", true),
    (
        "MATCH (c:Customer) RETURN c.active AS a, count(*) AS n, sum(c.id) AS s ORDER BY a",
        true,
    ),
    (
        "MATCH (c:Customer) WHERE c.id IN [1, 2, 3, 50, 77] AND c.score >= 1 \
         RETURN count(DISTINCT c.id), avg(c.id)",
        true,
    ),
    (
        "MATCH (c:Customer) WHERE c.score >= 100 RETURN c.id AS k, count(*) AS n ORDER BY k DESC LIMIT 3",
        true,
    ),
    ("MATCH (c:Customer) WHERE c.nick IS NULL RETURN count(c), max(c.id)", true),
    (
        "MATCH (c:Customer) RETURN count(c) + 1 AS n, CASE WHEN max(c.id) > 10 THEN 'many' ELSE 'few' END AS k",
        true,
    ),
    // REAL: min and max read as FLOAT8 on Redshift; a REAL keeps single precision.
    (
        "MATCH (p:Product) RETURN min(p.weight), max(p.weight), count(p.weight)",
        true,
    ),
    // An integer up to 2^24 is exact as a float4 and a float8: every engine compares it alike.
    ("MATCH (p:Product) WHERE p.weight <> 16777216 RETURN count(p)", true),
    // Past 2^24, DuckDB compares a REAL with an integer as float4 (16777217 rounds to 16777216)
    // and Redshift as float8: the warehouse would count the 16777216 row (review I1).
    ("MATCH (p:Product) WHERE p.weight <> 16777217 RETURN count(p)", false),
    ("MATCH (p:Product) WHERE p.weight < 16777217 RETURN count(p)", false),
    // An IN list over a REAL is cast to float4 on PostgreSQL (its common type), and DuckDB
    // compares it in double: float32(1.1) is matched there and not here (re-review I1-R). A float
    // not exact in float4 keeps the aggregate local, in a list or a comparison.
    ("MATCH (p:Product) WHERE p.weight IN [1.1, 2.2] RETURN count(p)", false),
    ("MATCH (p:Product) WHERE p.weight > 1.1 RETURN count(p)", false),
    // Floats exact in float4 (and integers up to 2^24) compare alike in either precision.
    (
        "MATCH (p:Product) WHERE p.weight IN [2.5, 1000.00006103515625, 16777216.0, 3] \
         RETURN count(p)",
        true,
    ),
    // A DOUBLE filter with floats no float4 holds: exact in float8, pushed.
    (
        "MATCH (c:Customer) WHERE c.score > 0.3 AND c.ratio <= 50.1 RETURN count(c), sum(c.id)",
        true,
    ),
    // DECIMAL(18,0), integer column of another width, boolean group with NULL, NULL-only sums.
    (
        "MATCH (e:Entry) WHERE e.grp <> 2 RETURN e.grp AS g, sum(e.amount) AS s, avg(e.amount) AS a, \
         count(e.amount) AS n, sum(e.units) AS u, min(e.units) AS lo, avg(e.units) AS au ORDER BY g",
        true,
    ),
    (
        "MATCH (e:Entry) RETURN e.flag AS f, count(*) AS n, max(e.grp) AS m ORDER BY f",
        true,
    ),
    (
        "MATCH (e:Entry) WHERE e.grp = 1 RETURN sum(e.amount), count(DISTINCT e.flag)",
        true,
    ),
    // A deviation over a group key needs the rows of the group.
    (
        "MATCH (e:Entry) WHERE e.grp >= 2 RETURN e.grp AS g, sum(e.grp) AS s, stDev(e.grp) AS d ORDER BY g",
        false,
    ),
    (
        "MATCH (e:Entry) WHERE e.grp >= 4 RETURN sum(e.amount), avg(e.amount), sum(DISTINCT e.grp)",
        true,
    ),
    // Left local: string keys, string DISTINCT and string max, a string filter.
    (
        "MATCH (c:Customer) RETURN c.region AS r, count(*) AS n ORDER BY r",
        false,
    ),
    ("MATCH (c:Customer) RETURN count(DISTINCT c.nick), max(c.nick)", false),
    ("MATCH (c:Customer) WHERE c.nick = 'ab' RETURN count(c)", false),
];

/// The local SQL and pushed statements `EXPLAIN` shows for an unrestricted reader.
fn explain(g: &VirtualGraph, q: &str) -> String {
    let out = try_run(&mut g.begin(None).unwrap(), &format!("EXPLAIN {q}")).unwrap();
    let Out::Value(brainwire_core::value::Value::Str(text)) = &out[0][3] else {
        panic!("{out:?}")
    };
    text.clone()
}

#[test]
fn aggregates_return_the_oracle_rows() {
    let Some(e) = env() else { return };
    let oracle = e.oracle();
    let mut diffs = vec![];
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("agg", &src, false).unwrap();
        for (q, pushed) in AGGREGATES {
            // The shape went to the warehouse, or stayed local, as intended: the oracle
            // comparison alone cannot tell the two apart.
            let text = explain(&g, q);
            if text.contains("bw:a0") != *pushed {
                diffs.push(format!("pushed should be {pushed}: {q}\n{text}"));
            }
            for v in readers() {
                let (got, want) = (rows(&g, v.as_ref(), q), rows(&oracle, v.as_ref(), q));
                if got != want {
                    diffs.push(format!("{v:?}: {q}\n  got  {got:?}\n  want {want:?}"));
                }
            }
        }
    }
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    // Something non-trivial came back.
    let g = e.graph("agg", &e.redshift(), false).unwrap();
    assert_eq!(
        rows(
            &g,
            None,
            "MATCH (e:Entry) WHERE e.grp = 1 RETURN sum(e.amount)"
        ),
        [format!("[Value(Int({}))]", i64::MAX)]
    );
}

/// A DECIMAL with a scale reads as a float (the stored engine has no decimal type), the same
/// from Redshift, Databricks and a DuckDB file: values, a filter and aggregates.
#[test]
fn decimals_with_a_scale_read_as_floats() {
    let Some(e) = env() else { return };
    let oracle = e.oracle();
    let queries = [
        "MATCH (e:Entry) RETURN e.id AS i, e.price AS p ORDER BY i",
        "MATCH (e:Entry) WHERE e.price > 0.1 AND e.price <= 5.5 RETURN count(e), min(e.price)",
        "MATCH (e:Entry) WHERE e.price = 0.7 OR e.price IN [-2.63, 1.5] RETURN e.id ORDER BY e.id",
        "MATCH (e:Entry) RETURN e.grp AS g, sum(e.price) AS s, max(e.price) AS m, \
         avg(e.price) AS a ORDER BY g",
        "MATCH (e:Entry) RETURN toString(e.price) AS t, e.price * 2 AS d ORDER BY e.id LIMIT 3",
    ];
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("dec", &src, false).unwrap();
        for q in queries {
            assert_eq!(rows(&g, None, q), rows(&oracle, None, q), "{q}");
        }
    }
    let first = rows(&oracle, None, "MATCH (e:Entry {id: 1}) RETURN e.price");
    assert_eq!(first, ["[Value(Float(-2.63))]"]);
}

/// A statement that fails after loading some of its scans (the query budget refuses a later one)
/// gives their charges back when the source transaction restarts, with the transaction still
/// open: nothing stays reserved, and the same transaction runs the next query.
#[test]
fn a_failed_statement_releases_its_scan_charges() {
    let Some(e) = env() else { return };
    let many =
        "MATCH (c:Customer)-[o:ORDERED]->(p:Product) RETURN count(*), max(c.name), max(p.title)";
    let small = "MATCH (c:Customer {id: 3}) RETURN c.name";
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("failrel", &src, false).unwrap();
        let mut failures = 0;
        let mut limit = 8 << 10;
        loop {
            let pool = Arc::new(QueryMemoryPool::new(limit));
            let mut txn = g.begin(None).unwrap();
            let mut b = budget_in(&pool);
            match txn.run(many, &BTreeMap::new(), &mut b) {
                Ok(_) => break,
                Err(err) => {
                    let err = err.to_string();
                    assert!(err.contains("pool exhausted"), "{err}");
                    failures += 1;
                }
            }
            // Transaction still open, budget still alive: nothing of the failed scans is held,
            // and the next (small) query is not refused for their leftovers.
            drop(b);
            assert_eq!(pool.usage().reserved_bytes, 0, "limit {limit}");
            let mut b = budget_in(&pool);
            assert_eq!(
                txn.run(small, &BTreeMap::new(), &mut b).unwrap().rows.len(),
                1
            );
            limit += limit / 4;
        }
        assert!(failures > 0);
    }
}

fn budget_in(pool: &Arc<QueryMemoryPool>) -> ExternalQueryBudget {
    ExternalQueryBudget::begin(&ExecutionLimits::default(), pool, Arc::default()).unwrap()
}

/// An integer column compared with a float literal of magnitude 2^53 or more is not pushed: DuckDB
/// compares in float8 (the integers 2^63-1 and 2^63 are one value), a warehouse may compare
/// exactly, and the rows it drops are gone for good (review N3). Below 2^53 both agree.
#[test]
fn a_big_float_literal_on_an_integer_column_is_not_pushed() {
    let Some(e) = env() else { return };
    let oracle = e.oracle();
    // The statements sent to the warehouse, without the local SQL before them.
    let pushed = |g: &VirtualGraph, q: &str| {
        let text = explain(g, q);
        text.split("-- bw_scan").skip(1).collect::<String>()
    };
    for (name, src, quote) in [("rs", e.redshift(), '"'), ("dbx", e.databricks(), '`')] {
        let g = e.graph(name, &src, false).unwrap();
        for q in [
            "MATCH (e:Entry) WHERE e.amount = 9223372036854775807.0 RETURN e.id ORDER BY e.id",
            "MATCH (e:Entry) WHERE e.amount >= 9007199254740992.0 RETURN e.id ORDER BY e.id",
            "MATCH (e:Entry) WHERE e.amount < -9007199254740993.0 RETURN e.id ORDER BY e.id",
        ] {
            let sent = pushed(&g, q);
            assert!(
                !sent.contains(&format!("{quote}amount{quote} ")),
                "{q}\n{sent}"
            );
            assert_eq!(rows(&g, None, q), rows(&oracle, None, q), "{name}: {q}");
        }
        // Not pushed, however it is written: an IN list, the operands reversed, `<>`.
        for q in [
            "MATCH (e:Entry) WHERE e.amount IN [9007199254740993.0, 5.0] RETURN e.id ORDER BY e.id",
            "MATCH (e:Entry) WHERE 9223372036854775807.0 = e.amount RETURN e.id ORDER BY e.id",
            "MATCH (e:Entry) WHERE e.amount <> 9007199254740992.0 RETURN e.id ORDER BY e.id",
        ] {
            let sent = pushed(&g, q);
            assert!(
                !sent.contains(&format!("{quote}amount{quote} ")),
                "{q}\n{sent}"
            );
            assert_eq!(rows(&g, None, q), rows(&oracle, None, q), "{name}: {q}");
        }
        // The boundary: 2^53 - 1 is exact on both sides and is pushed; 2^53 and -2^53 are not.
        for (lit, is_pushed) in [
            ("9007199254740991.0", true),
            ("-9007199254740991.0", true),
            ("9007199254740992.0", false),
            ("-9007199254740992.0", false),
        ] {
            let q = format!("MATCH (e:Entry) WHERE e.amount >= {lit} RETURN e.id ORDER BY e.id");
            let sent = pushed(&g, &q);
            let found = sent.contains(&format!("{quote}amount{quote} >="));
            assert_eq!(found, is_pushed, "{q}\n{sent}");
            assert_eq!(rows(&g, None, &q), rows(&oracle, None, &q), "{name}: {q}");
        }
        let small = "MATCH (e:Entry) WHERE e.amount >= 1000.0 RETURN e.id ORDER BY e.id";
        assert!(pushed(&g, small).contains(&format!("{quote}amount{quote} >=")));
        assert_eq!(rows(&g, None, small), rows(&oracle, None, small), "{name}");
    }
    // The first query matches something, or the comparison proves nothing.
    let q = "MATCH (e:Entry) WHERE e.amount = 9223372036854775807.0 RETURN e.id ORDER BY e.id";
    assert!(!rows(&oracle, None, q).is_empty());
}

/// A sum past BIGINT fails as it does locally, never wraps or truncates: the stored engine's
/// overflow error.
#[test]
fn an_aggregate_overflow_fails_like_the_local_one() {
    let Some(e) = env() else { return };
    let q = "MATCH (e:Entry) RETURN e.grp AS g, sum(e.amount) AS s ORDER BY g";
    let head = |m: String| m.split(" when casting").next().unwrap().to_string();
    let want = head(try_run(&mut e.oracle().begin(None).unwrap(), q).unwrap_err());
    assert!(want.contains("integer overflow in sum"), "{want}");
    for src in [e.redshift(), e.databricks()] {
        let g = e.graph("agg", &src, false).unwrap();
        let got = try_run(&mut g.begin(None).unwrap(), q).unwrap_err();
        assert_eq!(head(got), want);
    }
}

/// The warehouse receives the aggregate itself, and EXPLAIN shows it.
#[test]
fn an_aggregate_is_sent_to_the_warehouse() {
    let Some(e) = env() else { return };
    let q = "MATCH (e:Entry) WHERE e.grp >= 4 RETURN e.flag, count(*), sum(e.amount)";
    for (name, src, needle) in [
        (
            "rs",
            e.redshift(),
            "SELECT \"flag\", count(*) AS \"bw:a0\", sum(CAST(\"amount\" AS DECIMAL(38,0))) AS \"bw:a1\" \
             FROM \"shop\".\"entries\" WHERE \"id\" IS NOT NULL AND \"grp\" >= $1 GROUP BY \"flag\"",
        ),
        (
            "dbx",
            e.databricks(),
            "SELECT `flag`, count(*) AS `bw:a0`, sum(CAST(`amount` AS DECIMAL(38,0))) AS `bw:a1` \
             FROM `shop`.`entries`",
        ),
    ] {
        let g = e.graph(name, &src, false).unwrap();
        let out = try_run(&mut g.begin(None).unwrap(), &format!("EXPLAIN {q}")).unwrap();
        let Out::Value(brainwire_core::value::Value::Str(text)) = &out[0][3] else {
            panic!("{out:?}")
        };
        assert!(text.contains(needle), "{text}");
        // A restricted reader's aggregate goes too where its ACL is pushed exactly (a
        // Databricks string array); on Redshift (JSON text) it stays local.
        let v = ReadVisibility {
            principals: vec!["group:all".into()],
            ..Default::default()
        };
        let out = try_run(&mut g.begin(Some(&v)).unwrap(), &format!("EXPLAIN {q}")).unwrap();
        let text = format!("{out:?}");
        assert_eq!(text.contains("bw:a0"), name == "dbx", "{text}");
        if name == "dbx" {
            assert!(text.contains("array_contains(`acl_allow`"), "{text}");
        }
    }
    let g = e.graph("rs", &e.redshift(), false).unwrap();
    let before = e.pg_log().lines().count();
    rows(&g, None, q);
    let log = e.pg_log();
    assert!(
        log.lines()
            .skip(before)
            .any(|l| l.contains("count(*) AS \"bw:a0\"") && l.contains("GROUP BY \"flag\"")),
        "no aggregate statement in the PostgreSQL log"
    );
    let g = e.graph("dbx", &e.databricks(), false).unwrap();
    let before = e.seen().len();
    rows(&g, None, q);
    assert!(e.seen()[before..].iter().any(|s| {
        let s = s["statement"].as_str().unwrap();
        s.contains("count(*) AS `bw:a0`")
            && s.contains("VERSION AS OF")
            && s.contains("GROUP BY `flag`")
    }));
}

/// A DOUBLE filter goes to the warehouse with any float; a REAL one with any float, and with an
/// integer only up to 2^24 (past it the warehouse would drop rows DuckDB keeps). Rows are
/// compared with the oracle in the corpus.
#[test]
fn double_filters_are_pushed_and_real_ones_only_when_exact() {
    let Some(e) = env() else { return };
    for (name, src, quote) in [("rs", e.redshift(), '"'), ("dbx", e.databricks(), '`')] {
        let q = |c: &str| format!("{quote}{c}{quote}");
        let g = e.graph(name, &src, false).unwrap();
        let scans = |cypher: &str| {
            explain(&g, cypher)
                .lines()
                .filter(|l| l.starts_with("-- bw_scan"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        for (cypher, pushed, needle) in [
            (
                "MATCH (c:Customer) WHERE c.score > 0.3 RETURN c.id",
                true,
                format!("{} > ", q("score")),
            ),
            (
                "MATCH (c:Customer) WHERE c.score IN [0.1, 0.2] RETURN c.id",
                true,
                format!("{} IN (", q("score")),
            ),
            (
                "MATCH (p:Product) WHERE p.weight > 2.5 RETURN p.sku",
                true,
                format!("{} > ", q("weight")),
            ),
            (
                "MATCH (p:Product) WHERE p.weight = 16777217 RETURN p.sku",
                false,
                format!("{} = ", q("weight")),
            ),
            // Decimals against a REAL go to a scan (an aggregate keeps them local).
            (
                "MATCH (p:Product) WHERE p.weight > 1.1 RETURN p.sku",
                true,
                format!("{} > ", q("weight")),
            ),
            (
                "MATCH (p:Product) WHERE p.weight IN [1.1, 2.2] RETURN p.sku",
                true,
                format!("{} IN (", q("weight")),
            ),
        ] {
            let text = scans(cypher);
            assert_eq!(text.contains(&needle), pushed, "{name}: {cypher}\n{text}");
        }
    }
}

/// `entity_id IN $ids` reaches the warehouse as an IN on the key, as the equality anchor does:
/// an integer key gets the values that are an integer's canonical text (no other text equals a
/// cast integer), a string key the strings (a superset, re-checked locally). Duplicates, a list
/// split over statements, and an aggregate over it included.
#[test]
fn an_entity_id_in_list_is_pushed_as_a_key_in_list() {
    let Some(e) = env() else { return };
    use brainwire_core::value::Value;
    let text = |v: &[&str]| Value::List(v.iter().map(|s| Value::Str(s.to_string())).collect());
    let ints = |n: i64, extra: &[&str]| {
        let mut v: Vec<Value> = (1..=n).map(|i| Value::Str(i.to_string())).collect();
        v.extend(extra.iter().map(|s| Value::Str(s.to_string())));
        Value::List(v)
    };
    let odd = ["007", "x", "42", "-0", " 5", "+9"];
    let query = |g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str, ids: &Value| {
        let params = BTreeMap::from([("ids".to_string(), ids.clone())]);
        let mut b = budget_with(None, Arc::new(AtomicBool::new(false)));
        let out = g.begin(v).unwrap().run(q, &params, &mut b);
        out.unwrap_or_else(|err| panic!("{}: {q}: {err}", g.name()))
            .rows
    };
    let run = |g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str, ids: &Value| {
        let rows = query(g, v, q, ids);
        rows.iter().map(|r| format!("{r:?}")).collect::<Vec<_>>()
    };
    let cases = [
        // 10,056 values: one statement of 10,000 and one of the rest.
        (
            "MATCH (c:Customer) WHERE c.entity_id IN $ids RETURN c.id ORDER BY c.id",
            ints(10_050, &odd),
            ("\"id\" IN (", "array_contains(from_json("),
            false,
        ),
        (
            "MATCH (c:Customer) WHERE c.entity_id IN $ids RETURN count(c), sum(c.id)",
            ints(1_000, &odd),
            ("\"id\" IN (", "array_contains(from_json("),
            true,
        ),
        (
            "MATCH (p:Product) WHERE p.entity_id IN $ids RETURN p.sku ORDER BY p.sku",
            text(&["SKU-01", "sku-02", "SKU-03", "SKU-03", "SKU-40"]),
            ("\"sku\" IN (", "`sku` IN ("),
            false,
        ),
    ];
    let oracle = e.oracle();
    for (name, src) in [("rs", e.redshift()), ("dbx", e.databricks())] {
        let g = e.graph(name, &src, false).unwrap();
        for (q, ids, (rs, dbx), aggregate) in &cases {
            let out = query(&g, None, &format!("EXPLAIN {q}"), ids);
            let Out::Value(Value::Str(explain)) = &out[0][3] else {
                panic!("{out:?}")
            };
            let needle = if name == "rs" { rs } else { dbx };
            let scan = explain.split("-- bw_scan").nth(1).unwrap_or("");
            assert!(scan.contains(needle), "{name}: {q}: no pushed IN\n{scan}");
            assert_eq!(explain.contains("bw:a0"), *aggregate, "{name}: {q}");
            for v in readers() {
                let (got, want) = (
                    run(&g, v.as_ref(), q, ids),
                    run(&oracle, v.as_ref(), q, ids),
                );
                assert_eq!(got, want, "{name} {v:?}: {q}");
            }
        }
    }
}
