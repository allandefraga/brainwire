#![cfg(feature = "duckdb-engine")]
//! Virtual graphs over an S3-compatible store (MinIO) and a Postgres DuckLake catalog.
//!
//! Needs the containers and fixtures of `scripts/lake_it.sh`, which exports the variables read
//! here and sets `BRAINWIRE_LAKE_IT=required`. Without `BRAINWIRE_LAKE_IT` every test prints a
//! line and returns, so a plain `cargo test` stays hermetic.
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::{SnapshotSpec, SourceSpec, VirtualMapping};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Lake {
    endpoint: String,
    ext: PathBuf,
}

fn lake() -> Option<Lake> {
    if std::env::var_os("BRAINWIRE_LAKE_IT").is_none() {
        eprintln!("skipped: BRAINWIRE_LAKE_IT is not set (run scripts/lake_it.sh)");
        return None;
    }
    let var = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("{k} must be set"));
    Some(Lake {
        endpoint: var("LAKE_S3_ENDPOINT"),
        ext: var("BRAINWIRE_TEST_FILES_EXTENSION_DIR").into(),
    })
}

impl Lake {
    fn s3(&self) -> String {
        format!(
            r#""s3":{{"endpoint":"{}","url_style":"path","use_ssl":false}}"#,
            self.endpoint
        )
    }

    fn options(&self) -> DuckOptions {
        DuckOptions {
            memory_limit_mib: 512,
            threads: 2,
            extension_dir: Some(self.ext.clone()),
            spill: None,
        }
    }

    fn catalog(&self) -> String {
        let v = |k: &str| std::env::var(k).unwrap();
        format!(
            "ducklake:postgres:dbname=lake_meta host={} port={} user={}",
            v("PGHOST"),
            v("PGPORT"),
            v("PGUSER")
        )
    }

    fn graph(&self, name: &str, json: &str, cache: Option<&Path>) -> VirtualGraph {
        let m = VirtualMapping::from_json(json).unwrap();
        let g = match cache {
            Some(dir) => VirtualGraph::open_with_cache(name, m, &self.options(), Some(dir)),
            None => VirtualGraph::open(name, m, &self.options()),
        }
        .unwrap();
        if cache.is_some() {
            wait_cached(&g);
        }
        g
    }

    /// Changes the `grow` tables through the Python fixture writer.
    fn append(&self, what: &str) {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/lake_it_seed.py");
        let py = std::env::var("LAKE_PY").unwrap_or_else(|_| "python3".into());
        let out = std::process::Command::new(py)
            .arg(script)
            .arg(what)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

fn budget() -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

fn try_run(txn: &mut VirtualTxn, q: &str) -> Result<Vec<Vec<Out>>, String> {
    txn.run(q, &BTreeMap::new(), &mut budget())
        .map(|r| r.rows)
        .map_err(|e| e.to_string())
}

fn run(txn: &mut VirtualTxn, q: &str) -> Vec<Vec<Out>> {
    try_run(txn, q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn rows(g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str) -> Vec<String> {
    let mut r: Vec<String> = run(&mut g.begin(v).unwrap(), q)
        .iter()
        .map(|r| format!("{r:?}"))
        .collect();
    r.sort();
    r
}

fn count(txn: &mut VirtualTxn, label: &str) -> i64 {
    match &run(txn, &format!("MATCH (n:{label}) RETURN count(n)"))[0][0] {
        Out::Value(Value::Int(i)) => *i,
        o => panic!("{o:?}"),
    }
}

fn is_cached(g: &VirtualGraph) -> bool {
    let out = run(&mut g.begin(None).unwrap(), "EXPLAIN MATCH (n) RETURN n");
    out[0][4] == Out::Value(Value::Bool(true))
}

fn wait_cached(g: &VirtualGraph) {
    let start = Instant::now();
    while !is_cached(g) {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "cache never ready"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn user(p: &str) -> ReadVisibility {
    ReadVisibility {
        principals: vec![p.into()],
        ..Default::default()
    }
}

/// The DuckLake snapshot this transaction reads (EXPLAIN's `snapshot` column).
fn snapshot(txn: &mut VirtualTxn) -> u64 {
    match &run(txn, "EXPLAIN MATCH (n) RETURN n")[0][2] {
        Out::Value(Value::Int(i)) => *i as u64,
        o => panic!("no snapshot: {o:?}"),
    }
}

// ---------------------------------------------------------------- Redshift UNLOAD output

fn redshift_json(l: &Lake, cache: bool, props: &str) -> String {
    format!(
        r#"{{"version":"1","cache":{cache},"source":{{"kind":"files",{s3},"tables":{{
  "orders":{{"format":"parquet","path":"s3://lake/redshift/orders/"}},
  "customers":{{"format":"parquet","path":"s3://lake/redshift/customers_*.parquet"}},
  "sales":{{"format":"parquet","path":"s3://lake/redshift/sales/"}}}}}},
 "nodes":[
  {{"label":"Customer","table":"customers","key":["customer_id"],"properties":{{"name":"name"}}}},
  {{"label":"Order","table":"orders","key":["order_id"],"properties":{{{props}}}}},
  {{"label":"Sale","table":"sales","key":["sale_id"],"properties":{{"total":"total","region":"region"}}}}],
 "edges":[{{"type":"PLACED","table":"orders","key":["order_id"],
   "source":{{"label":"Customer","columns":["customer_id"]}},
   "target":{{"label":"Order","columns":["order_id"]}}}}]}}"#,
        s3 = l.s3()
    )
}

const ORDER_PROPS: &str = r#""placed_at":"placed_at","paid_at":"paid_at","paid":"paid","qty":"qty","note":"note","attrs":"attrs""#;

#[test]
fn redshift_unload_files_are_read_in_place() {
    let Some(l) = lake() else { return };
    let g = l.graph("rs", &redshift_json(&l, false, ORDER_PROPS), None);
    let mut t = g.begin(None).unwrap();
    // Two slice files in a folder (the `manifest` object is not read), a name prefix read
    // as a glob, and a Hive folder per PARTITION BY value, where the null partition (`__HIVE_DEFAULT_PARTITION__`) reads as NULL.
    assert_eq!(count(&mut t, "Order"), 6);
    assert_eq!(count(&mut t, "Customer"), 3);
    assert_eq!(count(&mut t, "Sale"), 4);
    assert_eq!(
        rows(&g, None, "MATCH (s:Sale) RETURN s.sale_id, s.region"),
        [
            r#"[Value(Int(1)), Value(Str("eu"))]"#,
            r#"[Value(Int(2)), Value(Str("eu"))]"#,
            r#"[Value(Int(3)), Value(Str("us"))]"#,
            r#"[Value(Int(9)), Value(Null)]"#,
        ]
    );
    // TIMESTAMP and TIMESTAMPTZ (written without a zone) as text, BOOLEAN, SMALLINT, VARCHAR
    // (with NULLs in the second slice), SUPER as JSON text.
    assert_eq!(
        rows(&g, None, "MATCH (o:Order) WHERE o.entity_id = '2' RETURN o.placed_at, o.paid_at, o.paid, o.qty, o.note, o.attrs"),
        [r#"[Value(Str("2024-03-03T12:00:00.5")), Value(Str("2024-03-02T08:00:00")), Value(Bool(true)), Value(Int(20)), Value(Str("order 2")), Value(Str("{\"gift\":true,\"tags\":[\"a\",\"b\"]}"))]"#]
    );
    assert_eq!(
        rows(
            &g,
            None,
            "MATCH (o:Order) WHERE o.entity_id = '5' RETURN o.note, o.paid"
        ),
        [r#"[Null, Bool(false)]"#
            .replace("Null", "Value(Null)")
            .replace("Bool(false)", "Value(Bool(false))")]
    );
    assert_eq!(
        rows(
            &g,
            None,
            "MATCH (c:Customer {customer_id: 1})-[:PLACED]->(o) RETURN o.entity_id"
        ),
        [r#"[Value(Str("3"))]"#, r#"[Value(Str("6"))]"#]
    );
}

/// A DECIMAL(18,2) reads as a float, as the stored engine has no decimal type.
#[test]
fn redshift_decimal_with_a_scale_reads_as_a_float() {
    let Some(l) = lake() else { return };
    let props = format!(r#"{ORDER_PROPS},"amount":"amount""#);
    let g = l.graph("rs", &redshift_json(&l, false, &props), None);
    let got = try_run(
        &mut g.begin(None).unwrap(),
        "MATCH (o:Order) RETURN o.amount ORDER BY o.amount",
    )
    .unwrap();
    let want: Vec<Vec<Out>> = (1..=6)
        .map(|i| vec![Out::Value(Value::Float(f64::from(i) / 4.0))])
        .collect();
    assert_eq!(got, want);
}

#[test]
fn redshift_unload_files_with_the_cache() {
    let Some(l) = lake() else { return };
    let d = tempfile::tempdir().unwrap();
    let plain = l.graph("rs", &redshift_json(&l, false, ORDER_PROPS), None);
    let cached = l.graph("rs", &redshift_json(&l, true, ORDER_PROPS), Some(d.path()));
    assert!(is_cached(&cached));
    for q in [
        "MATCH (c:Customer)-[r:PLACED]->(o:Order) RETURN c.name, o.entity_id, o.qty, o.placed_at",
        "MATCH (o:Order {order_id: 2})-[r1]-(m)-[r2]-(x) RETURN m.entity_id, x.entity_id",
        "MATCH (s:Sale) RETURN s.region, s.total",
    ] {
        let (a, b) = (rows(&plain, None, q), rows(&cached, None, q));
        assert!(!a.is_empty(), "{q}");
        assert_eq!(a, b, "{q}");
    }
}

// ---------------------------------------------------------------- Delta on object storage

fn delta_json(l: &Lake, cache: bool) -> String {
    format!(
        r#"{{"version":"1","cache":{cache},"governed":true,"source":{{"kind":"files",{s3},"tables":{{
  "items":{{"format":"delta","path":"s3://lake/dbx/items"}}}}}},
 "nodes":[{{"label":"Item","table":"items","key":["id"],
   "properties":{{"v":"v","p":"p","extra":"extra"}},"acl":{{"allow":"acl_allow"}}}}]}}"#,
        s3 = l.s3()
    )
}

fn ids(g: &VirtualGraph, v: Option<&ReadVisibility>) -> Vec<i64> {
    let mut ids: Vec<i64> = run(
        &mut g.begin(v).unwrap(),
        "MATCH (i:Item) RETURN i.entity_id",
    )
    .iter()
    .map(|r| match &r[0] {
        Out::Value(Value::Str(s)) => s.parse().unwrap(),
        o => panic!("{o:?}"),
    })
    .collect();
    ids.sort();
    ids
}

#[test]
fn delta_table_with_history_checkpoint_evolution_deletes_and_partitions() {
    let Some(l) = lake() else { return };
    let g = l.graph("dbx", &delta_json(&l, false), None);
    // 5 rows, 12 appends, one with a new column, `DELETE id = 1` (rewritten file), and a
    // deletion vector on id 2: neither deleted id comes back.
    let mut want: Vec<i64> = vec![0, 3, 4, 200];
    want.extend(100..112);
    want.sort();
    assert_eq!(ids(&g, None), want);
    // The column added by a later commit is NULL for the rows written before it.
    assert_eq!(
        rows(
            &g,
            None,
            "MATCH (i:Item) WHERE i.extra IS NOT NULL RETURN i.entity_id, i.extra"
        ),
        [r#"[Value(Str("200")), Value(Str("x"))]"#]
    );
    // The partition column is a column of the table.
    assert_eq!(
        rows(&g, None, "MATCH (i:Item {p: 'b'}) RETURN i.entity_id"),
        [
            r#"[Value(Str("200"))]"#,
            r#"[Value(Str("3"))]"#,
            r#"[Value(Str("4"))]"#
        ]
    );
    // ACL read from the table: even ids are for user:a, odd for user:b.
    let a = ids(&g, Some(&user("user:a")));
    assert_eq!(a, [0, 4, 100, 102, 104, 106, 108, 110, 200]);
    assert_eq!(ids(&g, Some(&user("user:b"))).len(), 7);
    assert!(ids(&g, Some(&user("user:nobody"))).is_empty());
}

#[test]
fn delta_column_mapping_by_name_is_read() {
    let Some(l) = lake() else { return };
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files",{s3},"tables":{{
  "named":{{"format":"delta","path":"s3://lake/dbx/named"}}}}}},
 "nodes":[{{"label":"Named","table":"named","key":["id"],"properties":{{"title":"title"}}}}]}}"#,
        s3 = l.s3()
    );
    let g = l.graph("named", &json, None);
    assert_eq!(
        rows(&g, None, "MATCH (n:Named) RETURN n.id, n.title"),
        [
            r#"[Value(Int(0)), Value(Str("a"))]"#,
            r#"[Value(Int(1)), Value(Str("b"))]"#,
            r#"[Value(Int(2)), Value(Str("c"))]"#,
            r#"[Value(Int(3)), Value(Str("d"))]"#,
        ]
    );
}

#[test]
fn delta_with_the_cache_answers_like_the_source() {
    let Some(l) = lake() else { return };
    let d = tempfile::tempdir().unwrap();
    let plain = l.graph("dbx", &delta_json(&l, false), None);
    let cached = l.graph("dbx", &delta_json(&l, true), Some(d.path()));
    assert!(is_cached(&cached));
    let a = user("user:a");
    for v in [None, Some(&a)] {
        let q = "MATCH (i:Item) RETURN i.entity_id, i.v, i.p, i.extra";
        assert_eq!(rows(&plain, v, q), rows(&cached, v, q));
    }
}

// ---------------------------------------------------------------- DuckLake: Postgres + S3

fn ducklake_json(l: &Lake, table: &str, label: &str, snapshot: &str, cache: bool) -> String {
    let (props, acl, governed) = if table == "people" {
        (
            r#""name":"name""#,
            r#","acl":{"allow":"acl_allow"}"#,
            "true",
        )
    } else {
        ("", "", "false")
    };
    format!(
        r#"{{"version":"1","cache":{cache},"governed":{governed},"source":{{"kind":"ducklake",
 "catalog":"{catalog}","data_path":"s3://lake/ducklake/","snapshot":{snapshot},{s3}}},
 "nodes":[{{"label":"{label}","table":"{table}","key":["id"],"properties":{{{props}}}{acl}}}]}}"#,
        catalog = l.catalog(),
        s3 = l.s3()
    )
}

#[test]
fn ducklake_on_postgres_and_object_storage() {
    let Some(l) = lake() else { return };
    let g = l.graph(
        "dl",
        &ducklake_json(&l, "people", "Person", r#""latest""#, false),
        None,
    );
    let mut t = g.begin(None).unwrap();
    assert_eq!(count(&mut t, "Person"), 3);
    let _ = snapshot(&mut t);
    let names = |p: &str| rows(&g, Some(&user(p)), "MATCH (p:Person) RETURN p.name");
    assert_eq!(
        names("user:a"),
        [r#"[Value(Str("Ana"))]"#, r#"[Value(Str("Cy"))]"#]
    );
    assert_eq!(names("user:b").len(), 2);
    // The cache follows the pinned snapshot.
    let d = tempfile::tempdir().unwrap();
    let cached = l.graph(
        "dl",
        &ducklake_json(&l, "people", "Person", r#""latest""#, true),
        Some(d.path()),
    );
    let q = "MATCH (p:Person) RETURN p.id, p.name";
    assert_eq!(rows(&g, None, q), rows(&cached, None, q));
}

#[test]
fn ducklake_snapshot_pinning_and_pinned_version() {
    let Some(l) = lake() else { return };
    let latest = ducklake_json(&l, "grow", "Grow", r#""latest""#, false);
    let g = l.graph("grow", &latest, None);
    let mut open = g.begin(None).unwrap();
    let snap = snapshot(&mut open);
    let before = count(&mut open, "Grow");
    l.append("append-ducklake");
    // The open transaction keeps its snapshot, also after a restart; a new one sees the row.
    assert_eq!(count(&mut open, "Grow"), before);
    assert_eq!(count(&mut g.begin(None).unwrap(), "Grow"), before + 1);
    // A mapping that names the snapshot reads it and nothing newer.
    let pinned = ducklake_json(&l, "grow", "Grow", &snap.to_string(), false);
    let m = VirtualMapping::from_json(&pinned).unwrap();
    assert!(matches!(
        m.source,
        SourceSpec::DuckLake { snapshot: SnapshotSpec::Version(v), .. } if v == snap
    ));
    let gp = l.graph("grow", &pinned, None);
    assert_eq!(count(&mut gp.begin(None).unwrap(), "Grow"), before);
}

// ---------------------------------------------------------------- pinned transactions

#[test]
fn parquet_listing_is_pinned_per_transaction() {
    let Some(l) = lake() else { return };
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files",{s3},"tables":{{
  "grow":{{"format":"parquet","path":"s3://lake/redshift/grow/"}}}}}},
 "nodes":[{{"label":"Grow","table":"grow","key":["id"]}}]}}"#,
        s3 = l.s3()
    );
    let g = l.graph("g", &json, None);
    let mut t = g.begin(None).unwrap();
    let before = count(&mut t, "Grow");
    l.append("append-parquet");
    assert_eq!(count(&mut t, "Grow"), before);
    assert_eq!(count(&mut g.begin(None).unwrap(), "Grow"), before + 1);
}

#[test]
fn delta_version_is_pinned_per_transaction() {
    let Some(l) = lake() else { return };
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files",{s3},"tables":{{
  "grow":{{"format":"delta","path":"s3://lake/dbx/grow"}}}}}},
 "nodes":[{{"label":"Grow","table":"grow","key":["id"]}}]}}"#,
        s3 = l.s3()
    );
    let g = l.graph("g", &json, None);
    let mut t = g.begin(None).unwrap();
    let before = count(&mut t, "Grow");
    l.append("append-delta");
    assert_eq!(count(&mut t, "Grow"), before);
    assert_eq!(count(&mut g.begin(None).unwrap(), "Grow"), before + 1);
}

// ------------------------------------------------- online credentials (setCredentials)

fn with_credentials(
    l: &Lake,
    json: &str,
    credentials: brainwire_virtual::credentials::Credentials,
) -> Result<VirtualGraph, String> {
    let mut m = VirtualMapping::from_json(json).unwrap();
    m.credentials = Some(credentials);
    VirtualGraph::open("online", m, &l.options()).map_err(|e| e.to_string())
}

#[test]
fn ducklake_reads_with_online_credentials_before_the_environment() {
    use brainwire_virtual::credentials::Credentials;
    let Some(l) = lake() else { return };
    let json = ducklake_json(&l, "people", "Person", r#""latest""#, false);
    let var = |k: &str| std::env::var(k).unwrap();
    let keys = (var("AWS_ACCESS_KEY_ID"), var("AWS_SECRET_ACCESS_KEY"));
    let g = with_credentials(
        &l,
        &json,
        Credentials::DuckLake {
            pg_password: Some(var("PGPASSWORD")),
            s3: Some(keys.clone()),
        },
    )
    .unwrap();
    assert_eq!(count(&mut g.begin(None).unwrap(), "Person"), 3);
    // The online password wins over PGPASSWORD (which is right), and is never echoed.
    let error = with_credentials(
        &l,
        &json,
        Credentials::DuckLake {
            pg_password: Some("pw-not-this-one".into()),
            s3: Some(keys),
        },
    )
    .err()
    .expect("a wrong catalog password must fail");
    assert!(!error.contains("pw-not-this-one"), "{error}");
}

#[test]
fn files_on_s3_read_with_online_keys_before_the_environment() {
    use brainwire_virtual::credentials::Credentials;
    let Some(l) = lake() else { return };
    let var = |k: &str| std::env::var(k).unwrap();
    let json = delta_json(&l, false);
    let keys = |id: String, secret: String| Credentials::S3 {
        access_key_id: id,
        secret_access_key: secret,
        session_token: None,
    };
    let g = with_credentials(
        &l,
        &json,
        keys(var("AWS_ACCESS_KEY_ID"), var("AWS_SECRET_ACCESS_KEY")),
    )
    .unwrap();
    assert_eq!(ids(&g, None).len(), 16);
    // Wrong keys fail although the environment's are right, and are never echoed.
    let failed = match with_credentials(&l, &json, keys("nobody".into(), "key-not-this-one".into()))
    {
        Err(e) => e,
        Ok(g) => try_run(
            &mut g.begin(None).unwrap(),
            "MATCH (i:Item) RETURN i.entity_id",
        )
        .expect_err("wrong S3 keys must fail the read"),
    };
    assert!(!failed.contains("key-not-this-one"), "{failed}");
}

/// The Databricks stand-in of `scripts/databricks_mock.py`, which `scripts/lake_it.sh` runs.
fn mock(path: &str, body: Option<&str>) -> serde_json::Value {
    let url = format!(
        "http://{}{path}",
        std::env::var("LAKE_DATABRICKS_HOST").expect("LAKE_DATABRICKS_HOST must be set")
    );
    let mut cmd = std::process::Command::new("curl");
    cmd.args(["-fsS", &url]);
    if let Some(b) = body {
        cmd.args(["--data-binary", b]);
    }
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{path}");
    serde_json::from_slice(&out.stdout).unwrap()
}

fn vended() -> i64 {
    mock("/mock/state", None)["vended"].as_i64().unwrap()
}

#[test]
fn unity_vends_table_credentials_and_refreshes_them_before_expiry() {
    use brainwire_virtual::credentials::Credentials;
    let Some(l) = lake() else { return };
    let var = |k: &str| std::env::var(k).unwrap();
    // Valid for 310 s: fresh for 10 s, then inside the 5-minute refresh margin.
    let unity = |keys: (&str, &str), ttl: u64| {
        mock(
            "/mock/unity",
            Some(
                &serde_json::json!({"tables": {"main.crm.items": "s3://lake/dbx/items"},
                    "keys": [keys.0, keys.1], "ttl_s": ttl})
                .to_string(),
            ),
        );
    };
    let (key, secret) = (var("AWS_ACCESS_KEY_ID"), var("AWS_SECRET_ACCESS_KEY"));
    unity((&key, &secret), 310);
    let json = format!(
        r#"{{"version":"1","governed":true,"source":{{"kind":"unity","host":"{host}","catalog":"main",
  "tables":{{"items":"crm.items"}},"region":"us-east-1",{s3}}},
 "nodes":[{{"label":"Item","table":"items","key":["id"],
   "properties":{{"v":"v","p":"p","extra":"extra"}},"acl":{{"allow":"acl_allow"}}}}]}}"#,
        host = var("LAKE_DATABRICKS_HOST"),
        s3 = l.s3()
    );
    let token = Credentials::DatabricksToken(var("MOCK_DATABRICKS_TOKEN"));
    // A wrong token is refused by the workspace.
    assert!(
        with_credentials(&l, &json, Credentials::DatabricksToken("dapi-wrong".into())).is_err()
    );
    let g = with_credentials(&l, &json, token.clone()).unwrap();
    let mut want: Vec<i64> = vec![0, 3, 4, 200];
    want.extend(100..112);
    want.sort();
    assert_eq!(ids(&g, None), want);
    let first = vended();
    assert!(first > 0);
    // Still valid: no new credentials.
    assert_eq!(ids(&g, None), want);
    assert_eq!(vended(), first);
    // Within the margin: the next transaction is vended new ones before it reads.
    std::thread::sleep(Duration::from_millis(10_500));
    assert_eq!(ids(&g, None), want);
    assert_eq!(vended(), first + 1);
    // The vended keys are what reads the files, not the host's credential chain.
    // A graph opened now is vended these.
    unity(("nobody", "key-not-this-one"), 3600);
    // (it pins its Delta version when it opens, so the open is what fails).
    let error = match with_credentials(&l, &json, token) {
        Err(e) => e,
        Ok(g) => try_run(
            &mut g.begin(None).unwrap(),
            "MATCH (i:Item) RETURN i.entity_id",
        )
        .expect_err("the vended keys must be the ones used"),
    };
    assert!(!error.contains("key-not-this-one"), "{error}");
    unity((&key, &secret), 3600);
}

/// Kind `fabric` against Azurite: the OneLake layout, the Entra token fetched and refreshed
/// (from the Databricks stand-in), the Delta version pinned per transaction. TEST ONLY:
/// `BRAINWIRE_TEST_ONELAKE_CONNECTION_STRING` points the reads at Azurite's Blob endpoint with
/// its account key (Azurite has no DFS endpoint and takes no bearer token over HTTP), so the
/// token itself is not what storage checks here.
#[test]
fn fabric_reads_a_onelake_delta_table_pinned_per_transaction() {
    use brainwire_virtual::credentials::Credentials;
    let Some(l) = lake() else { return };
    assert!(
        std::env::var_os("BRAINWIRE_TEST_ONELAKE_CONNECTION_STRING").is_some(),
        "scripts/lake_it.sh sets the Azurite stand-in"
    );
    let entra = |secret: &str, ttl: u64| {
        mock(
            "/mock/config",
            Some(&serde_json::json!({"entra": {"secret": secret, "ttl_s": ttl}}).to_string()),
        );
    };
    let tokens = || mock("/mock/state", None)["entra_tokens"].as_i64().unwrap();
    let json = r#"{"version":"1","source":{"kind":"fabric","workspace":"wsdemo",
  "item":"lh.Lakehouse","tables":{"orders":"dbo.orders"}},
 "nodes":[{"label":"Order","table":"orders","key":["order_id"],"properties":{"status":"status"}}]}"#;
    let sp = |secret: &str| Credentials::Entra {
        tenant_id: "tenant-1".into(),
        client_id: "app-1".into(),
        client_secret: secret.into(),
    };
    // Valid for 1 s: inside the refresh margin at once, so every transaction gets a new token.
    entra("sp-secret", 1);
    // A wrong secret gets no token: nothing is read.
    if let Ok(g) = with_credentials(&l, json, sp("sp-wrong")) {
        assert!(g.begin(None).is_err());
    }
    let g = with_credentials(&l, json, sp("sp-secret")).unwrap();
    let before = tokens();
    let mut old = g.begin(None).unwrap();
    assert_eq!(count(&mut old, "Order"), 2);
    assert_eq!(tokens(), before + 1);
    // A commit after `old` began: `old` keeps its version, a new transaction sees the row.
    l.append("append-onelake");
    let mut new = g.begin(None).unwrap();
    assert_eq!(count(&mut new, "Order"), 3);
    assert_eq!(count(&mut old, "Order"), 2);
    assert_eq!(tokens(), before + 2);
    // A token valid for an hour is kept.
    entra("sp-secret", 3600);
    let _ = g.begin(None).unwrap();
    let kept = tokens();
    let _ = g.begin(None).unwrap();
    assert_eq!(tokens(), kept);
    // The Delta log is read when a version first appears, not by every transaction and scan:
    // later transactions list the log once each and read only data files.
    let mut warm = g.begin(None).unwrap();
    assert_eq!(count(&mut warm, "Order"), 3);
    drop(warm);
    let log = "RequestMethod=GET RequestURL=[^ ]*orders/_delta_log/0";
    let list = "RequestURL=[^ ]*comp=list";
    let (log0, list0) = (azurite_requests(log), azurite_requests(list));
    assert!(log0 > 0 && list0 > 0, "Azurite logs no requests");
    for _ in 0..5 {
        let mut txn = g.begin(None).unwrap();
        assert_eq!(count(&mut txn, "Order"), 3);
        assert_eq!(count(&mut txn, "Order"), 3);
    }
    assert_eq!(azurite_requests(log), log0, "log files read again");
    assert_eq!(
        azurite_requests(list),
        list0 + 5,
        "one listing per transaction"
    );
    assert_eq!(tokens(), kept);
}

/// Requests Azurite logged (scripts/lake_it.sh runs it with `--debug`) that match `pattern`.
fn azurite_requests(pattern: &str) -> usize {
    let az = std::env::var("LAKE_AZURITE").expect("LAKE_AZURITE must be set");
    // Azurite writes its debug log asynchronously.
    std::thread::sleep(Duration::from_millis(300));
    let out = std::process::Command::new("docker")
        .args(["exec", &az, "grep", "-c", "--", pattern, "/tmp/azurite.log"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or(0)
}

/// `"cache": true` on a `fabric` source: the build reads the Delta version the transaction
/// pinned with the serving instance's vended secret, and the cache answers like the source.
#[test]
fn fabric_with_the_cache_answers_like_the_source() {
    use brainwire_virtual::credentials::Credentials;
    let Some(l) = lake() else { return };
    mock(
        "/mock/config",
        Some(r#"{"entra": {"secret": "sp-secret", "ttl_s": 3600}}"#),
    );
    let json = |cache: bool| {
        format!(
            r#"{{"version":"1","cache":{cache},"source":{{"kind":"fabric","workspace":"wsdemo",
  "item":"lh.Lakehouse","tables":{{"orders":"dbo.orders"}}}},
 "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"status":"status"}}}}]}}"#
        )
    };
    let open = |cache: Option<&Path>| {
        let mut m = VirtualMapping::from_json(&json(cache.is_some())).unwrap();
        m.credentials = Some(Credentials::Entra {
            tenant_id: "tenant-1".into(),
            client_id: "app-1".into(),
            client_secret: "sp-secret".into(),
        });
        VirtualGraph::open_with_cache("fab", m, &l.options(), cache).unwrap()
    };
    let d = tempfile::tempdir().unwrap();
    let plain = open(None);
    let cached = open(Some(d.path()));
    wait_cached(&cached);
    let q = "MATCH (o:Order) RETURN o.entity_id, o.status";
    assert!(!rows(&plain, None, q).is_empty());
    assert_eq!(rows(&plain, None, q), rows(&cached, None, q));
}

/// An `az://` table of a `files` source: the azure extension takes the credential-chain
/// secret the source sets up (it once refused its options, so no `az://` source opened).
#[test]
fn files_on_azure_set_up_their_credential_chain() {
    let Some(l) = lake() else { return };
    let json = r#"{"version":"1","source":{"kind":"files","tables":{
  "o":{"format":"delta","path":"az://wsdemo/lh.Lakehouse/Tables/dbo/orders"}}},
 "nodes":[{"label":"O","table":"o","key":["order_id"]}]}"#;
    let m = VirtualMapping::from_json(json).unwrap();
    if let Err(e) = VirtualGraph::open("az", m, &l.options()) {
        let e = e.to_string();
        assert!(
            !e.contains("Binder Error") && !e.contains("not found"),
            "{e}"
        );
    }
}
