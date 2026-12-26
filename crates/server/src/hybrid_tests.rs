//! Hybrid graphs M1 (docs/design/2026-12-04-hybrid-graphs.md): the oracle and the engine tests.
//!
//! The oracle loads the hybrid fixture's rows into one stored graph and compares every query of
//! the corpus row for row, for an unrestricted, a restricted and a deny-all reader, against a
//! DuckDB file, a directory of DuckDB files and (when `BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR`
//! is set) a DuckLake catalog.
use crate::databases::Databases;
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecError, ExecutionLimits, Out, QueryTransaction};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    File,
    Dir,
    Lake,
    /// A `files` source: orders as a Delta table, payments as Redshift UNLOAD slices, items
    /// as Hive folders of Parquet files.
    Files,
    /// The PostgreSQL stand-in of `scripts/warehouse_it.sh` (`BRAINWIRE_WAREHOUSE_IT`).
    Redshift,
    /// The Databricks API mock of `scripts/warehouse_it.sh`.
    Databricks,
}

/// The lake tables in PostgreSQL schema `schema`, list columns as JSON text (as on Redshift).
fn pg_sql(schema: &str) -> String {
    let json = |acl: Option<&[&str]>| match acl {
        None => "NULL".to_string(),
        Some(l) => format!("'{}'", serde_json::to_string(l).unwrap()),
    };
    let mut sql = format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};
         CREATE TABLE {schema}.orders(order_id varchar, customer_id varchar, status varchar, amount bigint, acl_allow varchar);
         CREATE TABLE {schema}.items(item_id varchar, order_id varchar, sku varchar, acl_allow varchar);
         CREATE TABLE {schema}.payments(payment_id varchar, account_id bigint, amount bigint, acl_allow varchar);",
    );
    for (p, a, m, acl) in PAYMENTS {
        sql += &format!(
            "INSERT INTO {schema}.payments VALUES ('{p}', {}, {m}, {});",
            sql_opt(*a, false),
            json(*acl)
        );
    }
    for (o, c, st, a, acl) in ORDERS {
        sql += &format!(
            "INSERT INTO {schema}.orders VALUES ('{o}', {}, '{st}', {}, {});",
            sql_opt(*c, true),
            sql_opt(*a, false),
            json(*acl)
        );
    }
    for (i, o, sku, acl) in ITEMS {
        sql += &format!(
            "INSERT INTO {schema}.items VALUES ('{i}', '{o}', '{sku}', {});",
            json(*acl)
        );
    }
    sql + &events_sql(&format!("{schema}."), "varchar")
}

/// Runs a command of the warehouse fixtures, failing the test on error.
fn sh(cmd: &mut std::process::Command, stdin: &str) {
    use std::io::Write;
    let mut child = cmd
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success(), "{cmd:?}");
}

// (customer, name, segment, acl)
const CUSTOMERS: &[(&str, &str, &str, Option<&[&str]>)] = &[
    ("c1", "Ana", "retail", Some(&["alice"])),
    ("c2", "Bo", "retail", Some(&["alice", "bob"])),
    ("c3", "Cy", "smb", Some(&["bob"])),
    ("c4", "Di", "smb", Some(&["alice"])),
    ("c5", "Ed", "retail", None),
];
// (order, customer, status, amount, acl)
type OrderRow = (
    &'static str,
    Option<&'static str>,
    &'static str,
    Option<i64>,
    Acl,
);
type Acl = Option<&'static [&'static str]>;
const ORDERS: &[OrderRow] = &[
    ("o1", Some("c1"), "late", Some(10), Some(&["alice"])),
    ("o2", Some("c1"), "ok", Some(20), Some(&["alice"])),
    ("o3", Some("c2"), "late", Some(30), Some(&["bob"])),
    ("o4", Some("c3"), "ok", Some(40), Some(&["alice"])),
    ("o5", Some("c4"), "late", Some(50), Some(&["alice", "bob"])),
    ("o6", Some("c9"), "late", Some(60), Some(&["alice"])),
    ("o7", Some("c2"), "ok", None, Some(&["alice"])),
    ("o8", None, "late", Some(5), Some(&["alice"])),
    ("o9", Some("c5"), "ok", Some(70), None),
];
// (item, order, sku, acl)
const ITEMS: &[(&str, &str, &str, Option<&[&str]>)] = &[
    ("i1", "o1", "A", Some(&["alice"])),
    ("i2", "o1", "B", Some(&["bob"])),
    ("i3", "o3", "A", Some(&["alice"])),
    ("i4", "o5", "C", Some(&["alice"])),
    ("i5", "o2", "A", Some(&["alice"])),
];

// Timeline sources (B10): (order, customer, placed_at, shipped_at) as written in the lake,
// read by two HAD_EVENT links, and each instant as the memory-worker writes it (`None`: the row
// has no event).
type EventRow = (
    &'static str,
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static str>,
    Option<&'static str>,
);
const EVENTS: &[EventRow] = &[
    (
        "o1",
        "c1",
        Some("2026-08-31T09:00:00Z"),
        Some("2026-09-02 10:00:00+02:00"),
        Some("2026-08-31T09:00:00+00:00"),
        Some("2026-09-02T08:00:00+00:00"),
    ),
    (
        "o2",
        "c1",
        Some("2026-08-31 11:30:00+02:00"),
        None,
        Some("2026-08-31T09:30:00+00:00"),
        None,
    ),
    (
        "o3",
        "c2",
        Some("2026-09-01T10:00:00"),
        Some("soon"),
        Some("2026-09-01T10:00:00+00:00"),
        None,
    ),
    (
        "o4",
        "c3",
        Some("2026-09-02"),
        Some("1788339600"),
        Some("2026-09-02T00:00:00+00:00"),
        Some("2026-09-02T09:00:00+00:00"),
    ),
    (
        "o5",
        "c4",
        Some("1788253200000"),
        None,
        Some("2026-09-01T09:00:00+00:00"),
        None,
    ),
    ("o6", "c9", Some("2026-09-05"), None, None, None),
    ("o7", "c2", None, None, None, None),
    (
        "o9",
        "c5",
        Some("2026-09-03T00:00:00.5Z"),
        Some("20260904"),
        Some("2026-09-03T00:00:00.500000+00:00"),
        Some("2026-09-04T00:00:00+00:00"),
    ),
];

fn events_sql(prefix: &str, ty: &str) -> String {
    let mut sql = format!(
        "CREATE TABLE {prefix}order_events(order_id {ty}, customer_id {ty}, placed_at {ty}, shipped_at {ty});"
    );
    for (o, c, placed, shipped, ..) in EVENTS {
        sql += &format!(
            "INSERT INTO {prefix}order_events VALUES ('{o}', '{c}', {}, {});",
            sql_opt(*placed, true),
            sql_opt(*shipped, true)
        );
    }
    sql
}

// Stored accounts keyed by integer text: (account, acl).
const ACCOUNTS: &[(&str, Acl)] = &[
    ("1", Some(&["alice"])),
    ("2", Some(&["bob"])),
    ("007", Some(&["alice"])),
    ("40", None),
];
// Lake payments with an integer account column: (payment, account, amount, acl). Account 7
// is not "007": an integer key matches only the stored id that is its canonical text.
const PAYMENTS: &[(&str, Option<i64>, i64, Acl)] = &[
    ("p1", Some(1), 5, Some(&["alice"])),
    ("p2", Some(1), 6, Some(&["bob"])),
    ("p3", Some(2), 7, Some(&["alice"])),
    ("p4", Some(7), 8, Some(&["alice"])),
    ("p5", Some(40), 9, Some(&["alice"])),
    ("p6", None, 1, Some(&["alice"])),
];

fn sql_list(acl: Option<&[&str]>) -> String {
    match acl {
        None => "NULL".into(),
        Some(l) => format!(
            "[{}]",
            l.iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn sql_opt<T: std::fmt::Display>(v: Option<T>, quote: bool) -> String {
    match v {
        None => "NULL".into(),
        Some(v) if quote => format!("'{v}'"),
        Some(v) => v.to_string(),
    }
}

/// The lake tables, as SQL run on `prefix` (empty, or `lk.` for DuckLake).
fn lake_sql(prefix: &str) -> String {
    let mut sql = format!(
        "CREATE TABLE {prefix}orders(order_id VARCHAR, customer_id VARCHAR, status VARCHAR, amount BIGINT, acl_allow VARCHAR[]);
         CREATE TABLE {prefix}items(item_id VARCHAR, order_id VARCHAR, sku VARCHAR, acl_allow VARCHAR[]);
         CREATE TABLE {prefix}payments(payment_id VARCHAR, account_id BIGINT, amount BIGINT, acl_allow VARCHAR[]);"
    );
    for (p, a, m, acl) in PAYMENTS {
        sql += &format!(
            "INSERT INTO {prefix}payments VALUES ('{p}', {}, {m}, {});",
            sql_opt(*a, false),
            sql_list(*acl)
        );
    }
    for (o, c, s, a, acl) in ORDERS {
        sql += &format!(
            "INSERT INTO {prefix}orders VALUES ('{o}', {}, '{s}', {}, {});",
            sql_opt(*c, true),
            sql_opt(*a, false),
            sql_list(*acl)
        );
    }
    for (i, o, s, acl) in ITEMS {
        sql += &format!(
            "INSERT INTO {prefix}items VALUES ('{i}', '{o}', '{s}', {});",
            sql_list(*acl)
        );
    }
    sql + &events_sql(prefix, "VARCHAR")
}

struct Fx {
    _dir: tempfile::TempDir,
    config: crate::config::Config,
    dbs: Option<Arc<Databases>>,
    /// DuckLake: the writer connection and its catalog name.
    lake_writer: Option<duckdb::Connection>,
    /// `files`: the folder holding the tables.
    files: Option<PathBuf>,
    /// A warehouse stand-in: this fixture's schema (tests share the stand-ins).
    schema: Option<String>,
}

impl Fx {
    fn dbs(&self) -> &Arc<Databases> {
        self.dbs.as_ref().expect("open")
    }
}

fn ext_dir() -> Option<String> {
    std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR").ok()
}

/// The extensions a `files` source with a Delta table needs (`delta`).
fn files_ext_dir() -> Option<String> {
    std::env::var("BRAINWIRE_TEST_FILES_EXTENSION_DIR")
        .ok()
        .or_else(ext_dir)
}

/// The fixture's lake tables as files: `orders/` a Delta table (version 0), `payments/` two
/// Redshift UNLOAD slices (`<slice>_part_<part>.parquet`), `items/` Hive folders by `sku`.
fn write_files(root: &Path) -> duckdb::Connection {
    let c = duckdb::Connection::open_in_memory().unwrap();
    c.execute_batch(&lake_sql("")).unwrap();
    let orders = root.join("orders");
    std::fs::create_dir_all(orders.join("_delta_log")).unwrap();
    delta_commit(&c, &orders, 0, "SELECT * FROM orders");
    let payments = root.join("payments");
    std::fs::create_dir_all(&payments).unwrap();
    c.execute_batch(&format!(
        "COPY (SELECT * FROM payments WHERE payment_id <= 'p3') TO '{}' (FORMAT parquet);
         COPY (SELECT * FROM payments WHERE payment_id > 'p3') TO '{}' (FORMAT parquet);
         COPY items TO '{}' (FORMAT parquet, PARTITION_BY (sku));
         COPY order_events TO '{}' (FORMAT parquet);",
        payments.join("0000_part_00.parquet").display(),
        payments.join("0001_part_00.parquet").display(),
        root.join("items").display(),
        root.join("order_events.parquet").display()
    ))
    .unwrap();
    c
}

/// Delta version `v` of an orders table: one Parquet file with the rows of `select`, and its
/// log entry (with the protocol and schema at version 0).
fn delta_commit(c: &duckdb::Connection, table: &Path, v: u64, select: &str) {
    let file = format!("part-{v:05}.parquet");
    c.execute_batch(&format!(
        "COPY ({select}) TO '{}' (FORMAT parquet);",
        table.join(&file).display()
    ))
    .unwrap();
    let size = std::fs::metadata(table.join(&file)).unwrap().len();
    let field = |name: &str, ty: serde_json::Value| serde_json::json!({"name": name, "type": ty, "nullable": true, "metadata": {}});
    let schema = serde_json::json!({"type": "struct", "fields": [
        field("order_id", "string".into()),
        field("customer_id", "string".into()),
        field("status", "string".into()),
        field("amount", "long".into()),
        field("acl_allow", serde_json::json!({"type": "array", "elementType": "string", "containsNull": true})),
    ]});
    let mut log = vec![];
    if v == 0 {
        log.push(serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}));
        log.push(serde_json::json!({"metaData": {
            "id": "00000000-0000-4000-8000-000000000001",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema.to_string(),
            "partitionColumns": [], "configuration": {}, "createdTime": 0}}));
    }
    log.push(
        serde_json::json!({"add": {"path": file, "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true}}),
    );
    let text: String = log.iter().map(|l| format!("{l}\n")).collect();
    std::fs::write(table.join("_delta_log").join(format!("{v:020}.json")), text).unwrap();
}

fn run_stored(db: &brainwire_store::db::Database, q: &str) {
    let mut t = QueryTransaction::begin(db).unwrap();
    t.run(q, &BTreeMap::new()).unwrap();
    t.commit().unwrap();
}

fn acl_call(label: &str, id: &str, acl: Option<&[&str]>) -> Option<String> {
    acl.map(|l| {
        format!(
            "CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:[{}]}})",
            l.iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        )
    })
}

/// The stored `crm` graph (customers), the `oracle` graph (everything stored) and the `lake`
/// virtual graph attached to `crm`.
fn fixture(kind: Kind) -> Option<Fx> {
    fixture_with(kind, |_| {})
}

/// [`fixture`] with the server configuration adjusted first.
fn fixture_with(kind: Kind, tune: impl FnOnce(&mut crate::config::Config)) -> Option<Fx> {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    tune(&mut config);
    let mut lake_writer = None;
    let mut files = None;
    let mut fixture_schema = None;
    let (source, table): (String, fn(&str) -> String) = match kind {
        Kind::Files => {
            let ext = files_ext_dir()?;
            let root = dir.path().join("files");
            lake_writer = Some(write_files(&root));
            files = Some(root.clone());
            config.server.virtual_duckdb_extension_dir = Some(PathBuf::from(&ext));
            (
                format!(
                    r#"{{"kind":"files","tables":{{
                        "orders":{{"format":"delta","path":{}}},
                        "payments":{{"format":"parquet","path":{}}},
                        "items":{{"format":"parquet","path":{}}},
                        "order_events":{{"format":"parquet","path":{}}}}}}}"#,
                    json(&root.join("orders")),
                    json(&root.join("payments")),
                    json(&root.join("items")),
                    json(&root.join("order_events.parquet"))
                ),
                |t: &str| t.to_string(),
            )
        }
        Kind::File => {
            let file = dir.path().join("lake.duckdb");
            duckdb::Connection::open(&file)
                .unwrap()
                .execute_batch(&lake_sql(""))
                .unwrap();
            (
                format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&file)),
                |t: &str| t.to_string(),
            )
        }
        Kind::Dir => {
            let src = dir.path().join("lakedir");
            std::fs::create_dir_all(&src).unwrap();
            duckdb::Connection::open(src.join("sales.duckdb"))
                .unwrap()
                .execute_batch(&lake_sql(""))
                .unwrap();
            (
                format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&src)),
                |t: &str| format!("sales.main.{t}"),
            )
        }
        Kind::Redshift | Kind::Databricks => {
            std::env::var_os("BRAINWIRE_WAREHOUSE_IT")?;
            let var = |k: &str| std::env::var(k).unwrap();
            // A schema per fixture: tests run in parallel against the same stand-ins, in one
            // process (cargo test) or one process each (nextest).
            static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let schema = format!(
                "hyb{}_{}",
                std::process::id(),
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            );
            let tables = format!(
                r#"{{"orders":"{schema}.orders","items":"{schema}.items","payments":"{schema}.payments","order_events":"{schema}.order_events"}}"#
            );
            fixture_schema = Some(schema.clone());
            let source = if kind == Kind::Redshift {
                sh(
                    std::process::Command::new("docker").args([
                        "exec",
                        "-i",
                        &var("WH_PG_CONTAINER"),
                        "psql",
                        "-q",
                        "-U",
                        "postgres",
                        "-v",
                        "ON_ERROR_STOP=1",
                    ]),
                    &pg_sql(&schema),
                );
                format!(
                    r#"{{"kind":"redshift","host":"127.0.0.1","port":{},"database":"postgres","user":"postgres","tables":{tables}}}"#,
                    var("PGPORT")
                )
            } else {
                let file = dir.path().join("hyb.duckdb");
                duckdb::Connection::open(&file)
                    .unwrap()
                    .execute_batch(&lake_sql(""))
                    .unwrap();
                let body = serde_json::json!({"path": file, "schema": schema}).to_string();
                let url = format!("http://{}/mock/load", var("WH_DATABRICKS_HOST"));
                sh(
                    std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
                    &body,
                );
                format!(
                    r#"{{"kind":"databricks","host":"{}","warehouse_id":"wh1","schema":"hyb","tables":{tables}}}"#,
                    var("WH_DATABRICKS_HOST")
                )
            };
            (source, |t: &str| t.to_string())
        }
        Kind::Lake => {
            let ext = ext_dir()?;
            let meta_file = dir.path().join("meta.sqlite");
            std::process::Command::new("python3")
                .args([
                    "-c",
                    "import sqlite3,sys; sqlite3.connect(sys.argv[1]).execute('PRAGMA journal_mode=WAL')",
                ])
                .arg(&meta_file)
                .status()
                .unwrap();
            let meta = format!("sqlite:{}", meta_file.display());
            let data = dir.path().join("lakedata");
            std::fs::create_dir_all(&data).unwrap();
            let w = duckdb::Connection::open_in_memory().unwrap();
            w.execute_batch(&format!(
                "SET extension_directory='{ext}'; LOAD ducklake; LOAD sqlite;
                 ATTACH 'ducklake:{meta}' AS lk (DATA_PATH '{}');",
                data.display()
            ))
            .unwrap();
            w.execute_batch(&lake_sql("lk.")).unwrap();
            lake_writer = Some(w);
            config.server.virtual_duckdb_extension_dir = Some(PathBuf::from(&ext));
            (
                format!(
                    r#"{{"kind":"ducklake","catalog":"{meta}","data_path":"{}","snapshot":"latest"}}"#,
                    data.display()
                ),
                |t: &str| t.to_string(),
            )
        }
    };
    let acl = r#""acl":{"allow":"acl_allow"}"#;
    let mapping = format!(
        r#"{{"version":"1","source":{source},"governed":true,
 "nodes":[{{"label":"Order","table":"{o}","key":["order_id"],"properties":{{"status":"status","amount":"amount"}},{acl}}},
          {{"label":"Item","table":"{i}","key":["item_id"],"properties":{{"sku":"sku"}},{acl}}},
          {{"label":"Payment","table":"{pay}","key":["payment_id"],"properties":{{"amount":"amount"}},{acl}}}],
 "edges":[{{"type":"CONTAINS","table":"{i}","key":["item_id"],
   "source":{{"label":"Order","columns":["order_id"]}},"target":{{"label":"Item","columns":["item_id"]}}}}]}}"#,
        o = table("orders"),
        i = table("items"),
        pay = table("payments"),
    );
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&config).unwrap();
        let crm = dbs.create("crm").unwrap();
        let oracle = dbs.create("oracle").unwrap();
        let ontology = |json: &str| -> brainwire_core::schema::GraphMapping {
            serde_json::from_str(json).unwrap()
        };
        let customer = r#"{"label":"Customer","properties":["name","segment","flag"]}"#;
        let knows = r#"{"type":"KNOWS","from":{"label":"Customer"},"to":{"label":"Customer"}},
            {"type":"HAD_EVENT","from":{"label":"Customer"},"to":{"label":"Customer"},"properties":["event_type","at"],"merge_key_fields":["event_type"]}"#;
        let account = r#"{"label":"Account","properties":[]}"#;
        crm.apply_ontology(&ontology(&format!(
            r#"{{"version":"1","nodes":[{customer},{account}],"edges":[{knows}]}}"#
        )))
        .unwrap();
        oracle
            .apply_ontology(&ontology(&format!(
                r#"{{"version":"1","nodes":[{customer},{account},
                {{"label":"Payment","properties":["payment_id","amount"]}},
                {{"label":"Order","properties":["order_id","status","amount"]}},
                {{"label":"Item","properties":["item_id","sku"]}}],
              "edges":[{knows},
                       {{"type":"PAID_FROM","from":{{"label":"Payment"}},"to":{{"label":"Account"}},"properties":["payment_id"]}},
                       {{"type":"PLACED_BY","from":{{"label":"Order"}},"to":{{"label":"Customer"}},"properties":["order_id"]}},
                       {{"type":"CONTAINS","from":{{"label":"Order"}},"to":{{"label":"Item"}},"properties":["item_id"]}},
                       {{"type":"HAD_EVENT","from":{{"label":"Customer"}},"to":{{"label":"Order"}},"properties":["event_type","at","importance","summary_fields"],"merge_key_fields":["event_type"]}}]}}"#
            )))
            .unwrap();
        for (c, n, s, acl) in CUSTOMERS {
            let create =
                format!("CREATE (:Customer {{entity_id:'{c}', name:'{n}', segment:'{s}'}})");
            run_stored(&crm, &create);
            run_stored(&oracle, &create);
            if let Some(call) = acl_call("Customer", c, *acl) {
                run_stored(&crm, &call);
                run_stored(&oracle, &call);
            }
        }
        for (a, acl) in ACCOUNTS {
            for g in [&crm, &oracle] {
                run_stored(g, &format!("CREATE (:Account {{entity_id:'{a}'}})"));
                if let Some(call) = acl_call("Account", a, *acl) {
                    run_stored(g, &call);
                }
            }
        }
        for (p, a, m, acl) in PAYMENTS {
            run_stored(
                &oracle,
                &format!("CREATE (:Payment {{entity_id:'{p}', payment_id:'{p}', amount:{m}}})"),
            );
            if let Some(a) = a {
                run_stored(
                    &oracle,
                    &format!(
                        "MATCH (p:Payment {{entity_id:'{p}'}}) MATCH (a:Account {{entity_id:'{a}'}}) CREATE (p)-[:PAID_FROM {{payment_id:'{p}'}}]->(a)"
                    ),
                );
            }
            if let Some(call) = acl_call("Payment", p, *acl) {
                run_stored(&oracle, &call);
            }
        }
        // A stored relationship: c1 knows c2 and c3. A stored timeline edge beside the links.
        for g in [&crm, &oracle] {
            run_stored(
                g,
                "MATCH (a:Customer {entity_id:'c1'}), (b:Customer) WHERE b.entity_id IN ['c2','c3'] CREATE (a)-[:KNOWS]->(b)",
            );
            run_stored(
                g,
                "MATCH (a:Customer {entity_id:'c1'}), (b:Customer {entity_id:'c3'}) MERGE (a)-[r:HAD_EVENT {event_type:'referred'}]->(b) SET r.at = '2026-08-30T12:00:00+00:00'",
            );
        }
        for (o, c, s, a, acl) in ORDERS {
            let amount = a.map_or(String::new(), |a| format!(", amount:{a}"));
            run_stored(
                &oracle,
                &format!(
                    "CREATE (:Order {{entity_id:'{o}', order_id:'{o}', status:'{s}'{amount}}})"
                ),
            );
            if let Some(c) = c {
                run_stored(
                    &oracle,
                    &format!(
                        "MATCH (o:Order {{entity_id:'{o}'}}) MATCH (c:Customer {{entity_id:'{c}'}}) CREATE (o)-[:PLACED_BY {{order_id:'{o}'}}]->(c)"
                    ),
                );
            }
            if let Some(call) = acl_call("Order", o, *acl) {
                run_stored(&oracle, &call);
            }
        }
        // The HAD_EVENT edges the memory-worker would write for the two timelines.
        for (o, c, _, _, placed, shipped) in EVENTS {
            for (event, at) in [("order_placed", placed), ("order_shipped", shipped)] {
                let Some(at) = at else { continue };
                run_stored(
                    &oracle,
                    &format!(
                        "MATCH (c:Customer {{entity_id:'{c}'}}) MATCH (o:Order {{entity_id:'{o}'}}) MERGE (c)-[r:HAD_EVENT {{event_type:'{event}'}}]->(o) SET r.at = '{at}', r.importance = 0.6, r.summary_fields = 'status'"
                    ),
                );
            }
        }
        for (i, o, s, acl) in ITEMS {
            run_stored(
                &oracle,
                &format!(
                    "MATCH (o:Order {{entity_id:'{o}'}}) CREATE (o)-[:CONTAINS {{item_id:'{i}'}}]->(:Item {{entity_id:'{i}', item_id:'{i}', sku:'{s}'}})"
                ),
            );
            if let Some(call) = acl_call("Item", i, *acl) {
                run_stored(&oracle, &call);
            }
        }
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(&format!(
        r#"{{"version":"1","attach":["lake"],"links":[
            {{"type":"PLACED_BY","virtual":"lake","table":"{o}","key":["order_id"],
              "source":{{"label":"Order","columns":["order_id"]}},
              "target":{{"label":"Customer","columns":["customer_id"]}}}},
            {{"type":"PAID_FROM","virtual":"lake","table":"{pay}","key":["payment_id"],
              "source":{{"label":"Payment","columns":["payment_id"]}},
              "target":{{"label":"Account","columns":["account_id"]}}}},
            {{"type":"HAD_EVENT","virtual":"lake","table":"{ev}","key":["order_id"],
              "source":{{"label":"Customer","columns":["customer_id"]}},
              "target":{{"label":"Order","columns":["order_id"]}},
              "constants":{{"event_type":"order_placed","importance":0.6,"summary_fields":"status"}},
              "properties":{{"at":{{"column":"placed_at","type":"datetime_utc"}}}}}},
            {{"type":"HAD_EVENT","virtual":"lake","table":"{ev}","key":["order_id"],
              "source":{{"label":"Customer","columns":["customer_id"]}},
              "target":{{"label":"Order","columns":["order_id"]}},
              "constants":{{"event_type":"order_shipped","importance":0.6,"summary_fields":"status"}},
              "properties":{{"at":{{"column":"shipped_at","type":"datetime_utc"}}}}}}]}}"#,
        o = table("orders"),
        pay = table("payments"),
        ev = table("order_events")
    ))
    .unwrap();
    brainwire_virtual::hybrid::save(&config.server.data_dir, "crm", &def).unwrap();
    let dbs = Arc::new(Databases::open_all(&config).unwrap());
    assert!(dbs.hybrid("crm").is_some());
    Some(Fx {
        _dir: dir,
        config,
        dbs: Some(dbs),
        lake_writer,
        files,
        schema: fixture_schema,
    })
}

fn json(p: &Path) -> String {
    serde_json::to_string(&p.display().to_string()).unwrap()
}

fn norm_value(v: &Value) -> String {
    match v {
        Value::Float(f) if f.fract() == 0.0 => format!("{}", *f as i64),
        other => format!("{other:?}"),
    }
}

/// A row as text: nodes and relationships by label (type) and properties, not by id.
fn norm(o: &Out) -> String {
    match o {
        Out::Value(v) => norm_value(v),
        Out::Node(n) => format!("({}:{:?})", n.label, n.props),
        Out::Relationship(r) => format!("[{}:{:?}]", r.rel_type, r.props),
        Out::Path(p) => format!("path{}", p.nodes.len()),
        Out::List(l) => format!("[{}]", l.iter().map(norm).collect::<Vec<_>>().join(",")),
        Out::Map(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{k}:{}", norm(v)))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn readers() -> Vec<(&'static str, Option<ReadVisibility>)> {
    let restricted = ReadVisibility {
        allow_all: false,
        deny_all: false,
        principals: vec!["alice".into()],
        allowed_connectors: None,
        open_connectors: vec![],
        entry_strict: false,
        knowledge_grants: None,
        table_scope: None,
        ..Default::default()
    };
    let deny = ReadVisibility {
        deny_all: true,
        ..restricted.clone()
    };
    vec![
        ("unrestricted", None),
        ("restricted", Some(restricted)),
        ("deny-all", Some(deny)),
    ]
}

fn hybrid_txn<'db>(
    fx: &Fx,
    db: &'db brainwire_store::db::Database,
    visibility: Option<ReadVisibility>,
    limits: ExecutionLimits,
) -> QueryTransaction<'db> {
    let attached = fx.dbs().hybrid("crm").unwrap();
    let filtered = visibility.clone().filter(|v| !v.sees_everything());
    let mut t = QueryTransaction::begin_with_limits(db, limits)
        .unwrap()
        .with_attachments(Box::new(attached.begin(filtered, true)));
    if let Some(v) = visibility {
        t = t.with_read_visibility(v).unwrap();
    }
    t
}

fn rows(output: brainwire_cypher::QueryOutput) -> Vec<String> {
    output
        .rows
        .iter()
        .map(|r| r.iter().map(norm).collect::<Vec<_>>().join(" | "))
        .collect()
}

fn run(
    fx: &Fx,
    graph: &str,
    q: &str,
    params: &BTreeMap<String, Value>,
    visibility: Option<ReadVisibility>,
) -> Result<Vec<String>, ExecError> {
    let db = fx.dbs().get(graph).unwrap();
    let mut t = if graph == "crm" {
        hybrid_txn(fx, &db, visibility, ExecutionLimits::default())
    } else {
        let mut t = QueryTransaction::begin(&db).unwrap();
        if let Some(v) = visibility {
            t = t.with_read_visibility(v).unwrap();
        }
        t
    };
    t.run(q, params).map(rows)
}

/// Every query of the corpus has a total `ORDER BY` (or one row), so rows compare in order.
const CORPUS: &[&str] = &[
    // bind join from an entity-id anchor
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o, o.status AS s ORDER BY o",
    // bind join from a label scan, local aggregation
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, sum(o.amount) AS total ORDER BY c",
    // virtual anchor (a pushed filter), probe of the stored key
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c.name AS name, o.amount AS amount ORDER BY name, amount",
    // OPTIONAL MATCH over a bound stored node
    "MATCH (c:Customer) WHERE c.entity_id IN ['c1','c2','c3','c5'] OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    // an island of two virtual labels and a named link
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order)-[:CONTAINS]->(i:Item) RETURN c.entity_id AS c, type(r) AS t, r.order_id AS ro, i.sku AS sku ORDER BY c, ro, sku",
    // whole nodes and relationships
    "MATCH (o:Order {status:'late'})-[r:PLACED_BY]->(c:Customer) RETURN o, r, c ORDER BY o.entity_id LIMIT 2",
    // a local filter (arithmetic is not pushed)
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount * 2 > 50 RETURN sum(o.amount) AS total",
    // a filter across both sides
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.segment = 'retail' AND o.amount >= 20 RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    // parameters
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status IN $st RETURN count(*) AS n",
    // functions on virtual values
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN labels(o) AS l, keys(o) AS k, properties(o) AS p, o:Order AS is_order, o {.status} AS m ORDER BY p.order_id",
    // WITH and collect
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH c, collect(o.entity_id) AS os RETURN c.entity_id AS c, size(os) AS n ORDER BY c",
    // DISTINCT and ORDER BY ... LIMIT locally
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN DISTINCT c.segment AS seg ORDER BY seg DESC LIMIT 1",
    // the whole query on the attached graph (rule 5)
    "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, count(i) AS n ORDER BY o",
    // stored only
    "MATCH (c:Customer) RETURN c.entity_id AS c, c.name AS n ORDER BY c",
    // a stored anchor by IN, then the bind join
    "MATCH (c:Customer) WHERE c.entity_id IN ['c2','c4'] MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.amount AS a ORDER BY c, a",
    // no match on the stored side
    "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
    // an integer link column: keys converted from canonical text only ('007' is not 7)
    "MATCH (a:Account)<-[:PAID_FROM]-(p:Payment) RETURN a.entity_id AS a, p.entity_id AS p ORDER BY a, p",
    "MATCH (a:Account {entity_id:'1'})<-[r:PAID_FROM]-(p:Payment) RETURN p.amount AS x, r.payment_id AS r ORDER BY x",
    "MATCH (p:Payment)-[:PAID_FROM]->(a:Account) WHERE p.amount > 5 RETURN a.entity_id AS a, p.amount AS x ORDER BY a, x",
    "MATCH (a:Account) WHERE a.entity_id IN ['007','2','40'] OPTIONAL MATCH (a)<-[:PAID_FROM]-(p:Payment) RETURN a.entity_id AS a, p.entity_id AS p ORDER BY a, p",
];

/// Aggregates over the virtual side (M2, rule 7: partial aggregates per key in the fragment),
/// and fragments that read part of a node. Every query has a total `ORDER BY` or one row.
const AGG_CORPUS: &[&str] = &[
    // every pushed aggregate, grouped by the boundary; o7 has no amount (NULL)
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, count(*) AS r, count(o.amount) AS na, sum(o.amount) AS s, min(o.amount) AS lo, max(o.amount) AS hi, avg(o.amount) AS a, min(o.status) AS ms ORDER BY c",
    // DISTINCT aggregates across keys (no grouping)
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(DISTINCT o.status) AS d, count(DISTINCT o) AS n, sum(DISTINCT o.amount) AS s, avg(DISTINCT o.amount) AS a, max(DISTINCT o.status) AS m",
    // grouped by a stored property: several keys per group
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.segment AS seg, count(o) AS n, sum(o.amount) AS s, count(DISTINCT o.status) AS st ORDER BY seg",
    // the G3 shape: ids by parameter, one count
    "MATCH (c:Customer) WHERE c.entity_id IN $ids MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
    // no key matches: an empty batch
    "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n, count(*) AS r, sum(o.amount) AS s, avg(o.amount) AS a, min(o.amount) AS m",
    // only NULL amounts for the key: sum 0, avg and max null
    "MATCH (c:Customer {entity_id:'c2'})<-[:PLACED_BY]-(o:Order {status:'ok'}) RETURN sum(o.amount) AS s, avg(o.amount) AS a, max(o.amount) AS m, count(o.amount) AS n, count(*) AS r",
    // OPTIONAL MATCH: unmatched rows count once in count(*) and nothing elsewhere
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, count(*) AS r, sum(o.amount) AS s ORDER BY c",
    // a virtual anchor: partials per key, then the probe
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c.name AS name, count(o) AS n, sum(o.amount) AS s ORDER BY name",
    // ... with a stored filter on the probed node
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' AND c.segment = 'retail' RETURN count(o) AS n, max(o.amount) AS m",
    // WITH ... WHERE over a pushed aggregate
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH c, count(o) AS n WHERE n > 1 RETURN c.entity_id AS c, n ORDER BY c",
    // repeated stored rows keep their multiplicity
    "UNWIND [1, 2] AS k MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n, count(DISTINCT o) AS d, sum(o.amount) AS s",
    // the link relationship and a two-label island
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order) RETURN count(DISTINCT r) AS n, count(r) AS m",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order)-[:CONTAINS]->(i:Item) RETURN c.entity_id AS c, count(i) AS n, count(DISTINCT i.sku) AS k ORDER BY c",
    // an integer link column
    "MATCH (a:Account)<-[:PAID_FROM]-(p:Payment) RETURN a.entity_id AS a, count(p) AS n, sum(p.amount) AS s ORDER BY a",
    // not pushed: collect, a grouping key on the island, a local filter
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, collect(o.amount) AS l ORDER BY c",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.status AS s, count(*) AS n ORDER BY s",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount * 2 > 50 RETURN count(o) AS n",
    // two fragments read different properties of the same orders
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) MATCH (c)<-[:PLACED_BY]-(o2:Order) WHERE o2 = o RETURN o.status AS s, o2.amount AS a ORDER BY a",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.status AS s, o AS whole ORDER BY whole.amount",
    // virtual nodes reached without their variable: every property must come back
    "MATCH (c:Customer {entity_id:'c1'})<-[r:PLACED_BY]-(o:Order) RETURN startNode(r).status AS s ORDER BY s",
    "MATCH (c:Customer {entity_id:'c1'})<-[r:PLACED_BY]-(o:Order) RETURN startNode(r) AS n ORDER BY n.entity_id",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order)-[k:CONTAINS]->(:Item) RETURN endNode(k).sku AS sku ORDER BY sku",
    "MATCH (c:Customer {entity_id:'c1'})<-[r:PLACED_BY]-(o:Order) RETURN properties(startNode(r)) AS p ORDER BY p.status",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order)-[k:CONTAINS]->(:Item) RETURN endNode(k).sku AS s, keys(endNode(k)) AS ks ORDER BY s",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN keys(o) AS ks, o.entity_id AS e ORDER BY e",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o {.*} AS m ORDER BY m.status",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) WITH collect(o) AS os RETURN size([x IN os WHERE x.amount > 15]) AS n",
];

/// Unlabeled nodes and untyped relationships: they range over the stored labels and every
/// attached one (the shapes a graph explorer sends). Every query has a total `ORDER BY` or one
/// row.
const UNTYPED_CORPUS: &[&str] = &[
    "MATCH (n) RETURN count(n) AS n",
    "MATCH (n) RETURN labels(n) AS l, n.entity_id AS e ORDER BY e, l",
    "MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c ORDER BY l",
    "MATCH (n) WHERE NOT n:Order RETURN n.entity_id AS e ORDER BY e",
    "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL RETURN n ORDER BY n.entity_id LIMIT 7",
    "MATCH (n) RETURN n.entity_id AS e ORDER BY e SKIP 3 LIMIT 4",
    "MATCH (n) WHERE n.amount > 25 RETURN n.entity_id AS e, n.amount AS a ORDER BY e",
    "MATCH (n {entity_id:'o1'}) RETURN labels(n) AS l, n.status AS s",
    "MATCH (a)-[r]->(b) RETURN type(r) AS t, a.entity_id AS a, b.entity_id AS b ORDER BY t, a, b",
    "MATCH (a)-[r]->(b) RETURN type(r) AS t, count(*) AS c ORDER BY t",
    "MATCH (n)-[r]->(m) RETURN n, m ORDER BY n.entity_id, m.entity_id LIMIT 5",
    "MATCH (n)-[r]->(m) WHERE n.entity_id IN $ids2 AND m.entity_id IN $ids2 RETURN r, n.entity_id AS src, m.entity_id AS dst ORDER BY src, dst",
    "MATCH (c:Customer {entity_id:'c1'})-[r]-(n) RETURN type(r) AS t, labels(n) AS l, n.entity_id AS e ORDER BY t, e",
    "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[r]-(n) WHERE NOT n:Event RETURN type(r) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, rel, label",
    "MATCH (e:Customer {entity_id:'c2'}) WITH e OPTIONAL MATCH (e)-[r]-(n) WHERE NOT n:Event RETURN e.entity_id AS a, type(r) AS r, n.entity_id AS b ORDER BY r, b",
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[r]-(n) RETURN c.entity_id AS c, type(r) AS t, n.entity_id AS n ORDER BY c, t, n",
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[r]-(n) RETURN c.entity_id AS c, count(n) AS n ORDER BY c",
    "MATCH (o:Order)-[r]-(x) RETURN type(r) AS t, o.entity_id AS o, x.entity_id AS x ORDER BY t, o, x",
    "MATCH (a:Account)-[r]-(x) RETURN a.entity_id AS a, type(r) AS t, x.amount AS m ORDER BY a, m",
    "MATCH (a)-[r:PLACED_BY|KNOWS]->(b) RETURN type(r) AS t, a.entity_id AS a, b.entity_id AS b ORDER BY t, a, b",
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (n) WITH n ORDER BY n.entity_id LIMIT 3 RETURN collect(n.entity_id) AS l",
    // a LIMIT without ORDER BY over every branch
    "MATCH (n) WITH n LIMIT 3 RETURN count(*) AS c",
    "MATCH (n) WHERE n.status IS NULL RETURN count(*) AS c",
    // a lone unlabeled node beside a link island
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o), (n) RETURN count(*) AS c",
    // a typed link without direction, from either end
    "MATCH (c:Customer)-[r:PLACED_BY]-(o) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (o:Order)-[:PLACED_BY]-(c) WHERE o.status = 'late' RETURN o.entity_id AS o, c.name AS n ORDER BY o",
    // label tests decided per branch: the LIMIT reaches each table's fragment
    "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL WITH n LIMIT 300 RETURN count(*) AS c",
    "MATCH (n) WHERE NOT 'Order' IN labels(n) AND n.__schema_marker IS NULL RETURN n.entity_id AS e ORDER BY e",
    "MATCH (n) WHERE 'Order' IN labels(n) RETURN n.entity_id AS e ORDER BY e",
    "MATCH (n) WHERE n:Order OR n:Item WITH n LIMIT 300 RETURN count(*) AS c",
    "MATCH (n) WHERE NOT n:Order AND n.status IS NULL RETURN count(*) AS c",
    "MATCH (n) WHERE n:Payment AND n.amount > 6 RETURN n.entity_id AS e ORDER BY e",
    // a virtual type and no label: the whole query runs on the attached graph (rule 5)
    "MATCH ()-[r:CONTAINS]->() RETURN count(r) AS n",
    "MATCH (a)-[r:CONTAINS]->(b) RETURN count(*) AS n",
    // an edge sample: a plain LIMIT over the join (every row is alike, so rows compare)
    "MATCH (a)-[r:CONTAINS]->(b) RETURN labels(a) AS la, labels(b) AS lb LIMIT 3",
    // the first batch of orders joins to no 'C' item: the scans are fetched again
    "MATCH (a)-[r:CONTAINS]->(b) WHERE b.sku = 'C' RETURN a.entity_id AS a, b.entity_id AS b LIMIT 1",
    "MATCH (a)-[r:CONTAINS]->(b) WHERE b.sku = 'A' RETURN labels(b) AS l LIMIT 2",
];

/// Two hops that cross links: stored to virtual to stored, virtual to stored to virtual, and
/// untyped hops over every backing (the platform's neighbourhood shapes). Every query has a
/// total `ORDER BY` or one row.
const TWO_HOP_CORPUS: &[&str] = &[
    // the neighbour two-hop summary
    "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[]-(m)-[r2]-(n) WHERE NOT m:Event AND NOT n:Event AND n <> e RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, via, rel, label",
    "MATCH (e:Customer {entity_id:'c2'}) WITH e MATCH (e)-[]-(m)-[r2]-(n) WHERE NOT m:Event AND NOT n:Event AND n <> e RETURN labels(m)[0] AS via, type(r2) AS rel, labels(n)[0] AS label, count(*) AS c ORDER BY c DESC, via, rel, label",
    // depth=extended, the two-hop branch
    "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[]-(mid)-[r2]-(neighbor) WHERE NOT mid:Event AND NOT neighbor:Event AND neighbor <> e RETURN mid AS a, r2 AS r, neighbor AS b ORDER BY a.entity_id, b.entity_id, type(r), r.event_type, r.at LIMIT 50",
    "MATCH (e:Account {entity_id:'1'}) WITH e MATCH (e)-[]-(mid)-[r2]-(neighbor) WHERE neighbor <> e RETURN mid.entity_id AS a, type(r2) AS r, neighbor.entity_id AS b ORDER BY a, b",
    // virtual to stored to virtual, typed (relationship uniqueness keeps o1 <> o2)
    "MATCH (o1:Order)-[:PLACED_BY]->(c)<-[:PLACED_BY]-(o2:Order) RETURN o1.entity_id AS a, c.entity_id AS c, o2.entity_id AS b ORDER BY a, b",
    "MATCH (p1:Payment)-[:PAID_FROM]->(a)<-[:PAID_FROM]-(p2) RETURN p1.entity_id AS a, p2.entity_id AS b ORDER BY a, b",
    "MATCH (o:Order {entity_id:'o1'})-[]-(c)-[]-(x) RETURN labels(c)[0] AS l, x.entity_id AS x ORDER BY l, x",
    "MATCH (c:Customer {entity_id:'c1'}) WITH c MATCH (o:Order)-[:PLACED_BY]->(c)<-[:PLACED_BY]-(o2) RETURN o.entity_id AS a, o2.entity_id AS b ORDER BY a, b",
    // stored to virtual to stored: one order has one customer, so nothing
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:PLACED_BY]->(b:Customer) RETURN count(*) AS n",
    "MATCH (a:Customer {entity_id:'c1'})-[]-(o)-[]-(b:Customer) RETURN o.entity_id AS o, b.entity_id AS b ORDER BY o, b",
    // stored to virtual to virtual, and stored to stored to virtual
    "MATCH (c:Customer {entity_id:'c1'})-[]-(o)-[]-(i:Item) RETURN o.entity_id AS o, i.sku AS s ORDER BY o, s",
    "MATCH (c:Customer {entity_id:'c1'})-[:KNOWS]-(d)-[]-(x) RETURN d.entity_id AS d, x.entity_id AS x ORDER BY d, x",
    // an OPTIONAL two-hop over every backing
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[]-(m)-[r]-(n) WHERE n <> c RETURN c.entity_id AS c, count(n) AS n ORDER BY c",
    // the LIMIT stops every branch
    "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[]-(m)-[r2]-(n) WITH n LIMIT 2 RETURN count(*) AS c",
];

/// Timelines (B10): the platform's HAD_EVENT reads over two links and a stored edge. Every
/// query has a total `ORDER BY` or one row.
const TIMELINE_CORPUS: &[&str] = &[
    "MATCH (c:Customer {entity_id:'c1'})-[r:HAD_EVENT]->(x) RETURN r.event_type AS t, r.at AS at, r.importance AS i, r.summary_fields AS s, labels(x) AS l, x.entity_id AS e ORDER BY at, t, e",
    "MATCH (c:Customer)-[r:HAD_EVENT]->(o:Order) WHERE r.event_type = 'order_shipped' RETURN c.entity_id AS c, o.entity_id AS o, r.at AS at ORDER BY c, o",
    "MATCH (c:Customer)-[r:HAD_EVENT]->(x) WHERE r.at >= '2026-09-01' AND r.at < $until RETURN c.entity_id AS c, r.event_type AS t, r.at AS at ORDER BY at, c, t",
    "MATCH (c:Customer)-[r:HAD_EVENT]->(o:Order) RETURN r, o.status AS s ORDER BY r.at, r.event_type",
    "MATCH (c:Customer)-[r:HAD_EVENT]->(o:Order) MATCH (c)-[s:HAD_EVENT]->(x:Order) RETURN r ORDER BY r.at, r.event_type",
    "MATCH (c:Customer)-[r:HAD_EVENT]->() RETURN type(r) AS t, r.event_type AS e, count(*) AS n ORDER BY t, e",
    "MATCH (c:Customer {entity_id:'c2'})-[r]->(x) RETURN type(r) AS t, r.event_type AS e, x.entity_id AS x ORDER BY t, e, x",
    "MATCH (o:Order)<-[r:HAD_EVENT]-(c:Customer) WHERE o.status = 'late' AND r.event_type IN ['order_placed'] RETURN o.entity_id AS o, r.at AS at ORDER BY o",
    "MATCH (c:Customer)-[r:HAD_EVENT {event_type:'order_placed'}]->(o:Order) RETURN count(r) AS n, min(r.at) AS first, max(r.at) AS last",
    "MATCH (e:Customer {entity_id:'c1'}) OPTIONAL MATCH (e)-[r:HAD_EVENT]->(ev) WHERE r.event_type <> 'referred' RETURN e.entity_id AS e, r.event_type AS t, ev.entity_id AS x ORDER BY t, x",
];

/// The parameters the corpora use.
fn corpus_params() -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "st".to_string(),
            Value::List(vec![Value::Str("late".into())]),
        ),
        (
            "until".to_string(),
            Value::Str("2026-09-03T00:00:00.5+00:00".into()),
        ),
        (
            "ids".to_string(),
            Value::List(
                ["c1", "c2", "c4", "c5", "zz"]
                    .map(|s| Value::Str(s.into()))
                    .to_vec(),
            ),
        ),
        (
            "ids2".to_string(),
            Value::List(
                ["c1", "c2", "c3", "o1", "o3", "1", "p1", "o9", "c5"]
                    .map(|s| Value::Str(s.into()))
                    .to_vec(),
            ),
        ),
    ])
}

fn oracle(kind: Kind) {
    let Some(fx) = fixture(kind) else {
        eprintln!(
            "skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR or BRAINWIRE_TEST_FILES_EXTENSION_DIR \
             (DuckLake, files) or BRAINWIRE_WAREHOUSE_IT (warehouses) is not set"
        );
        return;
    };
    check_oracle(&fx);
}

/// Every corpus query, for every reader: the hybrid graph answers as the stored oracle.
fn check_oracle(fx: &Fx) {
    let params = corpus_params();
    let mut checked = 0;
    for (reader, visibility) in readers() {
        for q in CORPUS
            .iter()
            .chain(AGG_CORPUS)
            .chain(UNTYPED_CORPUS)
            .chain(TWO_HOP_CORPUS)
            .chain(TIMELINE_CORPUS)
        {
            let want = run(fx, "oracle", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(fx, "crm", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            assert_eq!(got, want, "{reader}: {q}");
            checked += 1;
        }
    }
    assert_eq!(
        checked,
        (CORPUS.len()
            + AGG_CORPUS.len()
            + UNTYPED_CORPUS.len()
            + TWO_HOP_CORPUS.len()
            + TIMELINE_CORPUS.len())
            * 3
    );
}

/// Virtual and stored agree on `% 0`, NaN equality and an ORDER BY over a RETURN alias: same
/// rows, or the same error.
#[test]
fn virtual_arithmetic_nan_and_order_by_alias_match_stored() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    // A NaN for the larger orders, the amount otherwise.
    let x = "WITH CASE WHEN o.amount > 20 THEN toFloat('NaN') ELSE toFloat(o.amount) END AS x";
    for q in [
        "MATCH (o:Order) RETURN o.entity_id AS o, o.amount % 0 AS m ORDER BY o",
        "MATCH (o:Order) RETURN o.entity_id AS o, o.amount / 0 AS m ORDER BY o",
        "MATCH (o:Order) RETURN o.entity_id AS o, (o.amount - o.amount - 9223372036854775807 - 1) % -1 AS m ORDER BY o",
        "MATCH (o:Order) RETURN o.entity_id AS o, (o.amount - o.amount - 9223372036854775807 - 1) / -1 AS m ORDER BY o",
        "MATCH (o:Order) RETURN o.entity_id AS o, toString(toFloat(o.amount) * 1e20) AS a, toString(toFloat(o.amount) / 1e5) AS b ORDER BY o",
        "MATCH (o:Order) WITH o, toFloat('NaN') AS nan RETURN o.entity_id AS o, nan = nan AS eq, nan <> nan AS ne, nan IN [nan] AS i, nan IN [1.0, null] AS n, nan < 1.0 AS lt ORDER BY o LIMIT 2",
        "MATCH (o:Order) WITH toFloat(o.amount) * toFloat('NaN') AS x RETURN x = x AS eq, count(*) AS n",
        &format!("MATCH (o:Order) {x} RETURN x AS x, count(*) AS n ORDER BY toString(x)"),
        &format!("MATCH (o:Order) {x} RETURN count(DISTINCT x) AS d, count(x) AS n"),
        &format!("MATCH (o:Order) {x} WITH DISTINCT x RETURN toString(x) AS t ORDER BY t"),
        "MATCH (o:Order) RETURN o AS x ORDER BY x.amount DESC, x.entity_id LIMIT 3",
        "MATCH (o:Order) RETURN o.status AS s, count(*) AS n ORDER BY -n, s",
        "MATCH (o:Order) RETURN o.entity_id AS e, o.amount AS a ORDER BY a * -1, e",
    ] {
        let want = run(&fx, "oracle", q, &p, None);
        let got = run(&fx, "crm", q, &p, None);
        match (got, want) {
            (Ok(g), Ok(w)) => assert_eq!(g, w, "{q}"),
            (
                Err(ExecError::External { code, message }),
                Err(ExecError::External {
                    code: want_code,
                    message: want_message,
                }),
            ) => {
                assert!(message.contains(&want_message), "{q}: {message} / {want_message}");
                assert_eq!(code, want_code, "{q}");
            }
            (
                Err(ExecError::External { code, .. }),
                Err(ExecError::Statement {
                    code: want_code, ..
                }),
            ) => {
                assert_eq!(code, want_code, "{q}");
            }
            (g, w) => panic!("{q}: hybrid {g:?}, stored {w:?}"),
        }
    }
}

#[test]
fn oracle_duckdb_file() {
    oracle(Kind::File);
}

#[test]
fn oracle_duckdb_directory() {
    oracle(Kind::Dir);
}

#[test]
fn oracle_ducklake() {
    oracle(Kind::Lake);
}

#[test]
fn oracle_files_delta_and_parquet() {
    oracle(Kind::Files);
}

/// A link table is never in the attached graph's local cache: once the cache is ready, the
/// links still read the source, and every query answers as the stored oracle does.
#[test]
fn a_cached_attachment_answers_links_from_the_source() {
    for kind in [Kind::File, Kind::Files] {
        let Some(mut fx) = fixture(kind) else {
            eprintln!("skipped: the extension directory is not set");
            continue;
        };
        let dir = fx.config.server.data_dir.clone();
        let mut m = brainwire_virtual::catalog::load_one(&dir, "lake").unwrap();
        m.cache = true;
        brainwire_virtual::catalog::replace(&dir, "lake", &m).unwrap();
        fx.dbs = None;
        fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
        let started = std::time::Instant::now();
        // Item's table is no link table, so it is the one read from the cache.
        while !explain(&fx, "MATCH (i:Item) RETURN count(i) AS n").contains("bwcache_") {
            assert!(started.elapsed().as_secs() < 60, "the cache never came up");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let links = explain(
            &fx,
            "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.status AS s",
        );
        assert!(!links.contains("bwcache_"), "{links}");
        check_oracle(&fx);
    }
}

/// `EXPLAIN` text of a query on the hybrid graph.
fn explain(fx: &Fx, q: &str) -> String {
    run(fx, "crm", &format!("EXPLAIN {q}"), &BTreeMap::new(), None)
        .unwrap()
        .join("\n")
}

#[test]
fn aggregates_over_the_virtual_side_run_in_the_fragment() {
    let fx = fixture(Kind::File).unwrap();
    for (q, pushed) in [
        ("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.segment AS s, count(o) AS n, sum(o.amount) AS t, avg(o.amount) AS a, count(DISTINCT o.status) AS d", true),
        ("MATCH (c:Customer) WHERE c.entity_id IN ['c1','c2'] MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n", true),
        ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c.name AS n, max(o.amount) AS m", true),
        ("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, collect(o.amount) AS l", false),
        ("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.status AS s, count(*) AS n", false),
        ("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount * 2 > 50 RETURN count(o) AS n", false),
    ] {
        let text = explain(&fx, q);
        assert_eq!(text.contains("partial aggregates"), pushed, "{q}: {text}");
        assert_eq!(text.contains("GROUP BY"), pushed, "{q}: {text}");
    }
}

#[test]
fn fragments_return_only_the_properties_the_query_reads() {
    let fx = fixture(Kind::File).unwrap();
    let q = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.status AS s";
    let text = explain(&fx, q);
    assert!(
        text.contains("status") && !text.contains("amount"),
        "{text}"
    );
    // A node returned whole carries every property.
    let q = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o";
    assert!(explain(&fx, q).contains("amount"));
    // A property used only in a pushed filter is read for the filter.
    let q = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order {status:'late'}) RETURN count(*) AS n";
    assert!(explain(&fx, q).contains("status"));
}

#[test]
fn oracle_redshift() {
    oracle(Kind::Redshift);
}

#[test]
fn oracle_databricks() {
    oracle(Kind::Databricks);
}

#[test]
fn acl_matrix_hides_a_link_when_either_endpoint_is_invisible() {
    let fx = fixture(Kind::File).unwrap();
    let alice = readers()[1].1.clone();
    let p = BTreeMap::new();
    // c3 is bob's: alice cannot see o4's link to it although o4 is hers.
    let q = "MATCH (o:Order {status:'ok'})-[:PLACED_BY]->(c:Customer) RETURN o.entity_id AS o ORDER BY o";
    assert_eq!(
        run(&fx, "crm", q, &p, alice.clone()).unwrap(),
        ["Str(\"o2\")", "Str(\"o7\")"]
    );
    // o3 is bob's: c2's count for alice leaves it out.
    let q = "MATCH (c:Customer {entity_id:'c2'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(run(&fx, "crm", q, &p, alice).unwrap(), ["Int(1)"]);
    assert_eq!(run(&fx, "crm", q, &p, None).unwrap(), ["Int(2)"]);
}

#[test]
fn explain_shows_the_fragments_without_key_values() {
    let fx = fixture(Kind::File).unwrap();
    let out = run(
        &fx,
        "crm",
        "EXPLAIN MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o)",
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let text = out.join("\n");
    assert!(
        text.contains("Anchor") && text.contains("EntityEq"),
        "{text}"
    );
    assert!(
        text.contains("BindJoin") && text.contains("bw_keys") && text.contains("keys 65536"),
        "{text}"
    );
    assert!(!text.contains("'c1'"), "{text}");
    let out = run(
        &fx,
        "crm",
        "EXPLAIN MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c",
        &BTreeMap::new(),
        None,
    )
    .unwrap()
    .join("\n");
    assert!(
        out.contains("VirtualAnchor") && out.contains("probe Customer"),
        "{out}"
    );
}

#[test]
fn writes_that_read_virtual_labels_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for (q, needle) in [
        (
            "CREATE (:Order {entity_id:'x'})",
            "label Order is virtual (graph lake)",
        ),
        (
            "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) SET c.flag = true",
            "writes in a statement that reads a virtual label",
        ),
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, message }) => {
                assert_eq!(code, "Neo.ClientError.Statement.NotSupported");
                assert!(message.contains(needle), "{message}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    // Stored writes still work in a hybrid graph.
    run(&fx, "crm", "CREATE (:Customer {entity_id:'c8'})", &p, None).unwrap();
}

#[test]
fn untyped_patterns_that_cannot_run_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for (q, needle) in [
        // Three links in one MATCH (two are fine).
        (
            "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:PLACED_BY]->(b)<-[:PLACED_BY]-(o2) RETURN count(*) AS n",
            "more than two links in a MATCH",
        ),
        // (With the timeline links, its untyped hops have too many backings first.)
        (
            "MATCH (a:Customer {entity_id:'c1'})-[]-(m)-[]-(n)-[]-(x) RETURN count(*) AS n",
            "too many possible backings",
        ),
        // Too many backings for one MATCH.
        (
            "MATCH (a)-[]-(b)-[]-(c)-[]-(d)-[]-(e) RETURN count(*) AS n",
            "too many possible backings",
        ),
        // A node that is stored in some rows and virtual in others, in a later pattern.
        (
            "MATCH (n) WITH n MATCH (n)-[r]->(m) RETURN count(*) AS n",
            "unlabeled pattern used again",
        ),
        // Writes may reach the attached graph through an unlabeled node.
        (
            "MATCH (n) SET n.flag = true",
            "writes in a statement that reads a virtual label",
        ),
        (
            "MATCH (n) DETACH DELETE n",
            "writes in a statement that reads a virtual label",
        ),
        // Refused when planned, before stored rows could stream.
        (
            "MATCH (a)-[*1..2]->(b) RETURN a.entity_id AS a LIMIT 1",
            "variable-length",
        ),
    ] {
        not_supported(run(&fx, "crm", q, &p, None), needle);
    }
    // Nothing was written.
    let q = "MATCH (c:Customer) WHERE c.flag IS NULL RETURN count(c) AS n";
    assert_eq!(run(&fx, "crm", q, &p, None).unwrap(), ["Int(5)"]);
}

#[test]
fn explain_shows_the_alternatives_of_an_untyped_pattern() {
    let fx = fixture(Kind::File).unwrap();
    let text = explain(&fx, "MATCH (c:Customer {entity_id:'c1'})-[r]-(n) RETURN n");
    assert!(text.contains("Alternatives"), "{text}");
    assert!(text.contains("BindJoin"), "{text}");
}

/// The platform's explorer query: the label test is decided per branch, so each attached
/// label's fragment carries the LIMIT and no local filter; a filter that is not decidable keeps
/// the LIMIT local.
#[test]
fn platform_limit_queries_push_the_limit_and_match_the_oracle() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for q in [
        "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL RETURN n LIMIT 300",
        "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL WITH n LIMIT 300 RETURN n",
    ] {
        for (reader, v) in readers() {
            let want = sorted(run(&fx, "oracle", q, &p, v.clone())).unwrap();
            assert_eq!(sorted(run(&fx, "crm", q, &p, v)).unwrap(), want, "{reader}: {q}");
        }
        let text = explain(&fx, q);
        let fragments = anchors(&text);
        assert_eq!(fragments.len(), 3, "{text}");
        for f in fragments {
            assert!(f.contains(", 0 local filters") && f.contains("LIMIT"), "{f}");
        }
    }
    // A branch whose label fails the test is not run at all.
    let text = explain(&fx, "MATCH (n) WHERE NOT n:Order RETURN n LIMIT 5");
    let fragments = anchors(&text);
    assert_eq!(fragments.len(), 2, "{text}");
    assert!(
        fragments
            .iter()
            .all(|f| f.contains("LIMIT") && !f.contains("orders")),
        "{text}"
    );
    // Arithmetic stays local, and so does the LIMIT.
    let text = explain(&fx, "MATCH (n) WHERE n.amount * 2 > 1 RETURN n LIMIT 5");
    let fragments = anchors(&text);
    assert_eq!(fragments.len(), 3, "{text}");
    for f in fragments {
        assert!(
            f.contains(", 1 local filters") && !f.contains("LIMIT"),
            "{f}"
        );
    }
}

/// The `VirtualAnchor` rows of an `EXPLAIN`.
fn anchors(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|l| l.contains("VirtualAnchor"))
        .collect()
}

/// A second link on orders, `BILLED_TO` another customer: stored to virtual to stored with two
/// different stored ends.
fn add_billing(fx: &mut Fx) {
    fx.dbs = None;
    let file = fx._dir.path().join("lake.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(
            "ALTER TABLE orders ADD COLUMN billed_to VARCHAR;
             UPDATE orders SET billed_to = CASE order_id WHEN 'o1' THEN 'c2' WHEN 'o2' THEN 'c1'
               WHEN 'o3' THEN 'c1' WHEN 'o5' THEN 'c9' WHEN 'o9' THEN 'c3' ELSE NULL END;",
        )
        .unwrap();
    let data = &fx.config.server.data_dir;
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let oracle = dbs.get("oracle").unwrap();
        let added: brainwire_core::schema::GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[],
                "edges":[{"type":"BILLED_TO","from":{"label":"Order"},"to":{"label":"Customer"},"properties":["order_id"]}]}"#,
        )
        .unwrap();
        oracle.apply_ontology(&added).unwrap();
        for (o, c) in [("o1", "c2"), ("o2", "c1"), ("o3", "c1"), ("o9", "c3")] {
            run_stored(
                &oracle,
                &format!(
                    "MATCH (o:Order {{entity_id:'{o}'}}) MATCH (c:Customer {{entity_id:'{c}'}}) CREATE (o)-[:BILLED_TO {{order_id:'{o}'}}]->(c)"
                ),
            );
        }
    }
    let mut def = brainwire_virtual::hybrid::load(data, "crm")
        .unwrap()
        .unwrap();
    def.links.push(
        serde_json::from_str(
            r#"{"type":"BILLED_TO","virtual":"lake","table":"orders","key":["order_id"],
                "source":{"label":"Order","columns":["order_id"]},
                "target":{"label":"Customer","columns":["billed_to"]}}"#,
        )
        .unwrap(),
    );
    brainwire_virtual::hybrid::save(data, "crm", &def).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
}

const BILLING_CORPUS: &[&str] = &[
    "MATCH (a:Customer)<-[:PLACED_BY]-(o:Order)-[:BILLED_TO]->(b:Customer) RETURN a.entity_id AS a, o.entity_id AS o, b.entity_id AS b ORDER BY o",
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b) WHERE a <> b RETURN o.entity_id AS o ORDER BY o",
    "MATCH (a:Customer {entity_id:'c1'}) WITH a MATCH (a)-[]-(o)-[]-(b:Customer) RETURN o.entity_id AS o, b.entity_id AS b ORDER BY o, b",
    // the bound end is used as the bind join's key, whichever side it is on
    "MATCH (b:Customer {entity_id:'c1'}) WITH b MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b) RETURN a.entity_id AS a, o.entity_id AS o ORDER BY o",
    "MATCH (a:Customer {entity_id:'c1'}), (b:Customer {entity_id:'c2'}) MATCH (a)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b) RETURN o.entity_id AS o",
    "MATCH (a:Customer {entity_id:'c1'}), (b:Customer {entity_id:'c2'}) MATCH (a)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b)-[:KNOWS]-(k) WHERE k.segment = 'retail' RETURN o.entity_id AS o, k.entity_id AS k ORDER BY o, k",
    // a stored chain after the second stored end
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b)-[:KNOWS]-(k) RETURN o.entity_id AS o, b.entity_id AS b, k.entity_id AS k ORDER BY o, k",
    // a virtual anchor with two stored ends
    "MATCH (o:Order {status:'late'})-[:BILLED_TO]->(b), (o)-[:PLACED_BY]->(a) RETURN o.entity_id AS o, a.entity_id AS a, b.name AS n ORDER BY o",
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b {segment:'smb'}) RETURN o.entity_id AS o ORDER BY o",
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(a) RETURN a.entity_id AS a, o.entity_id AS o ORDER BY o",
    // OPTIONAL, typed and untyped
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order)-[:BILLED_TO]->(b:Customer) RETURN c.entity_id AS c, o.entity_id AS o, b.entity_id AS b ORDER BY c, o",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o)-[]->(b:Customer) RETURN c.entity_id AS c, o.entity_id AS o, b.entity_id AS b ORDER BY c, o, b",
    // aggregates: a missing second end drops the row before counting
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b) RETURN a.entity_id AS a, count(*) AS n ORDER BY a",
    "MATCH (a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b) RETURN b.entity_id AS b, count(o) AS n ORDER BY b",
    // both links returned, with their stored ends
    "MATCH (a:Customer {entity_id:'c1'})<-[r1:PLACED_BY]-(o)-[r2:BILLED_TO]->(b) RETURN r1, r2, startNode(r2).entity_id AS s, endNode(r2).entity_id AS e ORDER BY s",
];

#[test]
fn two_links_through_one_virtual_node_match_the_oracle() {
    let mut fx = fixture(Kind::File).unwrap();
    add_billing(&mut fx);
    let p = corpus_params();
    for (reader, visibility) in readers() {
        for q in BILLING_CORPUS
            .iter()
            .chain(TWO_HOP_CORPUS)
            .chain(UNTYPED_CORPUS)
        {
            let want = run(&fx, "oracle", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            assert_eq!(got, want, "{reader}: {q}");
        }
    }
    // The platform's depth=extended query, whole (a UNION of LIMITed branches).
    let q = "MATCH (e:Customer {entity_id: $entity_id}) WITH e
             OPTIONAL MATCH (e)-[r]-(neighbor) WHERE NOT neighbor:Event
             RETURN e AS a, r AS r, neighbor AS b LIMIT $limit
             UNION
             MATCH (e:Customer {entity_id: $entity_id}) WITH e
             MATCH (e)-[]-(mid)-[r2]-(neighbor) WHERE NOT mid:Event AND NOT neighbor:Event AND neighbor <> e
             RETURN mid AS a, r2 AS r, neighbor AS b LIMIT $limit";
    for id in ["c1", "c2", "c3"] {
        let p = BTreeMap::from([
            ("entity_id".to_string(), Value::Str(id.into())),
            ("limit".to_string(), Value::Int(1000)),
        ]);
        for (reader, v) in readers() {
            let want = sorted(run(&fx, "oracle", q, &p, v.clone())).unwrap();
            assert_eq!(
                sorted(run(&fx, "crm", q, &p, v)).unwrap(),
                want,
                "{reader}: {id}"
            );
        }
    }
}

#[test]
fn a_bind_join_batches_more_than_64_keys_through_the_key_table() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    // 200 more customers, each with no orders, plus the fixture's.
    let mut t = QueryTransaction::begin(&db).unwrap();
    t.run(
        "UNWIND range(1, 200) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
        &BTreeMap::new(),
    )
    .unwrap();
    t.commit().unwrap();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(
        run(&fx, "crm", q, &BTreeMap::new(), None).unwrap(),
        ["Int(7)"]
    );
}

/// What the warehouse stand-in received, one entry per statement: the PostgreSQL log lines, or
/// the Databricks mock's statements with their parameters.
fn warehouse_statements(kind: Kind) -> Vec<String> {
    let var = |k: &str| std::env::var(k).unwrap();
    if kind == Kind::Redshift {
        let out = std::process::Command::new("docker")
            .args(["logs", &var("WH_PG_CONTAINER")])
            .output()
            .unwrap();
        return String::from_utf8_lossy(&out.stderr)
            .lines()
            .map(String::from)
            .collect();
    }
    let url = format!("http://{}/mock/state", var("WH_DATABRICKS_HOST"));
    let out = std::process::Command::new("curl")
        .args(["-fsS", &url])
        .output()
        .unwrap();
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    state["seen"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// Each bind batch over a warehouse loads its own scans (and key table); the previous batch's
/// must be freed when the next one loads, not kept until the transaction ends (review I1). A
/// 16 MiB DuckDB without spill holds one batch; dozens of kept batches do not fit.
#[test]
fn warehouse_bind_batches_keep_duckdb_memory_flat() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture_with(kind, |c| {
            c.server.virtual_duckdb_memory_mib = 16;
            c.server.virtual_duckdb_spill_mib = 0;
        }) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        // An order for each of 10,000 more customers, so every batch fetches rows.
        let schema = fx.schema.clone().unwrap();
        let var = |k: &str| std::env::var(k).unwrap();
        if kind == Kind::Redshift {
            sh(
                std::process::Command::new("docker").args([
                    "exec",
                    "-i",
                    &var("WH_PG_CONTAINER"),
                    "psql",
                    "-q",
                    "-U",
                    "postgres",
                    "-v",
                    "ON_ERROR_STOP=1",
                ]),
                &format!(
                    "INSERT INTO {schema}.orders SELECT 'ox' || i, 'x' || i, 'ok', i, NULL \
                     FROM generate_series(1, 10000) i;"
                ),
            );
        } else {
            let body = serde_json::json!({
                "table": format!("{schema}.orders"),
                "sql": "INSERT INTO {t} SELECT 'ox' || i, 'x' || i, 'ok', i, NULL FROM range(1, 10001) r(i)",
            })
            .to_string();
            let url = format!("http://{}/mock/commit", var("WH_DATABRICKS_HOST"));
            sh(
                std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
                &body,
            );
        }
        let db = fx.dbs().get("crm").unwrap();
        let mut t = QueryTransaction::begin(&db).unwrap();
        t.run(
            "UNWIND range(1, 10000) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
            &BTreeMap::new(),
        )
        .unwrap();
        t.commit().unwrap();
        // A 1 MiB query budget ends each batch at its 1/16 cap: dozens of batches of a few
        // hundred keys (each through the key table), each fetching its orders.
        let limits = ExecutionLimits {
            memory_bytes: 1 << 20,
            ..ExecutionLimits::default()
        };
        let mut t = hybrid_txn(&fx, &db, None, limits);
        // A stored filter keeps the bind join (a scan of the whole label would group the
        // fragment at the warehouse instead).
        let q = "MATCH (c:Customer) WHERE c.entity_id <> '' \
                 MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
        let got = t
            .run(q, &BTreeMap::new())
            .map(rows)
            .unwrap_or_else(|e| panic!("{}: {e}", kind == Kind::Redshift));
        assert_eq!(got, ["Int(10007)"]);
    }
}

/// EXPLAIN of a bind join over a warehouse shows the key list on the link scan, for a string
/// and for an integer link column (values as placeholders).
#[test]
fn warehouse_explain_shows_the_key_list_of_every_link() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture(kind) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        for (q, column) in [
            (
                "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.amount AS a",
                "customer_id",
            ),
            (
                "MATCH (a:Account)<-[:PAID_FROM]-(p:Payment) RETURN p.amount AS a",
                "account_id",
            ),
        ] {
            // The scan lines follow the local SQL in the `sql` column (escaped newlines here).
            let text = explain(&fx, q);
            // Redshift quotes identifiers with `"` (escaped here), Databricks with backticks.
            let quote = if kind == Kind::Redshift { "\\\"" } else { "`" };
            let pushed = text.split("\\n").any(|l| {
                l.starts_with("-- bw_scan_") && l.contains(&format!("{quote}{column}{quote} IN ("))
            });
            assert!(pushed, "{q}: {text}");
        }
    }
}

/// The same through a warehouse: the key table's values go to the warehouse as an IN list.
#[test]
fn a_warehouse_bind_join_pushes_more_than_64_keys() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture(kind) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        let before = warehouse_statements(kind).len();
        let db = fx.dbs().get("crm").unwrap();
        let mut t = QueryTransaction::begin(&db).unwrap();
        t.run(
            "UNWIND range(1, 200) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
            &BTreeMap::new(),
        )
        .unwrap();
        t.commit().unwrap();
        // A stored filter keeps the bind join (a scan of the whole label would group the
        // fragment at the warehouse instead).
        let q = "MATCH (c:Customer) WHERE c.entity_id <> '' \
                 MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
        assert_eq!(
            run(&fx, "crm", q, &BTreeMap::new(), None).unwrap(),
            ["Int(7)"]
        );
        // The 205 stored keys reached the warehouse as a list on the link column.
        let pushed = warehouse_statements(kind)[before..]
            .iter()
            .any(|s| s.contains("customer_id") && s.contains("IN (") && s.contains("x200"));
        assert!(
            pushed,
            "the key batch was not pushed ({})",
            kind == Kind::Redshift
        );
    }
}

#[test]
fn a_lake_that_failed_to_load_leaves_stored_queries_working() {
    let fx = fixture(Kind::File).unwrap();
    let mut fx = fx;
    fx.dbs = None;
    std::fs::remove_file(fx._dir.path().join("lake.duckdb")).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let p = BTreeMap::new();
    let db = fx.dbs().get("crm").unwrap();
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    let stored = t
        .run("MATCH (c:Customer) RETURN count(c) AS n", &p)
        .map(rows)
        .unwrap();
    assert_eq!(stored, ["Int(5)"]);
    match t.run(
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o)",
        &p,
    ) {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
            assert!(message.contains("'lake'"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

/// A second attached graph, `desk` (tickets filed by customers, a DuckDB file), next to `lake`
/// on `crm`, each with its own link; the oracle graph gets the same rows stored.
fn attach_desk(fx: &mut Fx) {
    attach_desk_on(fx, Kind::File);
}

/// [`attach_desk`] with the tickets in `kind`'s source: a DuckDB file, or (`Databricks`) the
/// Databricks API mock, under this fixture's schema plus `d`.
fn attach_desk_on(fx: &mut Fx, kind: Kind) {
    fx.dbs = None;
    let file = fx._dir.path().join("desk.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(DESK_SQL)
        .unwrap();
    let source = if kind == Kind::Databricks {
        let schema = format!("{}d", fx.schema.as_deref().expect("a warehouse fixture"));
        let host = std::env::var("WH_DATABRICKS_HOST").unwrap();
        let body = serde_json::json!({"path": file, "schema": schema}).to_string();
        sh(
            std::process::Command::new("curl").args([
                "-fsS",
                "--data-binary",
                "@-",
                &format!("http://{host}/mock/load"),
            ]),
            &body,
        );
        format!(
            r#"{{"kind":"databricks","host":"{host}","warehouse_id":"wh1","schema":"hyb","tables":{{"tickets":"{schema}.tickets"}}}}"#
        )
    } else {
        format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&file))
    };
    let mapping = format!(
        r#"{{"version":"1","source":{source},"governed":true,
          "nodes":[{{"label":"Ticket","table":"tickets","key":["ticket_id"],
                     "properties":{{"severity":"severity"}},"acl":{{"allow":"acl_allow"}}}}],
          "edges":[]}}"#
    );
    let data = &fx.config.server.data_dir;
    brainwire_virtual::catalog::save(
        data,
        "desk",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let oracle = dbs.get("oracle").unwrap();
        let added: brainwire_core::schema::GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Ticket","properties":["ticket_id","severity"]}],
                "edges":[{"type":"FILED_BY","from":{"label":"Ticket"},"to":{"label":"Customer"},"properties":["ticket_id"]}]}"#,
        )
        .unwrap();
        oracle.apply_ontology(&added).unwrap();
        for (t, c, sev, acl) in TICKETS {
            run_stored(
                &oracle,
                &format!("CREATE (:Ticket {{entity_id:'{t}', ticket_id:'{t}', severity:{sev}}})"),
            );
            if let Some(c) = c {
                run_stored(
                    &oracle,
                    &format!(
                        "MATCH (t:Ticket {{entity_id:'{t}'}}) MATCH (c:Customer {{entity_id:'{c}'}}) CREATE (t)-[:FILED_BY {{ticket_id:'{t}'}}]->(c)"
                    ),
                );
            }
            if let Some(call) = acl_call("Ticket", t, *acl) {
                run_stored(&oracle, &call);
            }
        }
    }
    let mut def = brainwire_virtual::hybrid::load(data, "crm")
        .unwrap()
        .unwrap();
    def.attach.push("desk".into());
    def.links.push(
        serde_json::from_str(
            r#"{"type":"FILED_BY","virtual":"desk","table":"tickets","key":["ticket_id"],
                "source":{"label":"Ticket","columns":["ticket_id"]},
                "target":{"label":"Customer","columns":["customer_id"]}}"#,
        )
        .unwrap(),
    );
    brainwire_virtual::hybrid::save(data, "crm", &def).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
}

// (ticket, customer, severity, acl)
const TICKETS: &[(&str, Option<&str>, i64, Acl)] = &[
    ("t1", Some("c1"), 3, Some(&["alice"])),
    ("t2", Some("c1"), 1, Some(&["bob"])),
    ("t3", Some("c3"), 2, None),
    ("t4", Some("c9"), 5, Some(&["alice"])),
    ("t5", None, 4, Some(&["alice"])),
];

const DESK_SQL: &str = "CREATE TABLE tickets(ticket_id varchar, customer_id varchar, severity bigint, acl_allow varchar[]);
     INSERT INTO tickets VALUES ('t1', 'c1', 3, ['alice']), ('t2', 'c1', 1, ['bob']), ('t3', 'c3', 2, NULL),
                                ('t4', 'c9', 5, ['alice']), ('t5', NULL, 4, ['alice']);";

/// Two attached graphs on one stored graph, each with its own link: every query (one graph per
/// MATCH, both in one query, unlabeled over both) equals the same data stored.
const MULTI_CORPUS: &[&str] = &[
    "MATCH (t:Ticket)-[:FILED_BY]->(c:Customer) RETURN t.entity_id AS t, c.name AS n ORDER BY t",
    "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, count(t) AS n, max(t.severity) AS s ORDER BY c",
    "MATCH (t:Ticket) WHERE t.severity > 2 RETURN t.entity_id AS t ORDER BY t",
    "MATCH (t:Ticket) RETURN count(t) AS n",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:FILED_BY]-(t:Ticket) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(DISTINCT t) AS t, count(DISTINCT o) AS o ORDER BY c",
    "MATCH (c:Customer {entity_id:'c1'})-[r]-(n) RETURN type(r) AS t, n.entity_id AS e ORDER BY t, e",
    "MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c ORDER BY l",
    "MATCH (a)-[r]->(b) RETURN type(r) AS t, count(*) AS c ORDER BY t",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[r]-(x) RETURN c.entity_id AS c, type(r) AS t, x.entity_id AS x ORDER BY c, t, x",
    // virtual to stored to virtual across the two attached graphs
    "MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket) RETURN o.entity_id AS o, c.entity_id AS c, t.entity_id AS t ORDER BY o, t",
    "MATCH (t:Ticket {entity_id:'t1'})-[]-(c)-[]-(x) RETURN labels(x)[0] AS l, x.entity_id AS x ORDER BY l, x",
    "MATCH (c:Customer {entity_id:'c1'}) WITH c MATCH (t:Ticket)-[]-(c)-[]-(x) RETURN t.entity_id AS t, x.entity_id AS x ORDER BY t, x",
    "MATCH (c:Customer) OPTIONAL MATCH (o:Order)-[]-(c)-[]-(t:Ticket) RETURN c.entity_id AS c, o.entity_id AS o, t.entity_id AS t ORDER BY c, o, t",
];

#[test]
fn two_attached_graphs_match_the_oracle() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    let p = corpus_params();
    for (reader, visibility) in readers() {
        // A lone unlabeled node beside an island could be on either attached graph.
        let untyped = UNTYPED_CORPUS.iter().filter(|q| !q.contains(", (n)"));
        for q in MULTI_CORPUS
            .iter()
            .chain(untyped)
            .chain(CORPUS)
            .chain(TWO_HOP_CORPUS)
        {
            let want = run(&fx, "oracle", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            assert_eq!(got, want, "{reader}: {q}");
        }
    }
    // Typed, an OPTIONAL MATCH cannot be cut between the two graphs.
    not_supported(
        run(
            &fx,
            "crm",
            "MATCH (c:Customer) OPTIONAL MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket) RETURN count(*) AS n",
            &p,
            None,
        ),
        "OPTIONAL MATCH through links of two attached graphs",
    );
    // A cut whose first part still reads two graphs (another pattern of the second one).
    not_supported(
        run(
            &fx,
            "crm",
            "MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket), (t2:Ticket) RETURN count(*) AS n",
            &p,
            None,
        ),
        "one MATCH reading two attached graphs",
    );
    // One MATCH reads one attached graph.
    not_supported(
        run(
            &fx,
            "crm",
            "MATCH (o:Order), (t:Ticket) RETURN count(*) AS n",
            &p,
            None,
        ),
        "two attached graphs",
    );
    not_supported(
        run(
            &fx,
            "crm",
            "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o), (n) RETURN count(*) AS c",
            &p,
            None,
        ),
        "two attached graphs",
    );
}

/// Patterns of one MATCH whose untyped parts land on two attached graphs in separate islands
/// match rows (a cartesian product, or two links from one stored node): the hybrid answers
/// as the oracle or refuses, never leaves those combinations out.
#[test]
fn cross_graph_islands_of_one_match_are_never_dropped() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    let p = BTreeMap::new();
    for q in [
        "MATCH (a)-[r]->(b), (t:Ticket) RETURN count(*) AS n",
        "MATCH (t:Ticket), (a)-[r]->(b) RETURN count(*) AS n",
        "MATCH (o:Order), (a)-[r]-(b) RETURN count(*) AS n",
        "MATCH (c:Customer {entity_id:'c1'}) MATCH (c)-[r]-(x), (c)-[s]-(y) RETURN count(*) AS n",
        "MATCH (c:Customer {entity_id:'c1'})-[r]-(x), (c)-[s]-(y) RETURN count(*) AS n",
        // One island over two graphs matches nothing: answered, not refused.
        "MATCH (t:Ticket)-[r]-(x) RETURN count(*) AS n",
        "MATCH (o:Order)-[r]->(x) RETURN count(*) AS n",
    ] {
        let want = run(&fx, "oracle", q, &p, None).unwrap();
        match run(&fx, "crm", q, &p, None) {
            Ok(got) => assert_eq!(got, want, "{q}"),
            Err(ExecError::External {
                code: "Neo.ClientError.Statement.NotSupported",
                message,
            }) => {
                // Only patterns in separate islands may be refused.
                assert!(q.contains(", ("), "{q}: refused: {message}");
                eprintln!("{q}: refused: {message}");
            }
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

/// Each attached graph needs its own grant: without the one of `desk`, queries reading it
/// (also through an unlabeled node) are refused and the rest still run.
#[test]
fn each_attached_graph_has_its_own_grant() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    let db = fx.dbs().get("crm").unwrap();
    let attached = fx.dbs().hybrid("crm").unwrap();
    let begin = || {
        QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(
                attached.begin_with(None, &|graph: &str| graph == "lake"),
            ))
    };
    let p = BTreeMap::new();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(begin().run(q, &p).map(rows).unwrap(), ["Int(7)"]);
    // Untyped patterns range over the stored labels and the granted attached graphs only.
    assert_eq!(
        begin()
            .run("MATCH (n) RETURN count(n) AS n", &p)
            .map(rows)
            .unwrap(),
        ["Int(29)"]
    );
    assert_eq!(
        begin()
            .run(
                "MATCH (c:Customer {entity_id:'c1'})-[r]-(x) RETURN count(*) AS n",
                &p
            )
            .map(rows)
            .unwrap(),
        // KNOWS x2, PLACED_BY x2, and HAD_EVENT: one stored, three from the links.
        ["Int(8)"]
    );
    // Two hops through the stored customer: its tickets (o1, c1, t1/t2) are left out too.
    assert_eq!(
        begin()
            .run(
                "MATCH (o:Order {entity_id:'o1'})-[]-(c)-[]-(x) RETURN count(*) AS n",
                &p
            )
            .map(rows)
            .unwrap(),
        // o1 reaches c1 three ways (PLACED_BY, two HAD_EVENT), each to c1's 7 other edges.
        ["Int(21)"]
    );
    for q in [
        "MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket) RETURN count(*) AS n",
        "MATCH (t:Ticket) RETURN count(t) AS n",
        "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN count(t) AS n",
    ] {
        match begin().run(q, &p) {
            Err(ExecError::Forbidden(_)) => {}
            other => panic!("{q}: {other:?}"),
        }
    }
}

/// An attached graph whose elements name no tables cannot apply `denied_tables`, nor a rule on
/// one of its properties: to a reader who carries one it is a graph without a grant.
#[test]
fn a_reader_whose_rules_an_attached_graph_cannot_settle_does_not_read_it() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let attached = fx.dbs().hybrid("crm").unwrap();
    for (policy, reads) in [
        (r#"{"allow_all":true}"#, true),
        (r#"{"allow_all":true,"denied_tables":["hr"]}"#, false),
        (
            r#"{"allow_all":true,"property_scope":{"status":{"tables":["hr"]}}}"#,
            false,
        ),
        (
            r#"{"allow_all":true,"property_scope":{"no_property":{"tables":["hr"]}}}"#,
            true,
        ),
    ] {
        let policy: ReadVisibility = serde_json::from_str(policy).unwrap();
        let mut tx = QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(
                attached.begin_with(Some(policy.clone()), &|_: &str| true),
            ))
            .with_read_visibility(policy)
            .unwrap();
        let p = BTreeMap::new();
        tx.run("MATCH (c:Customer) RETURN count(c)", &p).unwrap();
        match tx.run("MATCH (o:Order) RETURN count(o)", &p) {
            Ok(_) => assert!(reads),
            Err(ExecError::Forbidden(_)) => assert!(!reads),
            other => panic!("{other:?}"),
        }
    }
}

/// `db.labels()` and `db.relationshipTypes()` list the virtual labels, relationship types and
/// links of the attached graphs the reader may read, and nothing of the others.
#[test]
fn catalog_names_list_the_readable_attached_graphs() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    let db = fx.dbs().get("crm").unwrap();
    let attached = fx.dbs().hybrid("crm").unwrap();
    let names = |grant: &dyn Fn(&str) -> bool, q: &str| -> Vec<String> {
        QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(attached.begin_with(None, grant)))
            .run(q, &BTreeMap::new())
            .map(rows)
            .unwrap()
    };
    let all = |_: &str| true;
    let lake = |g: &str| g == "lake";
    let has = |names: &[String], n: &str| names.contains(&format!("Str({n:?})"));
    let labels = names(&all, "CALL db.labels() YIELD label RETURN label");
    for l in ["Customer", "Order", "Ticket"] {
        assert!(has(&labels, l), "{l}: {labels:?}");
    }
    let types = names(
        &all,
        "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType",
    );
    for t in ["PLACED_BY", "FILED_BY", "CONTAINS"] {
        assert!(has(&types, t), "{t}: {types:?}");
    }
    let labels = names(&lake, "CALL db.labels() YIELD label RETURN label");
    assert!(
        has(&labels, "Order") && !has(&labels, "Ticket"),
        "{labels:?}"
    );
    let types = names(
        &lake,
        "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType",
    );
    assert!(
        has(&types, "PLACED_BY") && has(&types, "CONTAINS"),
        "{types:?}"
    );
    assert!(!has(&types, "FILED_BY"), "{types:?}");
}

/// An attached graph whose source is down at start: queries reading it fail with
/// DatabaseUnavailable naming it (the other attached graph and the stored graph still run),
/// `hgraph status` says so, and once the source is back a later query opens it, no restart.
#[test]
fn a_source_down_at_start_recovers_without_a_restart() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    fx.dbs = None;
    let desk = fx._dir.path().join("desk.duckdb");
    let away = fx._dir.path().join("desk.away");
    std::fs::rename(&desk, &away).unwrap();
    let (report, ok) = crate::admin::hgraph_report(&fx.config, "crm").unwrap();
    assert!(!ok, "{report}");
    let states = report["attachments"].as_array().unwrap();
    assert_eq!(states.len(), 2, "{report}");
    assert_eq!(states[0]["graph"], "lake");
    assert_eq!(states[0]["status"], "ok");
    assert_eq!(states[1]["graph"], "desk");
    assert_eq!(states[1]["status"], "failed");
    assert_eq!(states[1]["retried_by_server"], true);
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let attached = fx.dbs().hybrid("crm").unwrap();
    assert!(attached.states()[0].state.is_ok());
    assert!(attached.states()[1].state.is_err());
    let p = BTreeMap::new();
    let desk_q = "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN count(t) AS n";
    let unavailable = |r: Result<Vec<String>, ExecError>| match r {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
            assert!(message.contains("'desk' (duckdb source)"), "{message}");
            assert!(message.contains("retry"), "{message}");
        }
        other => panic!("{other:?}"),
    };
    unavailable(run(&fx, "crm", desk_q, &p, None));
    unavailable(run(&fx, "crm", "MATCH (n) RETURN count(n) AS n", &p, None));
    let lake_q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(run(&fx, "crm", lake_q, &p, None).unwrap(), ["Int(7)"]);
    assert_eq!(
        run(
            &fx,
            "crm",
            "MATCH (c:Customer) RETURN count(c) AS n",
            &p,
            None
        )
        .unwrap(),
        ["Int(5)"]
    );
    // Back: the next query after the retry wait opens it.
    std::fs::rename(&away, &desk).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert_eq!(until_answered(&fx, desk_q), ["Int(3)"]);
    assert!(attached.states().iter().all(|s| s.state.is_ok()));
}

/// Runs `q` on `crm` until it answers (an attached graph reopens on a background thread
/// started by a failed query), for at most 5 s.
fn until_answered(fx: &Fx, q: &str) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match run(fx, "crm", q, &BTreeMap::new(), None) {
            Ok(rows) => return rows,
            Err(e) if Instant::now() < deadline => {
                let _ = e;
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("{q}: never recovered: {e}"),
        }
    }
}

/// The retry runs on a background thread: a query never waits for it (it fails at once with
/// DatabaseUnavailable while the source is down or being reopened), one attempt runs at a
/// time, and the next one waits for the backoff counted from the end of the failed attempt.
#[test]
fn a_retry_never_runs_on_the_query_thread() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let fx = fixture(Kind::File).unwrap();
    let data = fx.config.server.data_dir.clone();
    let def = brainwire_virtual::hybrid::load(&data, "crm")
        .unwrap()
        .unwrap();
    let mapping = brainwire_virtual::catalog::load_one(&data, "lake").unwrap();
    let mappings = BTreeMap::from([("lake".to_string(), mapping.clone())]);
    let graphs = BTreeMap::from([("lake".to_string(), Err("down".to_string()))]);
    let (attached, _) = brainwire_virtual::hybrid::Attached::checked(&def, &mappings, graphs, None)
        .err()
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let up = Arc::new(AtomicBool::new(false));
    let opener: brainwire_virtual::hybrid::Opener = {
        let (calls, up) = (Arc::clone(&calls), Arc::clone(&up));
        let options = crate::databases::duck_options(&fx.config, crate::databases::CLI_SPILL);
        Arc::new(move |name: &str| {
            calls.fetch_add(1, Ordering::SeqCst);
            // A slow source: a query waiting for this would take 400 ms.
            std::thread::sleep(Duration::from_millis(400));
            if !up.load(Ordering::SeqCst) {
                return Err("connection refused".into());
            }
            brainwire_virtual::graph::VirtualGraph::open(name, mapping.clone(), &options)
                .map_err(|e| e.to_string())
        })
    };
    let attached = Arc::new(attached.with_opener(opener));
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let run_once = || {
        let started = Instant::now();
        let r = QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(attached.begin(None, true)))
            .run(q, &p)
            .map(rows);
        (r, started.elapsed())
    };
    let fails_fast = || {
        let (r, took) = run_once();
        match r {
            Err(ExecError::External { code, .. }) => {
                assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable")
            }
            other => panic!("{other:?}"),
        }
        assert!(
            took < Duration::from_millis(250),
            "the query waited {took:?}"
        );
    };
    for _ in 0..5 {
        fails_fast();
    }
    // The retry thread may not have reached the opener yet on a slow runner.
    let deadline = Instant::now() + Duration::from_millis(300);
    while calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1, "one attempt at a time");
    // The attempt fails at about 400 ms; the backoff (1 s) starts then.
    std::thread::sleep(Duration::from_millis(700));
    fails_fast();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the backoff starts after the attempt"
    );
    up.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(900));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (r, took) = run_once();
        assert!(
            took < Duration::from_millis(250),
            "the query waited {took:?}"
        );
        if let Ok(rows) = r {
            assert_eq!(rows, ["Int(7)"]);
            break;
        }
        assert!(Instant::now() < deadline, "never recovered");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

/// An opener that panics is a failed attempt: the part is retried after the backoff, never
/// left "retrying now" until a restart.
#[test]
fn a_panicking_retry_is_retried() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fx = fixture(Kind::File).unwrap();
    let data = fx.config.server.data_dir.clone();
    let def = brainwire_virtual::hybrid::load(&data, "crm")
        .unwrap()
        .unwrap();
    let mapping = brainwire_virtual::catalog::load_one(&data, "lake").unwrap();
    let mappings = BTreeMap::from([("lake".to_string(), mapping.clone())]);
    let graphs = BTreeMap::from([("lake".to_string(), Err("down".to_string()))]);
    let (attached, _) = brainwire_virtual::hybrid::Attached::checked(&def, &mappings, graphs, None)
        .err()
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let opener: brainwire_virtual::hybrid::Opener = {
        let calls = Arc::clone(&calls);
        let options = crate::databases::duck_options(&fx.config, crate::databases::CLI_SPILL);
        Arc::new(move |name: &str| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("test: the source driver panics");
            }
            brainwire_virtual::graph::VirtualGraph::open(name, mapping.clone(), &options)
                .map_err(|e| e.to_string())
        })
    };
    let attached = Arc::new(attached.with_opener(opener));
    let db = fx.dbs().get("crm").unwrap();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let r = QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(attached.begin(None, true)))
            .run(q, &BTreeMap::new())
            .map(rows);
        if let Ok(rows) = r {
            assert_eq!(rows, ["Int(7)"]);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "never retried after a panic: {r:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn a_lake_down_at_start_recovers_on_a_later_query() {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    let lake = fx._dir.path().join("lake.duckdb");
    let away = fx._dir.path().join("lake.away");
    std::fs::rename(&lake, &away).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let p = BTreeMap::new();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    for _ in 0..2 {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, message }) => {
                assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
                assert!(message.contains("'lake'"), "{message}");
            }
            other => panic!("{other:?}"),
        }
    }
    std::fs::rename(&away, &lake).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert_eq!(until_answered(&fx, q), ["Int(7)"]);
}

/// A single-table aggregate over an attached warehouse label runs whole on the attached graph:
/// the aggregate reaches the warehouse, as on the graph served by itself.
#[test]
fn warehouse_single_table_aggregates_are_pushed_through_a_hybrid_graph() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture(kind) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        let p = BTreeMap::new();
        let q = "MATCH (p:Payment) RETURN count(p) AS n, sum(p.amount) AS s";
        let before = warehouse_statements(kind).len();
        let got = run(&fx, "crm", q, &p, None).unwrap();
        assert_eq!(got, run(&fx, "oracle", q, &p, None).unwrap());
        let statements = warehouse_statements(kind);
        let pushed = statements[before..].iter().any(|s| {
            let s = s.to_lowercase();
            s.contains("payments") && s.contains("count(") && s.contains("sum(")
        });
        assert!(
            pushed,
            "not pushed ({}): {:?}",
            kind == Kind::Redshift,
            &statements[before..]
        );
        // A restricted aggregate may be pushed only with the warehouse's exact ACL filter.
        let restricted = readers()[1].1.clone();
        let before = warehouse_statements(kind).len();
        let got = run(&fx, "crm", q, &p, restricted.clone()).unwrap();
        assert_eq!(got, run(&fx, "oracle", q, &p, restricted).unwrap());
        // Only this fixture's statements: the stand-ins are shared with tests running alongside.
        let schema = fx.schema.clone().unwrap();
        let unfiltered = warehouse_statements(kind)[before..].iter().any(|s| {
            let s = s.to_lowercase();
            s.contains(&schema)
                && s.contains("count(")
                && match kind {
                    Kind::Redshift => !s.contains("\"acl_allow\" ~ '\"alice\"'"),
                    Kind::Databricks => !s.contains("array_contains("),
                    _ => false,
                }
        });
        assert!(
            !unfiltered,
            "a restricted aggregate was pushed without its ACL"
        );
    }
}

/// One table-level ACL for every row of the lake's three labels: constants in the virtual
/// mapping, and the same values set on each stored node of the oracle.
fn constant_acl(fx: &mut Fx, allow: &[&str], deny: &[&str], cids: &[&str]) {
    let acl = serde_json::json!({
        "allow": {"const": allow},
        "deny": {"const": deny},
        "connector_ids": {"const": cids},
    });
    let data = fx.config.server.data_dir.clone();
    fx.dbs = None;
    let mut m = brainwire_virtual::catalog::load_one(&data, "lake").unwrap();
    for n in &mut m.nodes {
        n.acl = Some(serde_json::from_value(acl.clone()).unwrap());
    }
    brainwire_virtual::catalog::remove(&data, "lake").unwrap();
    brainwire_virtual::catalog::save(&data, "lake", &m).unwrap();
    let quoted = |l: &[&str]| {
        l.iter()
            .map(|s| format!("'{s}'"))
            .collect::<Vec<_>>()
            .join(",")
    };
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let oracle = dbs.get("oracle").unwrap();
        let ids = ORDERS
            .iter()
            .map(|o| ("Order", o.0))
            .chain(ITEMS.iter().map(|i| ("Item", i.0)))
            .chain(PAYMENTS.iter().map(|p| ("Payment", p.0)));
        for (label, id) in ids {
            run_stored(
                &oracle,
                &format!(
                    "CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:[{}], deny:[{}], connectorIds:[{}]}})",
                    quoted(allow),
                    quoted(deny),
                    quoted(cids)
                ),
            );
        }
    }
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
}

/// Readers of a table-level ACL: unrestricted, allowed, deny-all, denied, allow-all, and gated
/// by the connector (allowed, refused, and open with no principal of the table).
fn constant_acl_readers() -> Vec<(&'static str, Option<ReadVisibility>)> {
    let mut out = readers();
    let alice = out[1].1.clone().unwrap();
    let gated = |connectors: &[&str], open: &[&str], principals: &[&str]| ReadVisibility {
        principals: principals.iter().map(|s| s.to_string()).collect(),
        allowed_connectors: Some(connectors.iter().map(|s| s.to_string()).collect()),
        open_connectors: open.iter().map(|s| s.to_string()).collect(),
        ..alice.clone()
    };
    let denied = ReadVisibility {
        principals: vec!["mallory".into()],
        ..alice.clone()
    };
    let all = ReadVisibility {
        allow_all: true,
        ..alice.clone()
    };
    out.push(("denied", Some(denied)));
    out.push(("allow-all", Some(all)));
    out.push(("connector", Some(gated(&["i1"], &[], &["alice"]))));
    out.push(("other-connector", Some(gated(&["i2"], &[], &["alice"]))));
    out.push(("open-connector", Some(gated(&["i1"], &["i1"], &["nobody"]))));
    out
}

type AclCase<'a> = (&'a [&'a str], &'a [&'a str], &'a [&'a str]);

/// The table-level ACLs every backend is checked with: one naming principals, an unresolved
/// one (`[]`) open by its connector, and one with a deny. The warehouse tests take one case
/// each, so the slow Databricks mock runs them in parallel.
const ACL_CASES: [AclCase; 3] = [
    (&["alice", "connector:i1"], &[], &["i1"]),
    (&[], &[], &["i1"]),
    (&["alice", "mallory"], &["mallory"], &["i1"]),
];

/// A table-level (constant) ACL answers every reader exactly as the same values stored on
/// each node.
fn constant_acl_oracle(kind: Kind, cases: &[AclCase]) {
    for &(allow, deny, cids) in cases {
        let Some(mut fx) = fixture(kind) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        constant_acl(&mut fx, allow, deny, cids);
        let params = corpus_params();
        let mut diffs = vec![];
        let mut seen = 0;
        for (reader, visibility) in constant_acl_readers() {
            for q in CORPUS
                .iter()
                .chain(AGG_CORPUS)
                .chain(UNTYPED_CORPUS)
                .chain(TWO_HOP_CORPUS)
            {
                let want = run(&fx, "oracle", q, &params, visibility.clone())
                    .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
                let got = run(&fx, "crm", q, &params, visibility.clone())
                    .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
                seen += want.len();
                if got != want {
                    diffs.push(format!(
                        "{allow:?} {reader}: {q}\n  got  {got:?}\n  want {want:?}"
                    ));
                }
            }
        }
        assert!(seen > 0, "nothing came back: the comparison proves nothing");
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    }
}

#[test]
fn constant_acl_oracle_duckdb_file() {
    constant_acl_oracle(Kind::File, &ACL_CASES);
}

#[test]
fn warehouse_constant_acl_oracle_redshift_principals() {
    constant_acl_oracle(Kind::Redshift, &ACL_CASES[0..=0]);
}

#[test]
fn warehouse_constant_acl_oracle_redshift_unresolved() {
    constant_acl_oracle(Kind::Redshift, &ACL_CASES[1..=1]);
}

#[test]
fn warehouse_constant_acl_oracle_redshift_deny() {
    constant_acl_oracle(Kind::Redshift, &ACL_CASES[2..=2]);
}

#[test]
fn warehouse_constant_acl_oracle_databricks_principals() {
    constant_acl_oracle(Kind::Databricks, &ACL_CASES[0..=0]);
}

#[test]
fn warehouse_constant_acl_oracle_databricks_unresolved() {
    constant_acl_oracle(Kind::Databricks, &ACL_CASES[1..=1]);
}

#[test]
fn warehouse_constant_acl_oracle_databricks_deny() {
    constant_acl_oracle(Kind::Databricks, &ACL_CASES[2..=2]);
}

/// A table-level ACL is decided once per label: a reader who sees the table pushes its
/// aggregate as the service does (a count over more rows than the cap answers), and a reader
/// who does not gets the oracle's answer while no statement reads the table. A capped scan
/// answers a restricted reader without the cap or the table. Run alone by `warehouse_it.sh`
/// (the row cap is process-wide).
#[test]
fn capped_constant_acl_pushes_or_skips_the_scan() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(mut fx) = fixture_with(kind, |c| c.server.virtual_warehouse_max_rows = 5000)
        else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        more_orders(&fx, kind, 6000);
        constant_acl(&mut fx, &["alice"], &[], &["i1"]);
        let p = BTreeMap::new();
        let alice = readers()[1].1.clone();
        let mallory = constant_acl_readers()[3].1.clone();
        // Only this fixture's statements: the stand-ins are shared with tests running alongside.
        let schema = fx.schema.clone().unwrap();
        let orders_statements = |before: usize| -> Vec<String> {
            warehouse_statements(kind)[before..]
                .iter()
                .filter(|s| s.contains(&schema) && s.contains("orders"))
                .cloned()
                .collect()
        };
        let count = "MATCH (o:Order) RETURN count(o) AS n";
        for v in [None, alice.clone()] {
            let before = warehouse_statements(kind).len();
            assert_eq!(
                run(&fx, "crm", count, &p, v.clone()).unwrap(),
                ["Int(6009)"]
            );
            let pushed = orders_statements(before)
                .iter()
                .any(|s| s.to_lowercase().contains("count("));
            assert!(pushed, "{v:?}: the count was not pushed");
        }
        let before = warehouse_statements(kind).len();
        for q in [
            count,
            "MATCH (o:Order) RETURN o.amount AS a",
            "MATCH (o:Order {entity_id:'o1'}) RETURN o",
            "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(*) AS n",
        ] {
            let got = run(&fx, "crm", q, &p, mallory.clone()).unwrap();
            assert_eq!(
                got,
                run(&fx, "oracle", q, &p, mallory.clone()).unwrap(),
                "{q}"
            );
        }
        assert_eq!(orders_statements(before), Vec::<String>::new());
        // Over the cap: the detail for the service, a generic answer for a restricted reader.
        let wide = "MATCH (o:Order) RETURN o.amount AS a";
        let detail = run(&fx, "crm", wide, &p, None).unwrap_err().to_string();
        assert!(
            detail.contains("virtual_warehouse_max_rows (5000)"),
            "{detail}"
        );
        let generic = run(&fx, "crm", wide, &p, alice).unwrap_err();
        let text = generic.to_string();
        assert!(text.contains("result too large"), "{text}");
        assert!(!text.contains("5000") && !text.contains("orders"), "{text}");
        assert!(
            matches!(&generic, ExecError::External { code, .. }
                if *code == "Neo.ClientError.Statement.ArgumentError"),
            "{generic:?}"
        );
    }
}

/// `MATCH (n) ... LIMIT` over an attached warehouse table larger than the row cap answers: the
/// LIMIT reaches each table's scan, one branch per label. Run alone by `warehouse_it.sh` (the
/// row cap is process-wide).
#[test]
fn capped_untyped_limit_on_a_warehouse_answers() {
    capped_limit(&[
        "MATCH (n) RETURN n LIMIT 300",
        "MATCH (n) WITH n LIMIT 300 RETURN count(*) AS c",
    ]);
}

/// The platform's explorer query over a warehouse table larger than the row cap: its label
/// test is decided per branch, so the LIMIT still reaches each table's scan. Run alone by
/// `warehouse_it.sh` (the row cap is process-wide).
#[test]
fn capped_platform_limit_on_a_warehouse_answers() {
    capped_limit(&[
        "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL RETURN n LIMIT 300",
        "MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS NULL WITH n LIMIT 300 RETURN count(*) AS c",
        // A string equality stays local on a warehouse (its collation may match more rows).
        "MATCH (n) WHERE n:Order AND n.amount > 100 RETURN n LIMIT 300",
    ]);
}

/// Adds `n` orders without an ACL to a warehouse fixture's orders table.
fn more_orders(fx: &Fx, kind: Kind, n: usize) {
    let schema = fx.schema.clone().unwrap();
    let var = |k: &str| std::env::var(k).unwrap();
    if kind == Kind::Redshift {
        sh(
            std::process::Command::new("docker").args([
                "exec",
                "-i",
                &var("WH_PG_CONTAINER"),
                "psql",
                "-q",
                "-U",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
            ]),
            &format!(
                "INSERT INTO {schema}.orders SELECT 'ox' || i, 'x' || i, 'ok', i, NULL \
                 FROM generate_series(1, {n}) i;"
            ),
        );
    } else {
        let body = serde_json::json!({
            "table": format!("{schema}.orders"),
            "sql": format!("INSERT INTO {{t}} SELECT 'ox' || i, 'x' || i, 'ok', i, NULL FROM range(1, {}) r(i)", n + 1),
        })
        .to_string();
        let url = format!("http://{}/mock/commit", var("WH_DATABRICKS_HOST"));
        sh(
            std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
            &body,
        );
    }
}

/// Runs `queries` (each returns 300 rows, or one `count` of 300) on each warehouse with a row
/// cap of 5000 and 6000 more orders: they answer only when the LIMIT reaches the scan.
fn capped_limit(queries: &[&str]) {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture_with(kind, |c| c.server.virtual_warehouse_max_rows = 5000) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        more_orders(&fx, kind, 6000);
        let p = BTreeMap::new();
        for q in queries {
            let got = run(&fx, "crm", q, &p, None)
                .unwrap_or_else(|e| panic!("{} {q}: {e}", kind == Kind::Redshift));
            let n = if q.contains("count") {
                assert_eq!(got, ["Int(300)"], "{q}");
                300
            } else {
                got.len()
            };
            assert_eq!(n, 300, "{q}");
        }
    }
}

#[test]
fn a_deadline_interrupts_a_running_fragment() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let limits = ExecutionLimits {
        timeout: Some(Duration::from_millis(300)),
        ..ExecutionLimits::default()
    };
    let mut t = hybrid_txn(&fx, &db, None, limits);
    // A fragment joining the order table with itself many times over: slow in DuckDB.
    let slow = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), (a:Order), (b:Order), (d:Order), (e:Order), (f:Order), (g:Order), (h:Order), (k:Order) \
                WHERE a.status = 'late' RETURN count(*)";
    let started = Instant::now();
    let e = t.run(slow, &BTreeMap::new()).unwrap_err();
    assert!(matches!(e, ExecError::TimedOut), "{e:?}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_transaction_reads_one_snapshot_on_both_sides() {
    let Some(fx) = fixture(Kind::Lake) else {
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(7)"]);
    // A lake commit and a stored commit after the first read.
    fx.lake_writer
        .as_ref()
        .unwrap()
        .execute_batch("INSERT INTO lk.orders VALUES ('o10', 'c6', 'ok', 1, ['alice']), ('o11', 'c1', 'ok', 1, ['alice']);")
        .unwrap();
    run_stored(&db, "CREATE (:Customer {entity_id:'c6'})");
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(7)"]);
    drop(t);
    let mut fresh = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(fresh.run(q, &p).map(rows).unwrap(), ["Int(9)"]);
}

/// The plan a restricted reader is shown stays the same when others write what it may not read.
#[test]
fn a_plan_does_not_tell_a_restricted_reader_of_a_write() {
    let Some(fx) = fixture(Kind::Lake) else {
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let alice = ReadVisibility {
        principals: vec!["alice".into()],
        ..Default::default()
    };
    let q = "EXPLAIN MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o";
    let plans =
        |who: Option<&ReadVisibility>| run(&fx, "crm", q, &BTreeMap::new(), who.cloned()).unwrap();
    let (shown, whole) = (plans(Some(&alice)), plans(None));
    let writer = fx.lake_writer.as_ref().unwrap();
    writer
        .execute_batch("INSERT INTO lk.orders VALUES ('o10', 'c1', 'ok', 1, ['bob']);")
        .unwrap();
    assert_eq!(plans(Some(&alice)), shown);
    assert_ne!(plans(None), whole);
}

fn not_supported(r: Result<Vec<String>, ExecError>, needle: &str) {
    match r {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.ClientError.Statement.NotSupported", "{message}");
            assert!(message.contains(needle), "{message}");
        }
        other => panic!("expected NotSupported ({needle}), got {other:?}"),
    }
}

#[test]
fn pattern_predicates_with_a_virtual_part_are_refused_and_delete_nothing() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer) WHERE (c)<-[:PLACED_BY]-(:Order) RETURN c.entity_id AS c",
        "MATCH (c:Customer) WHERE exists((c)<-[:PLACED_BY]-(:Order {status:'late'})) RETURN c.entity_id AS c",
        "MATCH (o:Order) WHERE (o)-[:CONTAINS]->(:Item) RETURN o.entity_id AS o",
        "MATCH (c:Customer) RETURN c.entity_id AS c, exists((c)<-[:PLACED_BY]-()) AS e",
        "MATCH (c:Customer) WITH c ORDER BY exists((c)<-[:PLACED_BY]-()) RETURN c.entity_id AS c",
        "MATCH (c:Customer) WHERE (c)--() RETURN count(c) AS n",
        "MATCH (c:Customer) WHERE NOT (c)<-[:PLACED_BY]-(:Order) SET c.flag = true RETURN count(*) AS n",
        "MATCH (c:Customer) WHERE NOT (c)<-[:PLACED_BY]-(:Order) DETACH DELETE c RETURN count(*) AS n",
        "MATCH (c:Customer) SET c.flag = exists((c)<-[:PLACED_BY]-()) RETURN count(*) AS n",
    ] {
        not_supported(run(&fx, "crm", q, &p, None), "pattern predicates");
    }
    let count = "MATCH (c:Customer) WHERE c.flag IS NULL RETURN count(c) AS n";
    assert_eq!(run(&fx, "crm", count, &p, None).unwrap(), ["Int(5)"]);
    // Over stored parts only, pattern predicates still work, also beside a virtual MATCH.
    for q in [
        "MATCH (c:Customer) WHERE (c)-[:KNOWS]->(:Customer) RETURN c.entity_id AS c ORDER BY c",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE NOT (c)<-[:KNOWS]-(:Customer) RETURN o.entity_id AS o ORDER BY o",
    ] {
        for (reader, v) in readers() {
            let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
            assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}: {q}");
        }
    }
}

/// A subquery, a pattern comprehension and a shortest path read the stored graph only: over a
/// virtual part they are refused, never answered without it.
#[test]
fn subqueries_with_a_virtual_part_are_refused_and_stored_ones_match_the_oracle() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer) WHERE EXISTS { (c)<-[:PLACED_BY]-(:Order) } RETURN c.entity_id AS c",
        "MATCH (c:Customer) RETURN COUNT { (c)<-[:PLACED_BY]-(:Order) } AS n",
        "MATCH (c:Customer) RETURN COUNT { (c)--() } AS n",
        "MATCH (c:Customer) RETURN COUNT { MATCH (o:Order) RETURN o } AS n",
        "MATCH (c:Customer) RETURN [(c)<-[:PLACED_BY]-(o) | o.status] AS l",
        "MATCH (c:Customer) RETURN [(c)-[:KNOWS]->(d) | EXISTS { (d)<-[:PLACED_BY]-() }] AS l",
        "MATCH (c:Customer) CALL { WITH c MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n } RETURN n",
        "MATCH (c:Customer) CALL { MATCH (n) RETURN count(n) AS n } RETURN n",
        "CALL { CALL { MATCH (o:Order) RETURN o.status AS s } RETURN s } RETURN s",
        "MATCH (a:Customer {entity_id:'c1'}), (b:Customer {entity_id:'c2'}) RETURN shortestPath((a)-[*]-(b)) AS p",
        "MATCH p = shortestPath((a:Customer)-[:KNOWS|PLACED_BY*]-(b:Customer)) RETURN length(p) AS n",
        "MATCH p = shortestPath((a:Order)-[*]-(b:Customer)) RETURN length(p) AS n",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE EXISTS { (c)-[:KNOWS]->(:Customer) } RETURN o.entity_id AS o",
    ] {
        not_supported(run(&fx, "crm", q, &p, None), "virtual");
    }
    for q in [
        "MATCH (c:Customer) WHERE EXISTS { (c)-[:KNOWS]->(:Customer) } RETURN c.entity_id AS c ORDER BY c",
        "MATCH (c:Customer) RETURN c.entity_id AS c, COUNT { (c)-[:KNOWS]-(:Customer) } AS n ORDER BY c",
        "MATCH (c:Customer) CALL { WITH c MATCH (c)-[:KNOWS]->(d:Customer) RETURN d.name AS d } RETURN c.name AS c, d ORDER BY c, d",
        "MATCH (a:Customer {entity_id:'c1'}), (b:Customer {entity_id:'c2'}) RETURN length(shortestPath((a)-[:KNOWS*]-(b))) AS n",
        // Before and after a virtual MATCH; the subquery reads properties of its rows.
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH c, o WHERE EXISTS { (c)-[:KNOWS]->(:Customer) } RETURN o.entity_id AS o ORDER BY o",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o, COUNT { MATCH (d:Customer) WHERE d.entity_id = c.entity_id AND o.amount > 20 RETURN d } AS n ORDER BY o",
        "MATCH (o:Order) CALL { WITH o MATCH (c:Customer) WHERE c.entity_id = 'c1' RETURN o.status + c.name AS s } RETURN s, count(*) AS n ORDER BY s",
    ] {
        for (reader, v) in readers() {
            let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
            assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}: {q}");
        }
    }
}

/// A degree and a graph algorithm read stored relationships only: where a virtual one could
/// be missing they are refused, never answered short.
#[test]
fn degrees_and_algorithms_that_would_miss_a_virtual_part_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::from([("t".to_string(), Value::Str("KNOWS".into()))]);
    for q in [
        "MATCH (c:Customer) RETURN inDegree(c) AS n",
        "MATCH (c:Customer) RETURN inDegree(c, 'PLACED_BY') AS n",
        "MATCH (c:Customer) RETURN inDegree(c, 'KNOWS', 'PLACED_BY') AS n",
        "MATCH (c:Customer) WHERE 1 + outDegree(c) > 0 RETURN c.name AS n",
        "MATCH (c:Customer) RETURN outDegree(c, $t) AS n",
        "MATCH (o:Order) RETURN outDegree(o) AS n",
        "CALL algo.WCC() YIELD node RETURN count(node) AS n",
        "MATCH (c:Customer) CALL algo.BFS(c, 2, null) YIELD nodes RETURN size(nodes) AS n",
    ] {
        not_supported(run(&fx, "crm", q, &p, None), "stored");
    }
    let q = "MATCH (c:Customer) RETURN c.entity_id AS c, inDegree(c, 'KNOWS') AS i, outDegree(c, 'KNOWS') AS o ORDER BY c";
    for (reader, v) in readers() {
        let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
        assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}: {q}");
    }
}

/// Reopens the fixture's server state after `damage` changed the data directory, and checks
/// that the attachment is kept in a failed state: stored-only queries run, queries reading
/// the attached graph fail with DatabaseUnavailable (never match nothing).
fn reopen_failed(damage: impl FnOnce(&Path)) {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    damage(&fx.config.server.data_dir);
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    assert!(
        fx.dbs().hybrid("crm").is_some(),
        "the attachment disappeared"
    );
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer) RETURN count(c) AS n",
        "MATCH (c:Customer)-[:KNOWS]->(d:Customer) RETURN count(d) AS n",
    ] {
        run(&fx, "crm", q, &p, None).unwrap();
    }
    for q in [
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        // A bind join with no keys still names the attached graph.
        "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        "MATCH (o:Order) RETURN count(o) AS n",
        // Untyped patterns could reach the attached graph: they fail closed too.
        "MATCH (n) RETURN count(n) AS n",
        "MATCH (c:Customer)-[r]-(x) RETURN count(*) AS n",
        "MATCH (a)-[r]->(b) RETURN type(r) AS t, count(*) AS n",
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[r]-(x) RETURN count(x) AS n",
        // Two hops through links, typed and untyped.
        "MATCH (o1:Order)-[:PLACED_BY]->(c)<-[:PLACED_BY]-(o2:Order) RETURN count(*) AS n",
        "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[]-(m)-[r2]-(n) RETURN count(*) AS n",
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, .. }) => {
                assert_eq!(
                    code, "Neo.TransientError.General.DatabaseUnavailable",
                    "{q}"
                )
            }
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn an_invalid_virtual_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        let dir = brainwire_virtual::catalog::definitions_dir(data);
        std::fs::write(dir.join("lake.json"), b"{ not json").unwrap();
    });
}

#[test]
fn a_removed_virtual_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        brainwire_virtual::catalog::remove(data, "lake").unwrap();
    });
}

#[test]
fn an_unreadable_hybrid_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        let dir = brainwire_virtual::hybrid::definitions_dir(data);
        std::fs::write(dir.join("crm.json"), b"{ not json").unwrap();
    });
}

#[test]
fn an_entity_id_anchor_in_where_plans_a_bind_join() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::from([("k".to_string(), Value::Str("c1".into()))]);
    for q in [
        "EXPLAIN MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.entity_id = $k AND o.status = 'late' RETURN o",
        "EXPLAIN MATCH (c:Customer {entity_id: $k})<-[:PLACED_BY]-(o:Order) WHERE o.status = 'late' RETURN o",
    ] {
        let text = run(&fx, "crm", q, &p, None).unwrap().join("\n");
        assert!(text.contains("EntityEq") && text.contains("BindJoin"), "{q}\n{text}");
        assert!(!text.contains("VirtualAnchor"), "{q}\n{text}");
    }
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.entity_id = $k AND o.status = 'late' RETURN o.entity_id AS o";
    for (reader, v) in readers() {
        let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
        assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}");
    }
}

/// The session's cancellation flag (set by the server when it gives up on a RUN) interrupts a
/// running fragment, and a query run whole on the attached graph (rule 5).
#[test]
fn a_cancellation_interrupts_a_running_fragment_and_a_whole_query() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let many = (0..12)
        .map(|i| format!("(x{i}:Order)"))
        .collect::<Vec<_>>()
        .join(", ");
    for q in [
        // A virtual anchor (pushed filter), then the stored probe.
        format!("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), {many} WHERE x0.status = 'late' RETURN count(*)"),
        // Rule 5: the whole query on the attached graph.
        format!("MATCH {many} RETURN count(*)"),
    ] {
        let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancel);
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            flag.store(true, Ordering::Release);
        });
        let started = Instant::now();
        let result = t.run_lazy_leased_with_access(
            &q,
            &BTreeMap::new(),
            brainwire_cypher::QueryAccess::UNRESTRICTED,
            &mut |_| true,
            cancel,
            &mut |_, _, _| true,
        );
        setter.join().unwrap();
        // A whole query streams (rule 5): the flag ends it as RESET ends any streamed RUN, quietly
        // (the session discards it); the materialized one fails with the deadline's error.
        if q.contains("Customer") {
            assert!(matches!(result, Err(ExecError::TimedOut)), "{q}: {result:?}");
        } else {
            assert!(
                matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
                "{q}: {result:?}"
            );
        }
        assert!(started.elapsed() < Duration::from_secs(5), "{q}: {:?}", started.elapsed());
    }
}

/// The review's probes: every query either returns the oracle's rows (as a multiset) for all
/// three readers, or is refused with NotSupported. Never different rows.
const PROBES: &[&str] = &[
    // paths through an island are refused; if they ever run, they must equal the oracle
    "MATCH p = (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN [n IN nodes(p) | n.status] AS s",
    "MATCH p = (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN p",
    "MATCH (o:Order {status:'late'}) WITH o AS x MATCH (x:Order) RETURN count(x) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(:Order) RETURN c.entity_id AS c, count(*) AS n ORDER BY c",
    "MATCH (:Customer)<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order)-[:CONTAINS]->(:Item) RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer {entity_id:'c1'}) OPTIONAL MATCH (o:Order {status:'nope'}) RETURN c.entity_id AS c, o AS o",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS x UNION MATCH (c:Customer {entity_id:'c2'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS x",
    "MATCH (o:Order {status:'late'})-[:PLACED_BY]->(c:Customer) MATCH (c)<-[:PLACED_BY]-(o2:Order) RETURN o.entity_id AS a, o2.entity_id AS b ORDER BY a, b",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH o LIMIT 3 RETURN count(*) AS n",
    "MATCH (o:Order) WHERE o.status <> 'Exists(' RETURN count(o) AS n",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) WHERE o.amount > 25 RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (x:Order:Customer) RETURN count(x) AS n",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status='late' WITH c LIMIT 2 RETURN count(*) AS n",
    "MATCH (o:Order)-[r:PLACED_BY]->(c:Customer) RETURN o.entity_id AS o, startNode(r) = o AS s, endNode(r) = c AS e ORDER BY o",
    "MATCH (o:Order) OPTIONAL MATCH (o)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, i.sku AS s ORDER BY o, s",
    "MATCH (o:Order) OPTIONAL MATCH (o)-[:PLACED_BY]->(c:Customer) RETURN o.entity_id AS o, c.entity_id AS c ORDER BY o",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) WITH collect(o) AS os UNWIND os AS x RETURN x.status AS s ORDER BY s",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status = 'late' OR c.segment = 'smb' RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' AND c.segment = 'retail' RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer) WITH c MATCH (o:Order {status:'late'})-[:PLACED_BY]->(c) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (c:Customer) MATCH (o:Order {status:'late'}) RETURN count(*) AS n",
    "UNWIND [1,2,3] AS k MATCH (o:Order {status:'late'})-[:PLACED_BY]->(c:Customer) RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount = '10' RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status IN [] RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount IS NULL RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE NOT o.amount > 15 RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status STARTS WITH 'la' RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(DISTINCT o) AS n, collect(DISTINCT o.status) AS st ORDER BY c",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.entity_id = 'o1' RETURN o.entity_id AS o",
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order) WHERE r.order_id = 'o1' RETURN o.entity_id AS o",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.order_id AS a, id(o) = id(o) AS same ORDER BY a",
    "MATCH (o:Order) WITH o MATCH (c:Customer {entity_id:'c1'}) RETURN count(*) AS n",
    "MATCH (c:Customer) WHERE c.entity_id IN ['c1','c2'] MATCH (o:Order {status:'late'}) WHERE o.amount < 40 RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.entity_id = 'c1' AND o.status = 'late' RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) WITH c, o LIMIT 100 RETURN count(*) AS n",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o) RETURN o.entity_id AS o ORDER BY o",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount STARTS WITH '1' RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status > 5 RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status IN [1, 'late'] RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount IN ['10', 20] RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount = 10.0 RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status = null RETURN count(*) AS n",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o:Customer RETURN count(*) AS n",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.amount > 0 RETURN c.entity_id AS c, count(*) AS n ORDER BY c",
    "MATCH (c:Customer)-[:KNOWS]->(d:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, d.entity_id AS d, o.entity_id AS o ORDER BY c, d, o",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:KNOWS]-(k:Customer) WHERE o.status = 'late' RETURN o.entity_id AS o, k.entity_id AS k ORDER BY o, k",
];

fn sorted(r: Result<Vec<String>, ExecError>) -> Result<Vec<String>, ExecError> {
    r.map(|mut v| {
        v.sort();
        v
    })
}

#[test]
fn review_probes_match_the_oracle_or_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    let mut refused = vec![];
    for q in PROBES {
        for (reader, v) in readers() {
            let want = sorted(run(&fx, "oracle", q, &p, v.clone()))
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            match sorted(run(&fx, "crm", q, &p, v)) {
                Ok(got) => assert_eq!(got, want, "{reader}: {q}"),
                Err(ExecError::External {
                    code: "Neo.ClientError.Statement.NotSupported",
                    message,
                }) => refused.push(format!("{q}: {message}")),
                Err(e) => panic!("{reader}: {q}: {e}"),
            }
        }
    }
    eprintln!("refused:\n{}", refused.join("\n"));
    // Refusals are the documented limits, not most of the probes.
    assert!(refused.len() <= 4 * 3, "{refused:#?}");
}

#[test]
fn more_than_64_keys_for_a_restricted_reader_match_the_oracle() {
    let fx = fixture(Kind::File).unwrap();
    let acls: Vec<String> = (1..=200)
        .filter(|i| i % 2 == 0)
        .map(|i| format!("{{label:'Customer', entityId:'x{i}', allow:['alice']}}"))
        .collect();
    for g in ["crm", "oracle"] {
        let db = fx.dbs().get(g).unwrap();
        run_stored(
            &db,
            "UNWIND range(1, 200) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
        );
        run_stored(&db, &format!("CALL db.setNodeAcls([{}])", acls.join(",")));
    }
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n ORDER BY c",
        "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN count(c) AS n, count(o) AS m",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH o LIMIT 3 RETURN count(*) AS n",
    ] {
        for (reader, v) in readers() {
            let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
            assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}: {q}");
        }
    }
}

/// The design pins the source the first time a query of the transaction reads it: a lake
/// commit before that is visible, one after it is not (until the next transaction).
#[test]
fn the_source_is_pinned_at_the_first_virtual_read() {
    let Some(fx) = fixture(Kind::Lake) else {
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let writer = fx.lake_writer.as_ref().unwrap();
    let q = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    // A stored-only RUN pins nothing.
    t.run("MATCH (c:Customer) RETURN count(c)", &p).unwrap();
    writer
        .execute_batch("INSERT INTO lk.orders VALUES ('o20', 'c1', 'ok', 1, ['alice']);")
        .unwrap();
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(3)"]);
    writer
        .execute_batch("INSERT INTO lk.orders VALUES ('o21', 'c1', 'ok', 1, ['alice']);")
        .unwrap();
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(3)"]);
    drop(t);
    let mut fresh = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(fresh.run(q, &p).map(rows).unwrap(), ["Int(4)"]);
}

/// Through the server's BEGIN wiring (`engine.rs`): the attached graph needs its own grant.
mod bolt {
    use super::super::DbEngine;
    use super::*;
    use brainwire_bolt::auth::{AccessContext, GraphAccess, Principal};
    use brainwire_bolt::packstream::PackValue;
    use brainwire_bolt::session::QueryEngine;

    fn reader(
        graphs: &[(&str, GraphAccess)],
        node_visibility: Option<ReadVisibility>,
    ) -> AccessContext {
        AccessContext::Authenticated(Principal {
            id: "synthetic-reader".into(),
            graphs: graphs.iter().map(|(g, a)| (g.to_string(), *a)).collect(),
            instance_admin: false,
            node_visibility,
            visibility_delegate: false,
        })
    }

    #[test]
    fn a_reader_without_the_attached_grant_is_refused() {
        let fx = fixture(Kind::File).unwrap();
        let mut engine = DbEngine::new_protected(Arc::clone(fx.dbs()), "crm".into()).unwrap();
        let empty = PackValue::Map(vec![]);
        engine
            .set_access(reader(&[("crm", GraphAccess::Write)], None))
            .unwrap();
        for q in [
            "MATCH (c:Customer) RETURN count(c) AS n",
            "MATCH (c:Customer)-[:KNOWS]->(d:Customer) RETURN count(d) AS n",
        ] {
            engine.begin(None).unwrap();
            engine.run(None, q, &empty).unwrap();
            engine.abort().unwrap();
        }
        for q in [
            "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
            "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
            "MATCH (o:Order) RETURN count(o) AS n",
            "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c",
            "EXPLAIN MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o)",
            "CREATE (:Order {entity_id:'zz'})",
        ] {
            engine.begin(None).unwrap();
            let error = engine
                .run(None, q, &empty)
                .err()
                .unwrap_or_else(|| panic!("{q}"));
            assert_eq!(
                error.code, "Neo.ClientError.Security.Forbidden",
                "{q}: {}",
                error.message
            );
            assert!(!error.message.contains("lake"), "{q}: {}", error.message);
            engine.abort().unwrap();
        }
        // With the grant, the same reader reads both sides; a static node policy applies to both.
        let alice = readers()[1].1.clone();
        for (visibility, want) in [(None, "7"), (alice, "4")] {
            engine
                .set_access(reader(
                    &[("crm", GraphAccess::Read), ("lake", GraphAccess::Read)],
                    visibility,
                ))
                .unwrap();
            engine.begin(None).unwrap();
            let result = engine
                .run(
                    None,
                    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
                    &empty,
                )
                .unwrap();
            assert_eq!(format!("{:?}", result.rows), format!("[[Int({want})]]"));
            engine.abort().unwrap();
        }
    }

    /// M2: hybrid results stream by PULL, so RUN answers before its fragment ends, and a RESET
    /// ends a running fragment and gives the session back: one still computing its first row
    /// (a cross join DuckDB cannot finish), and one paused on its consumer after a PULL.
    #[test]
    fn reset_interrupts_a_running_fragment_over_bolt() {
        use brainwire_bolt::message::{Request, Response};
        use brainwire_bolt::session::{AuthMode, Session};
        let fx = fixture(Kind::File).unwrap();
        let engine = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
        let mut session = Session::new(engine, AuthMode::AllowAll);
        let empty = || PackValue::Map(vec![]);
        session.handle(Request::Hello { extra: empty() });
        session.handle(Request::Logon { auth: empty() });
        let cross = |n: usize| {
            (0..n)
                .map(|i| format!("(x{i}:Order)"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        for (orders, pull) in [(12, false), (4, true)] {
            let started = Instant::now();
            let reply = session.handle(Request::Run {
                query: format!(
                    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), {} RETURN o.entity_id AS o, x0.status AS s",
                    cross(orders)
                ),
                params: empty(),
                extra: empty(),
            });
            assert!(matches!(reply[0], Response::Success(_)), "{reply:?}");
            drop(reply);
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "RUN waited for the fragment"
            );
            if pull {
                let reply = session.handle(Request::Pull {
                    extra: PackValue::Map(vec![("n".into(), PackValue::Int(10))]),
                });
                let records = reply
                    .iter()
                    .filter(|r| matches!(r, Response::Record(_)))
                    .count();
                assert_eq!(records, 10, "{reply:?}");
                drop(reply);
            } else {
                // Let DuckDB start on the fragment.
                std::thread::sleep(Duration::from_millis(300));
            }
            let reset = Instant::now();
            let reply = session.handle(Request::Reset);
            assert!(matches!(reply[0], Response::Success(_)), "{reply:?}");
            drop(reply);
            assert!(
                reset.elapsed() < Duration::from_secs(5),
                "{:?}",
                reset.elapsed()
            );
        }
        // The session (and its attachment) serves the next query.
        session.handle(Request::Run {
            query:
                "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n"
                    .into(),
            params: empty(),
            extra: empty(),
        });
        let reply = session.handle(Request::Pull { extra: empty() });
        assert_eq!(
            reply[0],
            Response::Record(vec![PackValue::Int(2)]),
            "{reply:?}"
        );
    }

    fn session(fx: &Fx) -> brainwire_bolt::session::Session<DbEngine> {
        use brainwire_bolt::message::Request;
        use brainwire_bolt::session::{AuthMode, Session};
        let engine = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
        let mut session = Session::new(engine, AuthMode::AllowAll);
        session.handle(Request::Hello {
            extra: PackValue::Map(vec![]),
        });
        session.handle(Request::Logon {
            auth: PackValue::Map(vec![]),
        });
        session
    }

    /// Time the client spends between PULLs does not count against the query timeout: a
    /// paged hybrid RUN paused past it (its fragment waiting on the full page queue) resumes
    /// and finishes, as a stored one does.
    ///
    /// The time it does use counts, and a busy machine makes it use more: the timeout is a
    /// multiple of what the same RUN just took, and the pause is longer than the timeout.
    #[test]
    fn a_paused_paged_run_outlives_the_query_timeout() {
        let mut fx = fixture(Kind::File).unwrap();
        let took = paged_run(&mut fx, Duration::from_secs(600), Duration::ZERO);
        let timeout = (took * 5).max(Duration::from_secs(2));
        paged_run(&mut fx, timeout, timeout + Duration::from_secs(1));
    }

    /// Reads a hybrid RUN by pages under `timeout`, with a `pause` after the first rows. Returns
    /// how long it all took.
    fn paged_run(fx: &mut Fx, timeout: Duration, pause: Duration) -> Duration {
        use brainwire_bolt::message::{Request, Response};
        fx.dbs = None;
        fx.config.server.query_timeout_ms = timeout.as_millis() as u64;
        fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
        let mut session = session(fx);
        let started = Instant::now();
        // Seven linked orders times 9^3 orders: 5,103 rows, more than the two queued pages.
        let reply = session.handle(Request::Run {
            query: "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), (x:Order), (y:Order), (z:Order) \
                    RETURN o.entity_id AS o, x.status AS s, y.amount AS a, z.entity_id AS z"
                .into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        });
        assert!(matches!(reply[0], Response::Success(_)), "{reply:?}");
        drop(reply);
        let mut n = 0;
        for size in std::iter::once(10).chain(std::iter::repeat(1000)) {
            let reply = session.handle(Request::Pull {
                extra: PackValue::Map(vec![("n".into(), PackValue::Int(size))]),
            });
            let records = reply.iter().filter(|r| matches!(r, Response::Record(_)));
            n += records.count();
            let Some(Response::Success(meta)) = reply.last() else {
                panic!("after {n} rows: {:?}", reply.last());
            };
            let more = ("has_more".to_string(), PackValue::Bool(true));
            if !meta.contains(&more) {
                break;
            }
            drop(reply);
            if size == 10 {
                std::thread::sleep(pause);
            }
        }
        assert_eq!(n, 7 * 9usize.pow(3));
        started.elapsed()
    }

    /// A query that reads only the attached graph runs whole, as on a plain virtual graph, and
    /// pages the same way: RUN answers before the statement ends and a RESET stops it, while
    /// DuckDB still computes its first row and while it waits on its consumer after a PULL.
    #[test]
    fn reset_interrupts_an_all_virtual_run_over_bolt() {
        use brainwire_bolt::message::{Request, Response};
        let fx = fixture(Kind::File).unwrap();
        let mut session = session(&fx);
        let cross = |n: usize| {
            (0..n)
                .map(|i| format!("(x{i}:Order)"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        for (orders, pull) in [(12, false), (6, true)] {
            let started = Instant::now();
            let reply = session.handle(Request::Run {
                query: format!(
                    "MATCH {} RETURN x0.entity_id AS o, x1.status AS s",
                    cross(orders)
                ),
                params: PackValue::Map(vec![]),
                extra: PackValue::Map(vec![]),
            });
            assert!(matches!(reply[0], Response::Success(_)), "{reply:?}");
            drop(reply);
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "RUN waited for the statement"
            );
            if pull {
                let reply = session.handle(Request::Pull {
                    extra: PackValue::Map(vec![("n".into(), PackValue::Int(10))]),
                });
                let records = reply
                    .iter()
                    .filter(|r| matches!(r, Response::Record(_)))
                    .count();
                assert_eq!(records, 10, "{reply:?}");
                drop(reply);
            } else {
                std::thread::sleep(Duration::from_millis(300));
            }
            let reset = Instant::now();
            let reply = session.handle(Request::Reset);
            assert!(matches!(reply[0], Response::Success(_)), "{reply:?}");
            drop(reply);
            assert!(
                reset.elapsed() < Duration::from_secs(5),
                "{:?}",
                reset.elapsed()
            );
        }
        session.handle(Request::Run {
            query: "MATCH (o:Order {status:'ok'}) RETURN count(o) AS n".into(),
            params: PackValue::Map(vec![]),
            extra: PackValue::Map(vec![]),
        });
        let reply = session.handle(Request::Pull {
            extra: PackValue::Map(vec![]),
        });
        assert_eq!(
            reply[0],
            Response::Record(vec![PackValue::Int(4)]),
            "{reply:?}"
        );
    }
}

/// A stored label or type added after attach with an attached name: the attachment loads
/// failed and names the clash, never letting either side win silently.
#[test]
fn a_name_added_to_the_stored_catalog_after_attach_fails_the_attachment() {
    let mut fx = fixture(Kind::File).unwrap();
    let crm = fx.dbs().get("crm").unwrap();
    let added: brainwire_core::schema::GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Item","properties":[]}],
            "edges":[{"type":"CONTAINS","from":{"label":"Customer"},"to":{"label":"Customer"}}]}"#,
    )
    .unwrap();
    crm.apply_ontology(&added).unwrap();
    drop(crm);
    fx.dbs = None;
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let p = BTreeMap::new();
    run(
        &fx,
        "crm",
        "MATCH (c:Customer) RETURN count(c) AS n",
        &p,
        None,
    )
    .unwrap();
    for q in [
        "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN count(*) AS n",
        "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order)-[:CONTAINS]->(i) RETURN count(*) AS n",
        "MATCH (i:Item) RETURN count(i) AS n",
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, message }) => {
                assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable", "{q}");
                assert!(message.contains("Item") || message.contains("CONTAINS"), "{message}");
                assert!(!message.contains(&fx.config.server.data_dir.display().to_string()), "{message}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn an_online_catalog_change_cannot_take_an_attached_name() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for q in [
        "CALL db.createLabel('Order')",
        "CALL db.createRelationshipType('CONTAINS', 'Customer', 'Customer')",
        "CALL db.createRelationshipType('PLACED_BY', 'Customer', 'Customer')",
    ] {
        not_supported(run(&fx, "crm", q, &p, None), "attached");
    }
    run(&fx, "crm", "CALL db.createLabel('Region')", &p, None).unwrap();
}

#[test]
fn a_definition_attaching_nothing_is_failed_not_dropped() {
    reopen_failed(|data| {
        let dir = brainwire_virtual::hybrid::definitions_dir(data);
        std::fs::write(dir.join("crm.json"), br#"{"version":"1","attach":[]}"#).unwrap();
    });
}

/// The offline `brainwire cypher` runs on the bare store: on a graph with an attachment it
/// refuses queries naming a label or type the stored catalog lacks, instead of answering 0.
#[test]
fn offline_cypher_refuses_attached_names() {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    let crm = fx.config.server.data_dir.join("crm");
    for q in [
        "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        "MATCH (o:Order) RETURN count(o) AS n",
        "MATCH (c:Customer) WHERE (c)<-[:PLACED_BY]-() RETURN count(c) AS n",
    ] {
        let e = crate::cypher::run(&crm, q, None, None, None, None).unwrap_err();
        assert!(e.contains("attach") && e.contains("server"), "{q}: {e}");
    }
    crate::cypher::run(
        &crm,
        "MATCH (c:Customer)-[:KNOWS]->(d:Customer) RETURN count(d) AS n",
        None,
        None,
        None,
        None,
    )
    .unwrap();
}

/// `hgraph status` runs the checks the server runs at start: a stored name added after
/// attach is reported failed (exit 1), not ok.
#[test]
fn hgraph_status_reports_what_the_server_would_fail() {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    let (report, ok) = crate::admin::hgraph_report(&fx.config, "crm").unwrap();
    assert!(ok, "{report}");
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let added: brainwire_core::schema::GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Order","properties":["status"]}],"edges":[]}"#,
        )
        .unwrap();
        dbs.get("crm").unwrap().apply_ontology(&added).unwrap();
    }
    let (report, ok) = crate::admin::hgraph_report(&fx.config, "crm").unwrap();
    assert!(!ok, "{report}");
    assert_eq!(report["status"], "failed");
    assert!(
        report["error"].as_str().unwrap().contains("Order"),
        "{report}"
    );
}

/// A lazy RUN (M2) streams hybrid rows with their virtual nodes: a result far larger than the
/// query's memory limit goes through, where the materialized RUN fails, and every row's nodes
/// keep their properties although the arena drops them between fragment rows.
#[test]
fn a_lazy_hybrid_run_streams_within_a_small_memory_limit() {
    use std::sync::atomic::AtomicBool;
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    // c1's two orders times 9^4 orders: 13,122 rows with two whole nodes each.
    let q = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order), (x:Order), (y:Order), (z:Order), (w:Order) \
             RETURN o, x.status AS a, y.amount AS b, z.entity_id AS d, w";
    let limits = ExecutionLimits {
        memory_bytes: 1 << 20,
        ..ExecutionLimits::default()
    };
    let mut t = hybrid_txn(&fx, &db, None, limits);
    assert!(
        matches!(t.run(q, &p), Err(ExecError::MemoryLimit { .. })),
        "the materialized result should not fit"
    );
    let mut t = hybrid_txn(&fx, &db, None, limits);
    let mut n = 0usize;
    let mut whole = true;
    let result = t.run_lazy_leased_with_access(
        q,
        &p,
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |row, _, _| {
            n += 1;
            for o in [&row[0], &row[4]] {
                whole &= matches!(o, Out::Node(node) if node.props.contains_key("status"));
            }
            true
        },
    );
    assert!(
        matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
        "{result:?}"
    );
    assert_eq!(n, 2 * 9usize.pow(4));
    assert!(whole, "a streamed node lost its properties");
}

/// Delta versions and Parquet file lists are pinned at the transaction's first read of the
/// attachment: a Delta commit and a new UNLOAD slice written after it stay invisible until
/// the next transaction.
#[test]
fn a_files_attachment_reads_one_pinned_delta_version_and_file_list() {
    let Some(fx) = fixture(Kind::Files) else {
        eprintln!("skipped: the extension directory is not set");
        return;
    };
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let orders = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let payments =
        "MATCH (a:Account {entity_id:'1'})<-[:PAID_FROM]-(x:Payment) RETURN count(x) AS n";
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(t.run(orders, &p).map(rows).unwrap(), ["Int(2)"]);
    assert_eq!(t.run(payments, &p).map(rows).unwrap(), ["Int(2)"]);
    let root = fx.files.as_ref().unwrap();
    let c = fx.lake_writer.as_ref().unwrap();
    delta_commit(
        c,
        &root.join("orders"),
        1,
        "SELECT 'o12' AS order_id, 'c1' AS customer_id, 'ok' AS status, 1::BIGINT AS amount, ['alice'] AS acl_allow",
    );
    c.execute_batch(&format!(
        "COPY (SELECT 'p7' AS payment_id, 1::BIGINT AS account_id, 3::BIGINT AS amount, ['alice'] AS acl_allow) TO '{}' (FORMAT parquet);",
        root.join("payments/0002_part_00.parquet").display()
    ))
    .unwrap();
    assert_eq!(t.run(orders, &p).map(rows).unwrap(), ["Int(2)"]);
    assert_eq!(t.run(payments, &p).map(rows).unwrap(), ["Int(2)"]);
    drop(t);
    let mut fresh = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(fresh.run(orders, &p).map(rows).unwrap(), ["Int(3)"]);
    assert_eq!(fresh.run(payments, &p).map(rows).unwrap(), ["Int(3)"]);
}

/// `scripts/lake_it.sh`: a hybrid graph whose attachment reads Redshift UNLOAD slices from an
/// S3-compatible store (MinIO), with the source's `s3` endpoint block and the credential chain.
#[test]
fn lake_it_hybrid_over_object_storage() {
    if std::env::var_os("BRAINWIRE_LAKE_IT").is_none() {
        eprintln!("skipped: BRAINWIRE_LAKE_IT is not set (run scripts/lake_it.sh)");
        return;
    }
    let var = |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("{k} must be set"));
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    config.server.virtual_duckdb_extension_dir =
        Some(PathBuf::from(var("BRAINWIRE_TEST_FILES_EXTENSION_DIR")));
    let mapping = format!(
        r#"{{"version":"1","source":{{"kind":"files",
            "s3":{{"endpoint":"{}","url_style":"path","use_ssl":false}},
            "tables":{{"orders":{{"format":"parquet","path":"s3://lake/redshift/orders/"}}}}}},
          "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"qty":"qty"}}}}]}}"#,
        var("LAKE_S3_ENDPOINT")
    );
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&config).unwrap();
        let crm = dbs.create("crm").unwrap();
        let ontology: brainwire_core::schema::GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Customer","properties":[]}],"edges":[]}"#,
        )
        .unwrap();
        crm.apply_ontology(&ontology).unwrap();
        for c in ["1", "2", "3", "4"] {
            run_stored(&crm, &format!("CREATE (:Customer {{entity_id:'{c}'}})"));
        }
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(
        r#"{"version":"1","attach":["lake"],"links":[
            {"type":"PLACED_BY","virtual":"lake","table":"orders","key":["order_id"],
             "source":{"label":"Order","columns":["order_id"]},
             "target":{"label":"Customer","columns":["customer_id"]}}]}"#,
    )
    .unwrap();
    brainwire_virtual::hybrid::save(&config.server.data_dir, "crm", &def).unwrap();
    let dbs = Arc::new(Databases::open_all(&config).unwrap());
    let attached = dbs.hybrid("crm").unwrap();
    assert!(attached.status().is_ok(), "{:?}", attached.status());
    let db = dbs.get("crm").unwrap();
    let mut t = QueryTransaction::begin(&db)
        .unwrap()
        .with_attachments(Box::new(attached.begin(None, true)));
    let p = BTreeMap::new();
    // The seed: orders 1..6 of six slices' rows, customer 1 + id % 3, qty id * 10.
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, sum(o.qty) AS q ORDER BY c";
    assert_eq!(
        t.run(q, &p).map(rows).unwrap(),
        [
            "Str(\"1\") | Int(2) | Int(90)",
            "Str(\"2\") | Int(2) | Int(50)",
            "Str(\"3\") | Int(2) | Int(70)"
        ]
    );
    let q = "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.qty >= 40 RETURN c.entity_id AS c, o.entity_id AS o ORDER BY o";
    assert_eq!(
        t.run(q, &p).map(rows).unwrap(),
        [
            "Str(\"2\") | Str(\"4\")",
            "Str(\"3\") | Str(\"5\")",
            "Str(\"1\") | Str(\"6\")"
        ]
    );
}

/// A stored graph `crm` of `customers` customers (`c<i>`, segment by parity) with an attached
/// DuckDB file whose `orders` table is `select` (order_id, customer_id, amount, acl_allow),
/// linked by PLACED_BY.
fn keyed_fixture(customers: usize, select: &str) -> (tempfile::TempDir, Arc<Databases>) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    let file = dir.path().join("lake.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(&format!("CREATE TABLE orders AS {select};"))
        .unwrap();
    let mapping = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{}}},"governed":true,
          "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"amount":"amount"}},
                     "acl":{{"allow":"acl_allow"}}}}]}}"#,
        json(&file)
    );
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&config).unwrap();
        let crm = dbs.create("crm").unwrap();
        let ontology: brainwire_core::schema::GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Customer","properties":["segment"]}],"edges":[]}"#,
        )
        .unwrap();
        crm.apply_ontology(&ontology).unwrap();
        run_stored(
            &crm,
            &format!(
                "UNWIND range(0, {}) AS i CREATE (:Customer {{entity_id: 'c' + toString(i),
                 segment: CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END}})",
                customers - 1
            ),
        );
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(
        r#"{"version":"1","attach":["lake"],"links":[
            {"type":"PLACED_BY","virtual":"lake","table":"orders","key":["order_id"],
             "source":{"label":"Order","columns":["order_id"]},
             "target":{"label":"Customer","columns":["customer_id"]}}]}"#,
    )
    .unwrap();
    brainwire_virtual::hybrid::save(&config.server.data_dir, "crm", &def).unwrap();
    (dir, Arc::new(Databases::open_all(&config).unwrap()))
}

/// A partial-aggregate bind join over more stored keys than one batch (65,536) holds: the
/// pushed aggregates, folded across batches, equal the row-by-row ones; with a memory limit
/// whose 1/16 cap ends batches early, they still do.
#[test]
fn partial_aggregates_over_many_keys_match_the_row_path() {
    const CUSTOMERS: usize = 70_000;
    const ORDERS: usize = 100_000;
    let (_dir, dbs) = keyed_fixture(
        CUSTOMERS,
        &format!(
            "SELECT 'o' || i AS order_id, 'c' || (i % {CUSTOMERS}) AS customer_id,
                    i % 7 AS amount, ['alice'] AS acl_allow FROM range({ORDERS}) t(i)"
        ),
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let p = BTreeMap::new();
    let pushed = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.segment AS seg, count(o) AS n, sum(o.amount) AS s, count(DISTINCT o.amount) AS d ORDER BY seg";
    // `o.amount + 0` is not a plain property: the row-by-row path.
    let rows_path = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.segment AS seg, count(o) AS n, sum(o.amount + 0) AS s, count(DISTINCT o.amount + 0) AS d ORDER BY seg";
    let want: Vec<String> = ["even", "odd"]
        .iter()
        .enumerate()
        .map(|(parity, seg)| {
            let mine: Vec<usize> = (0..ORDERS)
                .filter(|i| (i % CUSTOMERS) % 2 == parity)
                .collect();
            let sum: usize = mine.iter().map(|i| i % 7).sum();
            format!("Str({seg:?}) | Int({}) | Int({sum}) | Int(7)", mine.len())
        })
        .collect();
    for memory in [usize::MAX, 48 << 20] {
        let limits = ExecutionLimits {
            memory_bytes: memory,
            ..ExecutionLimits::default()
        };
        let mut t = QueryTransaction::begin_with_limits(&db, limits)
            .unwrap()
            .with_attachments(Box::new(attached.begin(None, true)));
        let explain = t.run(&format!("EXPLAIN {pushed}"), &p).map(rows).unwrap();
        assert!(
            explain.join(" ").contains("partial aggregates"),
            "{explain:?}"
        );
        assert_eq!(t.run(pushed, &p).map(rows).unwrap(), want, "{memory}");
        if memory == usize::MAX {
            // Row by row, 100,000 orders do not fit in the smaller limit.
            assert_eq!(t.run(rows_path, &p).map(rows).unwrap(), want);
        }
    }
}

/// `avg` over integers too large to sum as a 64-bit integer: the row path adds floats; the
/// pushed partial must give the same value, not a SQL overflow.
#[test]
fn a_pushed_avg_of_large_integers_matches_the_row_path() {
    let (_dir, dbs) = keyed_fixture(
        3,
        "SELECT 'o' || i AS order_id, 'c' || (i % 3) AS customer_id,
                2000000000000000000::BIGINT AS amount, ['alice'] AS acl_allow FROM range(18) t(i)",
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let p = BTreeMap::new();
    let mut t = QueryTransaction::begin(&db)
        .unwrap()
        .with_attachments(Box::new(attached.begin(None, true)));
    let q = |arg: &str| {
        format!("MATCH (c:Customer {{entity_id:'c1'}})<-[:PLACED_BY]-(o:Order) RETURN avg({arg}) AS a, count(o) AS n")
    };
    let rows_path = t.run(&q("o.amount + 0"), &p).map(rows).unwrap();
    assert_eq!(rows_path, ["2000000000000000000 | Int(6)"]);
    let explain = t
        .run(&format!("EXPLAIN {}", q("o.amount")), &p)
        .map(rows)
        .unwrap();
    assert!(
        explain.join(" ").contains("partial aggregates"),
        "{explain:?}"
    );
    assert_eq!(t.run(&q("o.amount"), &p).map(rows).unwrap(), rows_path);
}

/// What a paged RUN keeps per distinct virtual node (its identity in the RUN, and the
/// fragment's id table while the fragment runs) is charged: streaming 100,000 distinct orders
/// does not fit in 20 MiB, and fits without a limit.
#[test]
fn a_paged_run_charges_what_it_keeps_per_distinct_virtual_node() {
    use std::sync::atomic::AtomicBool;
    const ORDERS: usize = 100_000;
    let (_dir, dbs) = keyed_fixture(
        1_000,
        &format!(
            "SELECT 'o' || i AS order_id, 'c' || (i % 1000) AS customer_id, i AS amount,
                    ['alice'] AS acl_allow FROM range({ORDERS}) t(i)"
        ),
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let q = "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.amount >= 0 RETURN o.entity_id AS o, c.entity_id AS c";
    for (memory, fits) in [(20usize << 20, false), (usize::MAX, true)] {
        let limits = ExecutionLimits {
            memory_bytes: memory,
            ..ExecutionLimits::default()
        };
        let mut t = QueryTransaction::begin_with_limits(&db, limits)
            .unwrap()
            .with_attachments(Box::new(attached.begin(None, true)));
        let mut n = 0usize;
        let result = t.run_lazy_leased_with_access(
            q,
            &BTreeMap::new(),
            brainwire_cypher::QueryAccess::UNRESTRICTED,
            &mut |_| true,
            Arc::new(AtomicBool::new(false)),
            &mut |_, _, _| {
                n += 1;
                true
            },
        );
        if fits {
            assert!(
                matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
                "{result:?}"
            );
            assert_eq!(n, ORDERS);
        } else {
            assert!(
                matches!(result, Err(ExecError::MemoryLimit { .. })),
                "{n} rows: {result:?}"
            );
        }
    }
}

/// Queries that page (no aggregation, ordering, DISTINCT, SKIP/LIMIT or writes) run through
/// the lazy path and return the oracle's rows (as a multiset) for the three readers: the
/// streaming bind join, the virtual anchor, projections and the arena's property drop.
/// (Queries that read only the attached graph run whole: `WHOLE_CORPUS`.)
const LAZY_CORPUS: &[&str] = &[
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o, o.status AS s",
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o, r",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c.name AS name, o.amount AS amount",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.entity_id AS o",
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order)-[:CONTAINS]->(i:Item) RETURN c.entity_id AS c, r.order_id AS ro, i.sku AS sku, i",
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.segment = 'retail' AND o.amount * 2 > 30 RETURN c.entity_id AS c, o.entity_id AS o",
    "MATCH (c:Customer {entity_id:'c1'})<-[r:PLACED_BY]-(o:Order) RETURN labels(o) AS l, keys(o) AS k, o {.status} AS m, startNode(r).amount AS a, properties(endNode(r)) AS cp",
    "MATCH (a:Account)<-[:PAID_FROM]-(p:Payment) RETURN a.entity_id AS a, p.amount AS x",
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) MATCH (c)<-[:PLACED_BY]-(o2:Order) WHERE o2 = o RETURN o.status AS s, o2.amount AS a",
    "MATCH (c:Customer) RETURN c.entity_id AS c, c.name AS n",
];

fn lazy_rows(
    fx: &Fx,
    q: &str,
    visibility: Option<ReadVisibility>,
) -> (Result<Vec<String>, ExecError>, bool) {
    lazy_rows_with(fx, q, &BTreeMap::new(), visibility)
}

fn lazy_rows_with(
    fx: &Fx,
    q: &str,
    params: &BTreeMap<String, Value>,
    visibility: Option<ReadVisibility>,
) -> (Result<Vec<String>, ExecError>, bool) {
    use std::sync::atomic::AtomicBool;
    let db = fx.dbs().get("crm").unwrap();
    let mut t = hybrid_txn(fx, &db, visibility, ExecutionLimits::default());
    let mut got = vec![];
    let result = t.run_lazy_leased_with_access(
        q,
        params,
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |row, _, _| {
            got.push(row.iter().map(norm).collect::<Vec<_>>().join(" | "));
            true
        },
    );
    match result {
        Ok(brainwire_cypher::LazyRun::Streamed) => (Ok(got), true),
        // Materialized instead of paged: the caller fails on `false`.
        Ok(brainwire_cypher::LazyRun::Output(_)) => (Ok(vec![]), false),
        Err(e) => (Err(e), false),
    }
}

fn paged(kind: Kind) {
    let Some(fx) = fixture(kind) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
        return;
    };
    for (reader, v) in readers() {
        for q in LAZY_CORPUS {
            let want = sorted(run(&fx, "oracle", q, &BTreeMap::new(), v.clone()))
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let (got, streamed) = lazy_rows(&fx, q, v.clone());
            assert!(streamed, "{reader}: {q}: not paged");
            assert_eq!(sorted(got).unwrap(), want, "{reader}: {q}");
        }
    }
}

#[test]
fn paged_queries_match_the_oracle() {
    paged(Kind::File);
}

/// Paged fragments over warehouse tables: each fragment loads its scans before it runs.
#[test]
fn paged_oracle_redshift() {
    paged(Kind::Redshift);
}

#[test]
fn paged_oracle_databricks() {
    paged(Kind::Databricks);
}

/// A RESET (the session's cancellation flag) during a paged RUN over a warehouse: the batches
/// after it send no scan. Without the flag the same RUN takes several batches, each with its
/// own scans, so the assertion is not vacuous.
#[test]
fn paged_oracle_warehouse_reset_sends_no_later_scan() {
    use std::sync::atomic::{AtomicBool, Ordering};
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture(kind) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        let db = fx.dbs().get("crm").unwrap();
        let mut t = QueryTransaction::begin(&db).unwrap();
        t.run(
            "UNWIND range(1, 200) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
            &BTreeMap::new(),
        )
        .unwrap();
        t.commit().unwrap();
        let q =
            "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.entity_id AS o";
        // A small budget ends each bind batch at its 1/16 cap: several fragments.
        let limits = ExecutionLimits {
            memory_bytes: 256 << 10,
            ..ExecutionLimits::default()
        };
        // This fixture's scans only: other tests run against the same stand-ins.
        let schema = fx.schema.clone().unwrap();
        let scans = || {
            warehouse_statements(kind)
                .into_iter()
                .filter(|s| s.contains(&format!("{schema}\"")) || s.contains(&format!("{schema}`")))
                .count()
        };
        let paged_run = |reset: bool| -> (usize, usize, usize) {
            let before = scans();
            let flag = Arc::new(AtomicBool::new(false));
            let mut at_reset = None;
            let mut rows = 0;
            let mut t = hybrid_txn(&fx, &db, None, limits);
            let result = t.run_lazy_leased_with_access(
                q,
                &BTreeMap::new(),
                brainwire_cypher::QueryAccess::UNRESTRICTED,
                &mut |_| true,
                Arc::clone(&flag),
                &mut |_, _, _| {
                    rows += 1;
                    if reset && at_reset.is_none() {
                        at_reset = Some(scans());
                        flag.store(true, Ordering::Release);
                    }
                    true
                },
            );
            assert!(
                matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
                "{result:?}"
            );
            let after = scans();
            (after - at_reset.unwrap_or(after), after - before, rows)
        };
        let (_, whole, rows) = paged_run(false);
        assert_eq!(rows, 7, "{}", kind == Kind::Redshift);
        let (later, _, _) = paged_run(true);
        assert_eq!(
            later,
            0,
            "scans after the reset ({})",
            kind == Kind::Redshift
        );
        // Several batches, each loading scans: more statements than one fragment sends.
        let one = {
            let before = scans();
            let p = "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o";
            run(&fx, "crm", p, &BTreeMap::new(), None).unwrap();
            scans() - before
        };
        assert!(whole > one, "{whole} statements, one fragment {one}");
        // The fragment itself: one started after the flag is set sends no scan, whatever the
        // executor checked before calling it.
        use brainwire_cypher::exec::hybrid::{Attachments, FragmentControl, SharedDeadline};
        let query = brainwire_cypher::parse("MATCH (o:Order) RETURN o.entity_id AS o").unwrap();
        let fragment = |cancelled: bool| {
            let mut h = fx.dbs().hybrid("crm").unwrap().begin(None, true);
            let ok = |_: usize| Ok(());
            let budget = brainwire_cypher::ExternalQueryBudget::begin(
                &ExecutionLimits::default(),
                &Arc::new(brainwire_cypher::QueryMemoryPool::new(usize::MAX)),
                Arc::default(),
            )
            .unwrap();
            let lease = |n: usize| budget.lease(n);
            let control = FragmentControl {
                deadline: SharedDeadline::new(None),
                cancel: Some(Arc::new(AtomicBool::new(cancelled))),
                charge: &ok,
                keep: &ok,
                lease: &lease,
            };
            let before = scans();
            let mut n = 0;
            let r = h.fragment(
                0,
                &query,
                &BTreeMap::new(),
                None,
                None,
                &Default::default(),
                &control,
                &mut |_| {
                    n += 1;
                    Ok(true)
                },
            );
            (r.is_ok(), n, scans() - before)
        };
        let (ok, n, sent) = fragment(false);
        assert!(ok && n > 0 && sent > 0, "{ok} {n} {sent}");
        let (ok, n, sent) = fragment(true);
        assert!(!ok && n == 0 && sent == 0, "{ok} {n} {sent}");
    }
}

/// Under memory limits small enough that a bind join's batch ends at its 1/16 cap, a query
/// returns the oracle's rows or fails with MemoryLimit: never fewer rows.
#[test]
fn a_small_memory_limit_never_truncates_a_bind_join() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let (mut ok, mut refused) = (0, 0);
    for q in [
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, sum(o.amount) AS s ORDER BY c",
    ] {
        let want = run(&fx, "oracle", q, &p, None).unwrap();
        for memory in [2usize << 10, 8 << 10, 32 << 10, 128 << 10, 512 << 10, 2 << 20] {
            let limits = ExecutionLimits {
                memory_bytes: memory,
                ..ExecutionLimits::default()
            };
            let mut t = hybrid_txn(&fx, &db, None, limits);
            match t.run(q, &p).map(rows) {
                Ok(got) => {
                    assert_eq!(got, want, "{memory}: {q}");
                    ok += 1;
                }
                Err(ExecError::MemoryLimit { .. }) => refused += 1,
                Err(e) => panic!("{memory}: {q}: {e}"),
            }
        }
    }
    assert!(ok > 0 && refused > 0, "ok {ok}, refused {refused}");
}

/// A lazy RUN of a query that reads only the attached graph runs whole, as one SQL statement
/// with its filter in SQL: a function filter over 100,000 orders keeps the 100 matches, not
/// an entry per scanned row (an island plan converts every row before the local filter).
#[test]
fn a_lazy_all_virtual_scan_keeps_only_its_matches() {
    use std::sync::atomic::AtomicBool;
    let (_dir, dbs) = keyed_fixture(
        10,
        "SELECT 'o' || i AS order_id, 'c' || (i % 10) AS customer_id, i AS amount,
                ['alice'] AS acl_allow FROM range(100000) t(i)",
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 8 << 20,
        ..ExecutionLimits::default()
    };
    let mut t = QueryTransaction::begin_with_limits(&db, limits)
        .unwrap()
        .with_attachments(Box::new(attached.begin(None, true)));
    let mut streamed = 0usize;
    let result = t.run_lazy_leased_with_access(
        "MATCH (o:Order) WHERE o.amount % 1000 = 7 RETURN o.entity_id AS o",
        &BTreeMap::new(),
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |_, _, _| {
            streamed += 1;
            true
        },
    );
    let n = match result {
        Ok(brainwire_cypher::LazyRun::Output(brainwire_cypher::RunOutput::Ready(output))) => {
            output.rows.len()
        }
        Ok(brainwire_cypher::LazyRun::Streamed) => streamed,
        other => panic!("{other:?}"),
    };
    assert_eq!(n, 100);
}

/// `MATCH (n) RETURN n` over an attached graph of several labels is one fragment per label;
/// a lazy RUN still drops each streamed node's properties, so it streams in a memory limit
/// far below what the properties of every node take.
#[test]
fn a_lazy_untyped_scan_over_several_labels_streams_within_a_small_memory_limit() {
    use std::sync::atomic::AtomicBool;
    let (dir, dbs) = keyed_fixture(
        3,
        "SELECT 'o' || i AS order_id, 'c' || (i % 3) AS customer_id, i AS amount,
                repeat('x', 2000) AS note, ['alice'] AS acl_allow FROM range(4000) t(i)",
    );
    drop(dbs);
    let file = dir.path().join("lake.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch("CREATE TABLE sales AS SELECT * FROM orders;")
        .unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    let node = |label: &str, table: &str| {
        format!(
            r#"{{"label":"{label}","table":"{table}","key":["order_id"],
                "properties":{{"amount":"amount","note":"note"}},"acl":{{"allow":"acl_allow"}}}}"#
        )
    };
    let mapping = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{}}},"governed":true,"nodes":[{},{}]}}"#,
        json(&file),
        node("Order", "orders"),
        node("Sale", "sales")
    );
    brainwire_virtual::catalog::remove(&config.server.data_dir, "lake").unwrap();
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    let dbs = Databases::open_all(&config).unwrap();
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 6 << 20,
        ..ExecutionLimits::default()
    };
    let mut t = QueryTransaction::begin_with_limits(&db, limits)
        .unwrap()
        .with_attachments(Box::new(attached.begin(None, true)));
    let (mut n, mut whole) = (0usize, true);
    let result = t.run_lazy_leased_with_access(
        "MATCH (n) RETURN n",
        &BTreeMap::new(),
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |row, _, _| {
            n += 1;
            whole &= matches!(&row[0], Out::Node(node)
                if node.label == "Customer" || node.props.contains_key("note"));
            true
        },
    );
    assert!(
        matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
        "{result:?}"
    );
    assert_eq!(n, 8003);
    assert!(whole, "a streamed node lost its properties");
}

/// Pushed aggregates accept and refuse the types the row path does: over a text column of
/// numbers, `sum` and `avg` fail as row by row (not a number, not a SQL error), `min`/`max`
/// compare as text. `o.amount + ''` is the same text but not a plain property: the row path.
#[test]
fn pushed_aggregates_take_the_types_the_row_path_takes() {
    let (_dir, dbs) = keyed_fixture(
        3,
        "SELECT 'o' || i AS order_id, 'c' || (i % 3) AS customer_id, CAST(i * 7 AS VARCHAR) AS amount,
                ['alice'] AS acl_allow FROM range(30) t(i)",
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let p = BTreeMap::new();
    // A failed query fails its transaction: one per query.
    let run = |q: &str| {
        QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(attached.begin(None, true)))
            .run(q, &p)
            .map(rows)
            .map_err(|e| e.to_string())
    };
    let mut errors = 0;
    for f in ["count", "sum", "avg", "min", "max"] {
        for distinct in ["", "DISTINCT "] {
            let q = |arg: &str| {
                format!("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, {f}({distinct}{arg}) AS x ORDER BY c")
            };
            let want = run(&q("o.amount + ''"));
            let got = run(&q("o.amount"));
            assert_eq!(got, want, "{f}({distinct}o.amount)");
            errors += usize::from(want.is_err());
        }
    }
    // sum and avg, with and without DISTINCT, refuse text.
    assert_eq!(errors, 4);
}

/// The bind join's 1/16 memory cap: a full batch of 65,536 buffered rows needs about 30 MB,
/// so at 16 MiB this pushed count finishes, exactly, only because the cap ends each batch at
/// 1 MiB of buffered rows (without it the batch fails with MemoryLimit).
#[test]
fn the_buffer_cap_lets_a_large_bind_join_finish_in_a_small_budget() {
    const CUSTOMERS: usize = 70_000;
    let (_dir, dbs) = keyed_fixture(
        CUSTOMERS,
        &format!(
            "SELECT 'o' || i AS order_id, 'c' || (i % {CUSTOMERS}) AS customer_id, i AS amount,
                    ['alice'] AS acl_allow FROM range(100000) t(i)"
        ),
    );
    let db = dbs.get("crm").unwrap();
    let attached = dbs.hybrid("crm").unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 16 << 20,
        ..ExecutionLimits::default()
    };
    let mut t = QueryTransaction::begin_with_limits(&db, limits)
        .unwrap()
        .with_attachments(Box::new(attached.begin(None, true)));
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(
        t.run(q, &BTreeMap::new()).map(rows).unwrap(),
        ["Int(100000)"]
    );
}

/// Nodes and relationships repeated across rows of a paged RUN are charged once (plus the
/// properties they regain after a drop): c1's two links times 9^5 orders (118,098 rows)
/// stream within 1 MiB.
#[test]
fn repeated_virtual_nodes_and_relationships_are_charged_once() {
    use std::sync::atomic::AtomicBool;
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 1 << 20,
        ..ExecutionLimits::default()
    };
    let mut t = hybrid_txn(&fx, &db, None, limits);
    let mut n = 0usize;
    let result = t.run_lazy_leased_with_access(
        "MATCH (c:Customer {entity_id:'c1'})<-[r:PLACED_BY]-(o:Order), (x:Order), (y:Order), (z:Order), (w:Order), (v:Order) \
         RETURN r, x.status AS s",
        &BTreeMap::new(),
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |row, _, _| {
            assert!(matches!(&row[0], Out::Relationship(r) if r.props.contains_key("order_id")));
            n += 1;
            true
        },
    );
    assert!(
        matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
        "{result:?}"
    );
    assert_eq!(n, 2 * 9usize.pow(5));
}

/// Queries that read only the attached graph (rule 5): run whole, as one SQL statement, they
/// page like a plain virtual graph's, aggregates, sorts and `DISTINCT` included (DuckDB
/// computes them; the rows stream).
const WHOLE_CORPUS: &[&str] = &[
    "MATCH (o:Order) RETURN o.entity_id AS o, o.status AS s, o.amount AS a",
    "MATCH (o:Order)-[r:CONTAINS]->(i:Item) RETURN o, r, i",
    "MATCH (o:Order) WHERE o.amount > 15 RETURN o.status AS s, count(*) AS n ORDER BY s",
    "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, count(i) AS n ORDER BY o",
    "MATCH (o:Order) RETURN DISTINCT o.status AS s ORDER BY s",
    "MATCH (o:Order {status: $st}) RETURN o.entity_id AS o",
    "MATCH (o:Order) WITH o WHERE o.amount IS NULL OR o.amount < 25 RETURN o.entity_id AS o ORDER BY o SKIP 1 LIMIT 3",
    "MATCH (p:Payment) RETURN p.entity_id AS p, p.amount AS a",
];

/// Every all-virtual query pages and returns the oracle's rows (in order when the query
/// orders them) for the three readers; mixed stored/virtual queries keep their path: the
/// ordered and aggregating ones are materialized and equal the oracle as before.
#[test]
fn all_virtual_queries_page_and_match_the_oracle() {
    let fx = fixture(Kind::File).unwrap();
    let params = BTreeMap::from([("st".to_string(), Value::Str("late".into()))]);
    for (reader, v) in readers() {
        for q in WHOLE_CORPUS {
            let want = run(&fx, "oracle", q, &params, v.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let (got, streamed) = lazy_rows_with(&fx, q, &params, v.clone());
            let got = got.unwrap_or_else(|e| panic!("{reader}: {q}: {e}"));
            assert!(streamed, "{reader}: {q}: not paged");
            if q.contains("ORDER BY") {
                assert_eq!(got, want, "{reader}: {q}");
            } else {
                assert_eq!(
                    sorted(Ok(got)).unwrap(),
                    sorted(Ok(want)).unwrap(),
                    "{reader}: {q}"
                );
            }
        }
        for q in CORPUS
            .iter()
            .filter(|q| q.contains("Customer") || q.contains("Account"))
        {
            if !q.contains("ORDER BY") {
                continue;
            }
            let (got, streamed) = lazy_rows(&fx, q, v.clone());
            assert!(
                !streamed && got.is_ok(),
                "{reader}: {q}: should stay materialized"
            );
            assert_eq!(
                run(&fx, "crm", q, &BTreeMap::new(), v.clone()).unwrap(),
                run(&fx, "oracle", q, &BTreeMap::new(), v.clone()).unwrap(),
                "{reader}: {q}"
            );
        }
    }
}

/// An all-virtual RUN over 10,000,000 rows of a generated DuckDB file pages within 4 MiB of
/// query memory, where the materialized RUN fails with the memory limit.
#[test]
fn a_ten_million_row_all_virtual_run_pages_within_a_small_memory_limit() {
    use std::sync::atomic::AtomicBool;
    const ROWS: usize = 10_000_000;
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    let file = fx
        .config
        .server
        .data_dir
        .parent()
        .unwrap()
        .join("lake.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(&format!(
            "INSERT INTO orders SELECT 'b' || i, NULL, 'bulk', i, NULL FROM range({ROWS}) t(i);"
        ))
        .unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let db = fx.dbs().get("crm").unwrap();
    let limits = ExecutionLimits {
        memory_bytes: 4 << 20,
        ..ExecutionLimits::default()
    };
    let q = "MATCH (o:Order {status:'bulk'}) RETURN o.entity_id AS o, o.amount AS a";
    let mut t = hybrid_txn(&fx, &db, None, limits);
    assert!(
        matches!(
            t.run(q, &BTreeMap::new()),
            Err(ExecError::MemoryLimit { .. })
        ),
        "the materialized result should not fit"
    );
    let mut t = hybrid_txn(&fx, &db, None, limits);
    let (mut n, mut sum) = (0usize, 0i64);
    let result = t.run_lazy_leased_with_access(
        q,
        &BTreeMap::new(),
        brainwire_cypher::QueryAccess::UNRESTRICTED,
        &mut |_| true,
        Arc::new(AtomicBool::new(false)),
        &mut |row, _, _| {
            n += 1;
            if let Out::Value(Value::Int(a)) = row[1] {
                sum += a;
            }
            true
        },
    );
    assert!(
        matches!(result, Ok(brainwire_cypher::LazyRun::Streamed)),
        "{result:?}"
    );
    assert_eq!(n, ROWS);
    assert_eq!(sum, (ROWS as i64 - 1) * ROWS as i64 / 2);
}

// ---- links by a stored property ------------------------------------------------------------

// (customer, email, external_id): the stored side keeps identifiers lower case and trimmed.
// `c6` is new (acl alice); bo@x.com is three customers' email (c2, c3, c6).
const CUSTOMER_KEYS: &[(&str, Option<&str>, &str)] = &[
    ("c1", Some("ana@x.com"), "E1"),
    ("c2", Some("bo@x.com"), "E2"),
    ("c3", Some("bo@x.com"), "E3"),
    ("c4", None, "E4"),
    ("c5", Some("ed@x.com"), "E5"),
    ("c6", Some("bo@x.com"), "E6"),
];
// (ticket, email as the warehouse holds it, external ref, severity, acl)
type HelpRow = (
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
    i64,
    Acl,
);
const HELP_TICKETS: &[HelpRow] = &[
    ("h1", Some(" Ana@X.com "), Some("E2"), 3, Some(&["alice"])),
    ("h2", Some("BO@x.com"), Some("E1"), 1, Some(&["alice"])),
    ("h3", Some("bo@x.com  "), None, 2, Some(&["bob"])),
    ("h4", None, Some("E3"), 4, Some(&["alice"])),
    ("h5", Some("zed@x.com"), Some("E9"), 5, Some(&["alice"])),
    (
        "h6",
        Some("ED@x.com"),
        Some("E5"),
        2,
        Some(&["alice", "bob"]),
    ),
    // No normalizer on ABOUT: 'e4' is not E4.
    ("h7", Some("ana@x.com"), Some("e4"), 1, None),
    // Blank once trimmed: no customer has an empty email.
    ("h8", Some("   "), Some("E6"), 3, Some(&["alice"])),
];

/// The help desk's tickets as SQL: a DuckDB table (`pg` false) or a PostgreSQL one in schema
/// `schema` (ACL lists as JSON text, as on Redshift).
fn help_sql(schema: &str, pg: bool) -> String {
    let q = |s: Option<&str>| s.map_or("NULL".into(), |s| format!("'{s}'"));
    let acl = |a: Acl| match (a, pg) {
        (None, _) => "NULL".to_string(),
        (Some(l), true) => format!("'{}'", serde_json::to_string(l).unwrap()),
        (Some(l), false) => sql_list(Some(l)),
    };
    let (prefix, list) = if pg {
        (
            format!("DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};"),
            "varchar",
        )
    } else {
        (String::new(), "varchar[]")
    };
    let t = if pg {
        format!("{schema}.tickets")
    } else {
        "tickets".into()
    };
    let mut sql = format!(
        "{prefix} CREATE TABLE {t}(ticket_id varchar, email varchar, ref varchar, severity bigint, acl_allow {list});"
    );
    for (id, email, r, sev, a) in HELP_TICKETS {
        sql += &format!(
            "INSERT INTO {t} VALUES ('{id}', {}, {}, {sev}, {});",
            q(*email),
            q(*r),
            acl(*a)
        );
    }
    sql
}

/// A second attached graph, `help` (tickets, a DuckDB file or a table of the Redshift
/// stand-in), whose links reach the stored customers by property: `FILED_BY` by `email`,
/// normalized (lower, trim), `ABOUT` by `external_id` as is. The customers get both
/// properties (indexed), and `c6`; the oracle gets the same rows stored, with an edge to every
/// customer whose property equals the normalized value.
fn attach_help(fx: &mut Fx, kind: Kind) {
    fx.dbs = None;
    let source = match kind {
        Kind::Redshift => {
            let schema = format!("{}h", fx.schema.as_deref().expect("a warehouse fixture"));
            sh(
                std::process::Command::new("docker").args([
                    "exec",
                    "-i",
                    &std::env::var("WH_PG_CONTAINER").unwrap(),
                    "psql",
                    "-q",
                    "-U",
                    "postgres",
                    "-v",
                    "ON_ERROR_STOP=1",
                ]),
                &help_sql(&schema, true),
            );
            format!(
                r#"{{"kind":"redshift","host":"127.0.0.1","port":{},"database":"postgres","user":"postgres","tables":{{"tickets":"{schema}.tickets"}}}}"#,
                std::env::var("PGPORT").unwrap()
            )
        }
        _ => {
            let file = fx._dir.path().join("help.duckdb");
            duckdb::Connection::open(&file)
                .unwrap()
                .execute_batch(&help_sql("", false))
                .unwrap();
            format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&file))
        }
    };
    let mapping = format!(
        r#"{{"version":"1","source":{source},"governed":true,
          "nodes":[{{"label":"Ticket","table":"tickets","key":["ticket_id"],
                     "properties":{{"severity":"severity"}},"acl":{{"allow":"acl_allow"}}}}],
          "edges":[]}}"#
    );
    let data = &fx.config.server.data_dir;
    brainwire_virtual::catalog::save(
        data,
        "help",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    let norm = |s: &str| s.trim_matches(' ').to_lowercase();
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let customer = r#"{"label":"Customer","properties":["name","segment","flag","email","external_id"],
                           "indexed_fields":["email","external_id"]}"#;
        let crm = dbs.get("crm").unwrap();
        let oracle = dbs.get("oracle").unwrap();
        let ontology = |json: &str| -> brainwire_core::schema::GraphMapping {
            serde_json::from_str(json).unwrap()
        };
        crm.apply_ontology(&ontology(&format!(
            r#"{{"version":"1","nodes":[{customer}],"edges":[]}}"#
        )))
        .unwrap();
        oracle
            .apply_ontology(&ontology(&format!(
                r#"{{"version":"1","nodes":[{customer},{{"label":"Ticket","properties":["ticket_id","severity"]}}],
                "edges":[{{"type":"FILED_BY","from":{{"label":"Ticket"}},"to":{{"label":"Customer"}},"properties":["ticket_id"]}},
                         {{"type":"ABOUT","from":{{"label":"Ticket"}},"to":{{"label":"Customer"}},"properties":["ticket_id"]}}]}}"#
            )))
            .unwrap();
        for g in [&crm, &oracle] {
            run_stored(
                g,
                "CREATE (:Customer {entity_id:'c6', name:'Fe', segment:'smb'})",
            );
            run_stored(g, &acl_call("Customer", "c6", Some(&["alice"])).unwrap());
            for (c, email, ext) in CUSTOMER_KEYS {
                let email = email.map_or(String::new(), |e| format!(", c.email = '{e}'"));
                run_stored(
                    g,
                    &format!(
                        "MATCH (c:Customer {{entity_id:'{c}'}}) SET c.external_id = '{ext}'{email}"
                    ),
                );
            }
        }
        for (t, email, r, sev, acl) in HELP_TICKETS {
            run_stored(
                &oracle,
                &format!("CREATE (:Ticket {{entity_id:'{t}', ticket_id:'{t}', severity:{sev}}})"),
            );
            let edge = |ty: &str, c: &str| {
                format!(
                    "MATCH (t:Ticket {{entity_id:'{t}'}}) MATCH (c:Customer {{entity_id:'{c}'}}) CREATE (t)-[:{ty} {{ticket_id:'{t}'}}]->(c)"
                )
            };
            for (c, e, ext) in CUSTOMER_KEYS {
                if email.is_some_and(|m| Some(norm(m).as_str()) == *e) {
                    run_stored(&oracle, &edge("FILED_BY", c));
                }
                if *r == Some(*ext) {
                    run_stored(&oracle, &edge("ABOUT", c));
                }
            }
            if let Some(call) = acl_call("Ticket", t, *acl) {
                run_stored(&oracle, &call);
            }
        }
    }
    let mut def = brainwire_virtual::hybrid::load(data, "crm")
        .unwrap()
        .unwrap();
    def.attach.push("help".into());
    for link in [
        r#"{"type":"FILED_BY","virtual":"help","table":"tickets","key":["ticket_id"],
            "source":{"label":"Ticket","columns":["ticket_id"]},
            "target":{"label":"Customer","columns":["email"]},
            "stored_key":{"property":"email","normalize":["lower","trim"]}}"#,
        r#"{"type":"ABOUT","virtual":"help","table":"tickets","key":["ticket_id"],
            "source":{"label":"Ticket","columns":["ticket_id"]},
            "target":{"label":"Customer","columns":["ref"]},
            "stored_key":{"property":"external_id"}}"#,
    ] {
        def.links.push(serde_json::from_str(link).unwrap());
    }
    brainwire_virtual::hybrid::save(data, "crm", &def).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let attached = fx.dbs().hybrid("crm").unwrap();
    assert!(attached.status().is_ok(), "{:?}", attached.states());
}

/// Links by a stored property. Every query has a total `ORDER BY` or one row.
const PROPERTY_LINK_CORPUS: &[&str] = &[
    // lake first and stored first, both directions
    "MATCH (t:Ticket)-[:FILED_BY]->(c:Customer) RETURN t.entity_id AS t, c.entity_id AS c ORDER BY t, c",
    "MATCH (t:Ticket)-[:FILED_BY]->(c:Customer) WHERE t.severity >= 2 RETURN t.entity_id AS t, c.name AS n ORDER BY t, n",
    "MATCH (c:Customer {entity_id:'c2'})<-[:FILED_BY]-(t) RETURN t.entity_id AS t ORDER BY t",
    "MATCH (c:Customer {email:'bo@x.com'})<-[r:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, r.ticket_id AS r ORDER BY c, r",
    // one key, several stored nodes in one batch
    "MATCH (c:Customer) WHERE c.entity_id IN ['c2','c3','c6','c4'] MATCH (c)<-[:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, t.entity_id AS t ORDER BY c, t",
    "MATCH (t:Ticket)-[:ABOUT]->(c:Customer) RETURN t.entity_id AS t, c.entity_id AS c ORDER BY t",
    "MATCH (t:Ticket)-[:ABOUT]->(c:Customer) WHERE t.severity > 1 RETURN t.entity_id AS t, c.entity_id AS c ORDER BY t",
    // aggregates (pushed partials and the row path)
    "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, count(t) AS n, max(t.severity) AS m, sum(t.severity) AS s ORDER BY c",
    "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN c.email AS e, count(t) AS n, count(DISTINCT t) AS d ORDER BY e",
    "MATCH (t:Ticket)-[:FILED_BY]->(c:Customer) WHERE t.severity > 1 RETURN c.entity_id AS c, count(t) AS n ORDER BY c",
    "MATCH (c:Customer) OPTIONAL MATCH (c)<-[:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, count(t) AS n, count(*) AS r ORDER BY c",
    "MATCH (c:Customer)<-[r:FILED_BY]-(t:Ticket) RETURN count(DISTINCT r) AS n, count(r) AS m, count(DISTINCT t) AS d",
    // one relationship per stored node: its element id names the node
    "MATCH (c:Customer)<-[r:FILED_BY]-(t:Ticket) RETURN count(DISTINCT elementId(r)) AS n",
    "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) WHERE c.segment = 'retail' RETURN count(*) AS n",
    // whole relationships and their ends
    "MATCH (t:Ticket {entity_id:'h2'})-[r:FILED_BY]->(c) RETURN r, c.entity_id AS c, startNode(r).entity_id AS s, endNode(r).entity_id AS e ORDER BY c",
    // two links in one MATCH: stored, virtual, stored (two keys), and virtual, stored, virtual
    "MATCH (a:Customer)<-[:FILED_BY]-(t:Ticket)-[:ABOUT]->(b:Customer) RETURN a.entity_id AS a, t.entity_id AS t, b.entity_id AS b ORDER BY t, a, b",
    "MATCH (b:Customer {external_id:'E1'}) WITH b MATCH (a:Customer)<-[:FILED_BY]-(t)-[:ABOUT]->(b) RETURN a.entity_id AS a, t.entity_id AS t ORDER BY a",
    "MATCH (t1:Ticket)-[:FILED_BY]->(c)<-[:FILED_BY]-(t2:Ticket) RETURN t1.entity_id AS a, c.entity_id AS c, t2.entity_id AS b ORDER BY a, c, b",
    "MATCH (t1:Ticket)-[:FILED_BY]->(c)<-[:ABOUT]-(t2:Ticket) RETURN t1.entity_id AS a, c.entity_id AS c, t2.entity_id AS b ORDER BY a, c, b",
    // across the two attached graphs: cut at the customer
    "MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket) RETURN o.entity_id AS o, c.entity_id AS c, t.entity_id AS t ORDER BY o, c, t",
    // untyped, label folding, a per-branch LIMIT
    "MATCH (c:Customer {entity_id:'c2'})-[r]-(n) RETURN type(r) AS t, n.entity_id AS e ORDER BY t, e",
    "MATCH (e:Customer {entity_id:'c1'}) WITH e MATCH (e)-[]-(m)-[r2]-(n) WHERE n <> e RETURN labels(m)[0] AS via, type(r2) AS rel, n.entity_id AS n ORDER BY via, rel, n",
    "MATCH (n) WHERE NOT n:Order AND n.severity > 1 RETURN n.entity_id AS e ORDER BY e",
    "MATCH (c:Customer {entity_id:'c2'})-[r]-(n) WITH n LIMIT 2 RETURN count(*) AS c",
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[r:FILED_BY|ABOUT]-(t) RETURN c.entity_id AS c, type(r) AS r, t.entity_id AS t ORDER BY c, r, t",
];

fn property_links(kind: Kind) {
    let Some(mut fx) = fixture(kind) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
        return;
    };
    attach_help(&mut fx, kind);
    let p = BTreeMap::new();
    for (reader, visibility) in readers() {
        for q in PROPERTY_LINK_CORPUS {
            let want = run(&fx, "oracle", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &p, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            assert_eq!(got, want, "{reader}: {q}");
        }
    }
    // The oracle is not vacuous: the duplicated email fans out, the normalizer matches.
    assert_eq!(
        run(&fx, "crm", PROPERTY_LINK_CORPUS[0], &p, None).unwrap(),
        [
            "Str(\"h1\") | Str(\"c1\")",
            "Str(\"h2\") | Str(\"c2\")",
            "Str(\"h2\") | Str(\"c3\")",
            "Str(\"h2\") | Str(\"c6\")",
            "Str(\"h3\") | Str(\"c2\")",
            "Str(\"h3\") | Str(\"c3\")",
            "Str(\"h3\") | Str(\"c6\")",
            "Str(\"h6\") | Str(\"c5\")",
            "Str(\"h7\") | Str(\"c1\")",
        ]
    );
    // Paged: the same rows, streamed.
    for (reader, v) in readers() {
        for q in [
            "MATCH (t:Ticket)-[:FILED_BY]->(c:Customer) RETURN t.entity_id AS t, c.entity_id AS c",
            "MATCH (c:Customer)<-[r:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, r.ticket_id AS r",
            "MATCH (a:Customer)<-[:FILED_BY]-(t:Ticket)-[:ABOUT]->(b:Customer) RETURN a.entity_id AS a, b.entity_id AS b",
        ] {
            let want = sorted(run(&fx, "oracle", q, &p, v.clone())).unwrap();
            let (got, streamed) = lazy_rows(&fx, q, v.clone());
            assert!(streamed, "{reader}: {q}: not paged");
            assert_eq!(sorted(got).unwrap(), want, "{reader}: {q}");
        }
    }
}

#[test]
fn property_links_match_the_oracle() {
    property_links(Kind::File);
}

/// The warehouse stand-in: mixed-case, padded emails in Redshift, normalized there (the key
/// list goes as `lower(trim(email)) IN (...)`).
#[test]
fn warehouse_property_links_match_the_oracle() {
    property_links(Kind::Redshift);
}

/// One MATCH reading two attached graphs in separate parts stays refused; each attached graph
/// keeps its own grant; a source down fails the property link's queries, not the rest.
#[test]
fn property_links_keep_the_grants_the_refusals_and_fail_closed() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_help(&mut fx, Kind::File);
    let p = BTreeMap::new();
    not_supported(
        run(
            &fx,
            "crm",
            "MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket), (t2:Ticket) RETURN count(*) AS n",
            &p,
            None,
        ),
        "one MATCH reading two attached graphs",
    );
    let db = fx.dbs().get("crm").unwrap();
    let attached = fx.dbs().hybrid("crm").unwrap();
    let lake_only = || {
        QueryTransaction::begin(&db)
            .unwrap()
            .with_attachments(Box::new(
                attached.begin_with(None, &|graph: &str| graph == "lake"),
            ))
    };
    match lake_only().run(
        "MATCH (c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN count(t) AS n",
        &p,
    ) {
        Err(ExecError::Forbidden(_)) => {}
        other => panic!("{other:?}"),
    }
    // Untyped: the ungranted graph's links are left out, not refused.
    assert_eq!(
        lake_only()
            .run(
                "MATCH (c:Customer {entity_id:'c2'})-[r]-(x) RETURN count(*) AS n",
                &p
            )
            .map(rows)
            .unwrap(),
        run(
            &fx,
            "crm",
            "MATCH (c:Customer {entity_id:'c2'})-[r]-(x) WHERE NOT type(r) IN ['FILED_BY','ABOUT'] RETURN count(*) AS n",
            &p,
            None
        )
        .unwrap()
    );
    drop(attached);
    drop(db);
    // The help desk down: its queries fail, stored and lake queries still answer.
    fx.dbs = None;
    let help = fx._dir.path().join("help.duckdb");
    std::fs::rename(&help, fx._dir.path().join("help.away")).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    for q in [
        "MATCH (c:Customer {entity_id:'c2'})<-[:FILED_BY]-(t) RETURN count(t) AS n",
        "MATCH (t:Ticket)-[:ABOUT]->(c:Customer) RETURN count(*) AS n",
        "MATCH (c:Customer {entity_id:'c2'})-[r]-(x) RETURN count(*) AS n",
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, message }) => {
                assert_eq!(
                    code, "Neo.TransientError.General.DatabaseUnavailable",
                    "{q}"
                );
                assert!(message.contains("'help'"), "{message}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    let lake_q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(run(&fx, "crm", lake_q, &p, None).unwrap(), ["Int(7)"]);
}

/// What attach refuses that only the source or the stored graph knows: a normalizer on an
/// integer column (the link table's description), a property without an online index (the
/// stored catalog; a definition written past attach fails the query instead of scanning).
#[test]
fn property_links_need_a_text_column_and_an_index() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_help(&mut fx, Kind::File);
    let data = fx.config.server.data_dir.clone();
    let def = brainwire_virtual::hybrid::load(&data, "crm")
        .unwrap()
        .unwrap();
    let mappings: BTreeMap<String, brainwire_virtual::mapping::VirtualMapping> = ["lake", "help"]
        .iter()
        .map(|g| {
            (
                g.to_string(),
                brainwire_virtual::catalog::load_one(&data, g).unwrap(),
            )
        })
        .collect();
    let db = fx.dbs().get("crm").unwrap();
    let catalog = db.catalog().unwrap().unwrap();
    let types = |label: &str| catalog.node_type(label).cloned();
    def.validate_stored_keys(&mappings, &types).unwrap();
    // `name` is a Customer property without an index.
    let mut unindexed = def.clone();
    unindexed.links.last_mut().unwrap().stored_key =
        Some(serde_json::from_str(r#"{"property":"name"}"#).unwrap());
    let e = unindexed
        .validate_stored_keys(&mappings, &types)
        .unwrap_err();
    assert!(e.0.contains("Customer.name has no online index"), "{e:?}");
    // payments.account_id is an integer column.
    let mut integer = def.clone();
    let paid = integer
        .links
        .iter_mut()
        .find(|l| l.rel_type == "PAID_FROM")
        .unwrap();
    paid.stored_key =
        Some(serde_json::from_str(r#"{"property":"entity_id","normalize":["trim"]}"#).unwrap());
    let graphs = mappings
        .keys()
        .map(|g| (g.clone(), Ok((*fx.dbs().virtual_graph(g).unwrap()).clone())))
        .collect();
    let e = brainwire_virtual::hybrid::Attached::new(&integer, &mappings, graphs)
        .err()
        .expect("refused");
    assert!(e.0.contains("a normalizer needs a text column"), "{e:?}");
    // Written past attach: the lookup by the unindexed property fails, never scans.
    drop(db);
    fx.dbs = None;
    brainwire_virtual::hybrid::save(&data, "crm", &unindexed).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    match run(
        &fx,
        "crm",
        "MATCH (t:Ticket)-[:ABOUT]->(c:Customer) WHERE t.severity > 1 RETURN count(*) AS n",
        &BTreeMap::new(),
        None,
    ) {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.ClientError.Schema.IndexNotFound");
            assert!(message.contains("Customer.name"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

/// BW-1: a label made with `db.createLabel` and written with undeclared properties still
/// takes a property link when the property has an online index; without one it is refused.
#[test]
fn property_link_accepts_an_undeclared_indexed_property() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_help(&mut fx, Kind::File);
    fx.dbs = None;
    let data = fx.config.server.data_dir.clone();
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let crm = dbs.get("crm").unwrap();
        run_stored(&crm, "CALL db.createLabel('Acct')");
        run_stored(
            &crm,
            "CREATE (:Acct {entity_id:'a1', mail:'ana@x.com', phone:'1'})",
        );
        run_stored(
            &crm,
            "CREATE (:Acct {entity_id:'a2', mail:'bo@x.com', phone:'2'})",
        );
        run_stored(&crm, "CREATE INDEX FOR (n:Acct) ON (n.mail)");
        crm.build_pending_indexes().unwrap();
    }
    let mut def = brainwire_virtual::hybrid::load(&data, "crm")
        .unwrap()
        .unwrap();
    let link = |key: &str| {
        serde_json::from_str(&format!(
            r#"{{"type":"FILED_UNDECL","virtual":"help","table":"tickets","key":["ticket_id"],
            "source":{{"label":"Ticket","columns":["ticket_id"]}},
            "target":{{"label":"Acct","columns":["email"]}},"stored_key":{key}}}"#
        ))
        .unwrap()
    };
    let mappings: BTreeMap<String, brainwire_virtual::mapping::VirtualMapping> = ["lake", "help"]
        .iter()
        .map(|g| {
            (
                g.to_string(),
                brainwire_virtual::catalog::load_one(&data, g).unwrap(),
            )
        })
        .collect();
    let catalog = {
        let dbs = Databases::open_all(&fx.config).unwrap();
        dbs.get("crm").unwrap().catalog().unwrap().unwrap()
    };
    let types = |label: &str| catalog.node_type(label).cloned();
    // No index: refused, and named.
    let mut bad = def.clone();
    bad.links.push(link(r#"{"property":"phone"}"#));
    let e = bad.validate_stored_keys(&mappings, &types).unwrap_err();
    assert!(e.0.contains("Acct has no property phone"), "{e:?}");
    // Indexed: accepted, with the normalizer, and a query through the link answers.
    def.links
        .push(link(r#"{"property":"mail","normalize":["lower","trim"]}"#));
    def.validate_stored_keys(&mappings, &types).unwrap();
    brainwire_virtual::hybrid::save(&data, "crm", &def).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    assert!(fx.dbs().hybrid("crm").unwrap().status().is_ok());
    assert_eq!(
        run(
            &fx,
            "crm",
            "MATCH (t:Ticket)-[:FILED_UNDECL]->(a:Acct) RETURN t.entity_id AS t, a.entity_id AS a ORDER BY t, a",
            &BTreeMap::new(),
            None,
        )
        .unwrap(),
        [
            "Str(\"h1\") | Str(\"a1\")",
            "Str(\"h2\") | Str(\"a2\")",
            "Str(\"h3\") | Str(\"a2\")",
            "Str(\"h7\") | Str(\"a1\")",
        ]
    );
    // A node whose value has no key text fails the query: zero tickets would be wrong.
    run_stored(
        &fx.dbs().get("crm").unwrap(),
        "CREATE (:Acct {entity_id:'a3', mail:7.0})",
    );
    let q = |id: &str| {
        run(
            &fx,
            "crm",
            &format!("MATCH (a:Acct {{entity_id:'{id}'}}) MATCH (t:Ticket)-[:FILED_UNDECL]->(a) RETURN count(t) AS n"),
            &BTreeMap::new(),
            None,
        )
    };
    assert_eq!(q("a2").unwrap(), ["Int(2)"]);
    let e = q("a3").unwrap_err().to_string();
    assert!(e.contains("Acct.mail"), "{e}");
}

/// The normalized key list is pushed to the warehouse whole: `LOWER(TRIM(email)) IN (...)`.
#[test]
fn warehouse_property_link_pushes_the_normalized_key_list() {
    let Some(mut fx) = fixture(Kind::Redshift) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
        return;
    };
    attach_help(&mut fx, Kind::Redshift);
    let q = "MATCH (c:Customer) WHERE c.entity_id IN ['c1','c2'] MATCH (c)<-[:FILED_BY]-(t:Ticket) RETURN c.entity_id AS c, t.entity_id AS t ORDER BY c, t";
    let text = explain(&fx, q);
    let pushed = text
        .split("\\n")
        .any(|l| l.starts_with("-- bw_scan_") && l.contains(r#"LOWER(TRIM(\"email\")) IN ("#));
    assert!(pushed, "{text}");
    assert_eq!(
        run(&fx, "crm", q, &BTreeMap::new(), None).unwrap(),
        [
            "Str(\"c1\") | Str(\"h1\")",
            "Str(\"c1\") | Str(\"h7\")",
            "Str(\"c2\") | Str(\"h2\")",
            "Str(\"c2\") | Str(\"h3\")",
        ]
    );
}

/// The per-row deny and connector lists of row `k` of a lake table, beside its `allow`: the
/// shapes a platform's clean tables carry (`allow` + `connector_ids` columns) and a deny.
fn row_extra(k: usize) -> (Acl, Acl) {
    const CIDS: [Acl; 4] = [Some(&["i1"]), Some(&["i2"]), None, Some(&["i1", "i2"])];
    let deny: Acl = match k % 5 {
        1 => Some(&["bob"]),
        4 => Some(&["alice"]),
        _ => None,
    };
    (deny, CIDS[k % 4])
}

/// `(table, key column, label, ids and allows)` of a lake table.
type LakeTable = (
    &'static str,
    &'static str,
    &'static str,
    Vec<(&'static str, Acl)>,
);

/// The three lake tables.
fn lake_rows() -> Vec<LakeTable> {
    vec![
        (
            "orders",
            "order_id",
            "Order",
            ORDERS.iter().map(|o| (o.0, o.4)).collect(),
        ),
        (
            "items",
            "item_id",
            "Item",
            ITEMS.iter().map(|i| (i.0, i.3)).collect(),
        ),
        (
            "payments",
            "payment_id",
            "Payment",
            PAYMENTS.iter().map(|p| (p.0, p.3)).collect(),
        ),
    ]
}

/// Per-row ACL with every field a column: adds `acl_deny` and `acl_cids` to the lake tables
/// (DuckDB lists, or JSON text on the PostgreSQL stand-in), maps the three labels' ACL to the
/// three columns, and stores the same allow, deny and connector ids on each oracle node.
fn row_acl(fx: &mut Fx, kind: Kind) {
    let pg = kind == Kind::Redshift;
    let list = |a: Acl| match (a, pg) {
        (None, _) => "NULL".to_string(),
        (Some(l), true) => format!("'{}'", serde_json::to_string(l).unwrap()),
        (Some(l), false) => sql_list(Some(l)),
    };
    let ty = if pg { "varchar" } else { "VARCHAR[]" };
    let prefix = match kind {
        Kind::Lake => "lk.".to_string(),
        Kind::Redshift => format!("{}.", fx.schema.clone().unwrap()),
        _ => String::new(),
    };
    let mut sql = String::new();
    for (table, key, _, rows) in lake_rows() {
        sql += &format!(
            "ALTER TABLE {prefix}{table} ADD COLUMN acl_deny {ty}; ALTER TABLE {prefix}{table} ADD COLUMN acl_cids {ty};"
        );
        for (k, (id, _)) in rows.iter().enumerate() {
            let (deny, cids) = row_extra(k);
            sql += &format!(
                "UPDATE {prefix}{table} SET acl_deny = {}, acl_cids = {} WHERE {key} = '{id}';",
                list(deny),
                list(cids)
            );
        }
    }
    let data = fx.config.server.data_dir.clone();
    fx.dbs = None;
    let var = |k: &str| std::env::var(k).unwrap();
    match kind {
        Kind::File => duckdb::Connection::open(fx._dir.path().join("lake.duckdb"))
            .unwrap()
            .execute_batch(&sql)
            .unwrap(),
        Kind::Lake => fx
            .lake_writer
            .as_ref()
            .unwrap()
            .execute_batch(&sql)
            .unwrap(),
        Kind::Redshift => sh(
            std::process::Command::new("docker").args([
                "exec",
                "-i",
                &var("WH_PG_CONTAINER"),
                "psql",
                "-q",
                "-U",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
            ]),
            &sql,
        ),
        Kind::Databricks => {
            let file = fx._dir.path().join("hyb.duckdb");
            duckdb::Connection::open(&file)
                .unwrap()
                .execute_batch(&sql)
                .unwrap();
            let body =
                serde_json::json!({"path": file, "schema": fx.schema.clone().unwrap()}).to_string();
            let url = format!("http://{}/mock/load", var("WH_DATABRICKS_HOST"));
            sh(
                std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
                &body,
            );
        }
        Kind::Dir | Kind::Files => unreachable!("not a row-ACL fixture"),
    }
    let mut m = brainwire_virtual::catalog::load_one(&data, "lake").unwrap();
    for n in &mut m.nodes {
        // The table axis reads `sources`: each label's table name, a constant beside columns.
        n.acl = Some(
            serde_json::from_value(serde_json::json!(
                {"allow": "acl_allow", "deny": "acl_deny", "connector_ids": "acl_cids",
                 "sources": {"const": table_names(&n.label)}}
            ))
            .unwrap(),
        );
    }
    brainwire_virtual::catalog::remove(&data, "lake").unwrap();
    brainwire_virtual::catalog::save(&data, "lake", &m).unwrap();
    {
        let dbs = Databases::open_all(&fx.config).unwrap();
        let oracle = dbs.get("oracle").unwrap();
        let quoted = |l: Acl| {
            l.unwrap_or(&[])
                .iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        };
        for (_, _, label, rows) in lake_rows() {
            for (k, (id, allow)) in rows.iter().enumerate() {
                // A NULL allow is a row without ACL: the stored node keeps none either.
                if allow.is_none() {
                    continue;
                }
                let (deny, cids) = row_extra(k);
                run_stored(
                    &oracle,
                    &format!(
                        "CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:[{}], deny:[{}], connectorIds:[{}], sources:[{}]}})",
                        quoted(*allow),
                        quoted(deny),
                        quoted(cids),
                        quoted(Some(table_names(label)))
                    ),
                );
            }
        }
        // The stored customers carry their table too, on both stored graphs.
        let crm = dbs.get("crm").unwrap();
        for (c, _, _, allow) in CUSTOMERS {
            if allow.is_none() {
                continue;
            }
            for g in [&crm, &oracle] {
                run_stored(
                    g,
                    &format!(
                        "CALL db.setNodeAcl({{label:'Customer', entityId:'{c}', allow:[{}], sources:[{}]}})",
                        quoted(*allow),
                        quoted(Some(table_names("Customer")))
                    ),
                );
            }
        }
    }
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
}

/// The table names a label's nodes carry (`sources`): stored as a platform stamps them, in
/// any case, and one with the untracked marker beside it.
fn table_names(label: &str) -> &'static [&'static str] {
    match label {
        "Order" => &["Lake.Orders"],
        "Item" => &["lake.items"],
        "Payment" => &["*", "lake.payments"],
        _ => &["crm.customers"],
    }
}

/// The table-level readers, and the shapes a platform sends: several principals, a strict
/// entry, and a connector held open without a principal of the row.
fn row_acl_readers() -> Vec<(&'static str, Option<ReadVisibility>)> {
    let mut out = constant_acl_readers();
    let base = out[1].1.clone().unwrap();
    let reader = |principals: &[&str], allowed: Option<&[&str]>, open: &[&str], strict: bool| {
        let s = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        ReadVisibility {
            principals: s(principals),
            allowed_connectors: allowed.map(s),
            open_connectors: s(open),
            entry_strict: strict,
            ..base.clone()
        }
    };
    out.push(("bob", Some(reader(&["bob"], None, &[], false))));
    out.push((
        "alice-and-bob",
        Some(reader(&["alice", "bob"], Some(&["i1", "i2"]), &[], false)),
    ));
    out.push(("strict", Some(reader(&["alice"], Some(&["i1"]), &[], true))));
    out.push((
        "open-i2",
        Some(reader(&["nobody"], Some(&["i1", "i2"]), &["i2"], false)),
    ));
    out.push((
        "open-i1-and-bob",
        Some(reader(&["bob"], Some(&["i1", "i2"]), &["i1"], false)),
    ));
    // The table axis: orders blocked; only items and customers allowed (with open i1).
    let scope = |names: &[&str], allow| brainwire_core::acl::TableScope {
        names: names.iter().map(|s| s.to_string()).collect(),
        allow,
    };
    out.push((
        "orders-blocked",
        Some(ReadVisibility {
            table_scope: Some(scope(&["lake.orders"], false)),
            ..reader(&["alice", "bob"], None, &[], false)
        }),
    ));
    out.push((
        "items-and-customers",
        Some(ReadVisibility {
            table_scope: Some(scope(&["lake.items", "crm.customers"], true)),
            ..reader(&["alice"], Some(&["i1", "i2"]), &["i1"], false)
        }),
    ));
    out
}

/// Per-row allow, deny and connector columns answer every reader exactly as the same lists
/// stored on each node (on a warehouse, through the pushed ACL prefilter). `part` of `parts`
/// takes every `parts`-th reader: against the Databricks mock all of them in one test ran
/// close to the 15 minute limit of a test.
fn row_acl_oracle(kind: Kind, part: usize, parts: usize) {
    let Some(mut fx) = fixture(kind) else {
        eprintln!("skipped: the source of this kind is not available");
        return;
    };
    row_acl(&mut fx, kind);
    let params = corpus_params();
    let (mut diffs, mut seen) = (vec![], 0);
    for (reader, visibility) in row_acl_readers().into_iter().skip(part).step_by(parts) {
        for q in CORPUS
            .iter()
            .chain(AGG_CORPUS)
            .chain(UNTYPED_CORPUS)
            .chain(TWO_HOP_CORPUS)
        {
            let want = run(&fx, "oracle", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            seen += want.len();
            if got != want {
                diffs.push(format!("{reader}: {q}\n  got  {got:?}\n  want {want:?}"));
            }
        }
    }
    assert!(seen > 0, "nothing came back: the comparison proves nothing");
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}

#[test]
fn row_acl_oracle_duckdb_file() {
    row_acl_oracle(Kind::File, 0, 1);
}

#[test]
fn row_acl_oracle_ducklake() {
    row_acl_oracle(Kind::Lake, 0, 1);
}

#[test]
fn warehouse_row_acl_oracle_redshift() {
    row_acl_oracle(Kind::Redshift, 0, 1);
}

#[test]
fn warehouse_row_acl_oracle_databricks_1_of_4() {
    row_acl_oracle(Kind::Databricks, 0, 4);
}

#[test]
fn warehouse_row_acl_oracle_databricks_2_of_4() {
    row_acl_oracle(Kind::Databricks, 1, 4);
}

#[test]
fn warehouse_row_acl_oracle_databricks_3_of_4() {
    row_acl_oracle(Kind::Databricks, 2, 4);
}

#[test]
fn warehouse_row_acl_oracle_databricks_4_of_4() {
    row_acl_oracle(Kind::Databricks, 3, 4);
}

/// The table every element is read from, one each, as a platform declares them.
fn one_table(name: &str) -> &'static str {
    match name {
        "Order" | "PLACED_BY" => "lake.orders",
        "Item" | "CONTAINS" => "lake.items",
        "Payment" | "PAID_FROM" => "lake.payments",
        "HAD_EVENT" => "lake.order_events",
        other => panic!("{other}"),
    }
}

/// The policies a platform sends to a server that hides properties: beside the table axis, a
/// rule for every property a blocked table declares, under any label, and denied tables. Where
/// every virtual element names its table they answer as on a stored graph.
fn property_rules_oracle(kind: Kind) {
    let Some(mut fx) = fixture(kind) else {
        eprintln!("skipped: the source of this kind is not available");
        return;
    };
    row_acl(&mut fx, kind);
    let data = fx.config.server.data_dir.clone();
    fx.dbs = None;
    let mut lake = brainwire_virtual::catalog::load_one(&data, "lake").unwrap();
    for n in &mut lake.nodes {
        let table = serde_json::json!({"const": [one_table(&n.label)]});
        n.acl.as_mut().unwrap().sources = serde_json::from_value(table).unwrap();
    }
    for e in &mut lake.edges {
        e.sources = Some(vec![one_table(&e.rel_type).into()]);
    }
    brainwire_virtual::catalog::remove(&data, "lake").unwrap();
    brainwire_virtual::catalog::save(&data, "lake", &lake).unwrap();
    let mut def = serde_json::to_value(
        brainwire_virtual::hybrid::load(&data, "crm")
            .unwrap()
            .unwrap()
            .public(),
    )
    .unwrap();
    for l in def["links"].as_array_mut().unwrap() {
        l["sources"] = serde_json::json!([one_table(l["type"].as_str().unwrap())]);
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(&def.to_string()).unwrap();
    brainwire_virtual::hybrid::save(&data, "crm", &def).unwrap();
    let dbs = Arc::new(Databases::open_all(&fx.config).unwrap());
    let oracle = dbs.get("oracle").unwrap();
    let quoted = |l: Acl| {
        let l: Vec<_> = l.unwrap_or(&[]).iter().map(|s| format!("'{s}'")).collect();
        l.join(",")
    };
    for (_, _, label, rows) in lake_rows() {
        for (k, (id, allow)) in rows.iter().enumerate().filter(|(_, r)| r.1.is_some()) {
            let (deny, cids) = row_extra(k);
            run_stored(
                &oracle,
                &format!(
                    "CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:[{}], deny:[{}], connectorIds:[{}], sources:['{}']}})",
                    quoted(*allow),
                    quoted(deny),
                    quoted(cids),
                    one_table(label)
                ),
            );
        }
    }
    for (from, t) in [
        ("Order", "PLACED_BY"),
        ("Order", "CONTAINS"),
        ("Payment", "PAID_FROM"),
        ("Customer", "HAD_EVENT"),
    ] {
        let to = if t == "HAD_EVENT" { ":Order" } else { "" };
        let table = one_table(t);
        run_stored(
            &oracle,
            &format!("MATCH (:{from})-[r:{t}]->({to}) SET r.acl_sources = ['{table}']"),
        );
    }
    fx.dbs = Some(dbs);

    let declared: [(&str, &[&str]); 4] = [
        ("lake.orders", &["order_id", "status", "amount"]),
        ("lake.items", &["item_id", "sku"]),
        ("lake.payments", &["payment_id", "amount"]),
        ("lake.order_events", &["event_type", "at", "importance"]),
    ];
    let readers: [&[&str]; 5] = [
        &["lake.orders"],
        &["lake.order_events"],
        &["lake.items", "lake.payments"],
        &["lake.payments"],
        &["other.table"],
    ];
    let params = corpus_params();
    let (mut diffs, mut seen) = (vec![], 0);
    // Every policy on the file; on a warehouse, slower, two that differ in all they send.
    let (readers, forms): (&[&[&str]], &[&str]) = match kind {
        Kind::File => (&readers, &["block", "allow", "deny", "both"]),
        _ => (&readers[..2], &["both"]),
    };
    for blocked in readers {
        for &form in forms {
            let mut rules: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
            for (table, properties) in declared.iter().filter(|(t, _)| blocked.contains(t)) {
                for p in *properties {
                    rules.entry(p).or_default().push(table);
                }
            }
            let rules: BTreeMap<_, _> = rules
                .into_iter()
                .map(|(p, tables)| (p, serde_json::json!({ "tables": tables })))
                .collect();
            let readable: Vec<&str> = declared
                .iter()
                .map(|(t, _)| *t)
                .chain(["crm.customers"])
                .filter(|t| !blocked.contains(t))
                .collect();
            let mut policy = serde_json::json!({"principals": ["alice", "bob"]});
            if form == "allow" {
                policy["table_scope"] = serde_json::json!({"names": readable, "allow": true});
            } else if form != "deny" {
                policy["table_scope"] = serde_json::json!({"names": blocked, "allow": false});
            }
            if form == "deny" || form == "both" {
                policy["denied_tables"] = serde_json::json!(blocked);
            }
            if form != "deny" && !rules.is_empty() {
                policy["property_scope"] = serde_json::json!(rules);
            }
            let policy: ReadVisibility = serde_json::from_value(policy).unwrap();
            for q in CORPUS
                .iter()
                .chain(AGG_CORPUS)
                .chain(UNTYPED_CORPUS)
                .chain(TWO_HOP_CORPUS)
                .chain(TIMELINE_CORPUS)
            {
                let want = run(&fx, "oracle", q, &params, Some(policy.clone()))
                    .unwrap_or_else(|e| panic!("oracle {form} {blocked:?}: {q}: {e}"));
                let got = run(&fx, "crm", q, &params, Some(policy.clone()))
                    .unwrap_or_else(|e| panic!("hybrid {form} {blocked:?}: {q}: {e}"));
                seen += want.len();
                if got != want {
                    diffs.push(format!(
                        "{form} {blocked:?}: {q}\n  got  {got:?}\n  want {want:?}"
                    ));
                }
            }
        }
    }
    assert!(seen > 0, "nothing came back: the comparison proves nothing");
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}

#[test]
fn property_rules_oracle_duckdb_file() {
    property_rules_oracle(Kind::File);
}

#[test]
fn warehouse_property_rules_oracle_redshift() {
    property_rules_oracle(Kind::Redshift);
}

/// A restricted reader of a per-row ACL sends its principals with the scan, so a table larger
/// than the row cap answers it when its own rows fit: 6000 more orders without an ACL, a cap of
/// 5000. Without the prefilter the scan fetched every row and failed. Run alone by
/// `warehouse_it.sh` (the row cap is process-wide).
#[test]
fn capped_row_acl_sends_the_reader_principals() {
    for kind in [Kind::Redshift, Kind::Databricks] {
        let Some(fx) = fixture_with(kind, |c| c.server.virtual_warehouse_max_rows = 5000) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        more_orders(&fx, kind, 6000);
        let p = BTreeMap::new();
        let alice = readers()[1].1.clone();
        for q in [
            "MATCH (o:Order) RETURN count(o) AS n",
            "MATCH (o:Order) RETURN o.entity_id AS o ORDER BY o",
            "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, i.entity_id AS i ORDER BY o, i",
        ] {
            let got = run(&fx, "crm", q, &p, alice.clone())
                .unwrap_or_else(|e| panic!("{kind:?} {q}: {e}"));
            let want = run(&fx, "oracle", q, &p, alice.clone()).unwrap();
            assert_eq!(got, want, "{kind:?} {q}");
        }
        // The prefilter narrows the fetch only: the unrestricted read still hits the cap.
        assert!(run(&fx, "crm", "MATCH (o:Order) RETURN o.entity_id", &p, None).is_err());
    }
}

/// The row cap counts what a restricted reader sees, also when the warehouse cannot be sent its
/// filter whole: here it has more principals than a scan carries. 6000 orders it may not read
/// do not take the 5000 from it. Run alone by `warehouse_it.sh` (the row cap is process-wide).
#[test]
fn capped_row_acl_counts_only_what_the_reader_sees() {
    for kind in [Kind::Databricks, Kind::Redshift] {
        let Some(fx) = fixture_with(kind, |c| c.server.virtual_warehouse_max_rows = 5000) else {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return;
        };
        let p = BTreeMap::new();
        let mut alice = readers()[1].1.clone().unwrap();
        alice
            .principals
            .extend((0..100).map(|i| format!("group:{i}")));
        let queries = [
            "MATCH (o:Order) RETURN o.entity_id AS o, o.amount AS a ORDER BY o",
            "MATCH (o:Order) RETURN o",
            "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, i.entity_id AS i ORDER BY o, i",
        ];
        let ask = |q: &str| {
            run(&fx, "crm", q, &p, Some(alice.clone()))
                .unwrap_or_else(|e| panic!("{kind:?} {q}: {e}"))
        };
        let before = queries.map(ask);
        more_orders(&fx, kind, 6000);
        assert_eq!(queries.map(ask), before, "{kind:?}");
        assert!(before.iter().all(|rows| !rows.is_empty()));
    }
}

/// A restricted reader's traversal over a large virtual table costs about what an admin's
/// does: the ACL is a vectorized SQL filter inside the scan (also for a platform reader, which
/// always carries document grants), not a per-row call. 300,000 more orders, half visible to
/// alice; each query's best of three runs, restricted against unrestricted, with 2 s of slack
/// for a loaded machine (live restricted traversals hit a 59 s deadline before this).
#[test]
fn restricted_reads_of_a_large_virtual_table_cost_about_what_an_admin_read_does() {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    duckdb::Connection::open(fx._dir.path().join("lake.duckdb"))
        .unwrap()
        .execute_batch(
            "INSERT INTO orders SELECT 'b' || i, 'c' || (i % 4 + 1), 'ok', i, \
             CASE WHEN i % 2 = 0 THEN ['alice'] ELSE ['bob'] END FROM range(300000) t(i);",
        )
        .unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let alice = readers()[1].1.clone().unwrap();
    let platform = ReadVisibility {
        knowledge_grants: Some(vec![]),
        allowed_connectors: Some(vec![]),
        ..alice.clone()
    };
    let p = BTreeMap::new();
    let time = |q: &str, v: Option<ReadVisibility>| {
        (0..3)
            .map(|_| {
                let t = Instant::now();
                let rows = run(&fx, "crm", q, &p, v.clone()).unwrap_or_else(|e| panic!("{q}: {e}"));
                (t.elapsed(), rows)
            })
            .min_by_key(|(d, _)| *d)
            .unwrap()
    };
    for q in [
        "MATCH (o:Order) RETURN count(o) AS n",
        "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN c.entity_id AS c, count(o) AS n ORDER BY c",
        "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN o.entity_id AS o, c.entity_id AS c ORDER BY o LIMIT 5",
    ] {
        let (admin, _) = time(q, None);
        for (name, v) in [("alice", alice.clone()), ("platform", platform.clone())] {
            let (took, rows) = time(q, Some(v));
            if q.starts_with("MATCH (o:Order) RETURN count") {
                // alice's 7 fixture orders and half the new ones (platform: no connector entry
                // engaged on rows without provenance, so the same).
                assert_eq!(rows, ["Int(150007)"], "{name}");
            }
            eprintln!("{name}: {q}: restricted {took:?}, admin {admin:?}");
            assert!(
                took <= admin * 3 + Duration::from_secs(2),
                "{name}: {q}: restricted {took:?}, admin {admin:?}"
            );
        }
    }
}

#[path = "online_admin_tests.rs"]
mod online_admin_tests;

// ---- warehouse join and link aggregates, integer keys ------------------------------------

/// Synthetic integer-keyed tables: `(id, client_id, status)` orders, `(id, order_id, amount,
/// parcel)` payments. Client ids past 40 dangle (no stored client); payment order ids past 120
/// dangle; statuses differ by case and a trailing blank, which the stand-in's `ci` collation
/// (and Redshift's blank-insensitive comparison) calls equal. Amounts are quarters, so float
/// sums are exact in any order.
type IntOrder = (i64, Option<i64>, &'static str, f64);
type IntPayment = (i64, Option<i64>, Option<f64>, i64);

fn int_orders() -> Vec<IntOrder> {
    const STATUS: [&str; 4] = ["ok", "OK", "ok ", "late"];
    (1..=120)
        .map(|i| {
            let client = (i % 17 != 0).then_some((i * 7) % 45 + 1);
            (i, client, STATUS[(i % 4) as usize], (i % 9) as f64 * 2.25)
        })
        .collect()
}

fn int_payments() -> Vec<IntPayment> {
    (1..=300)
        .map(|i| {
            let order = (i % 23 != 0).then_some((i * 13) % 130 + 1);
            let amount = (i % 11 != 0).then_some(i as f64 * 0.25);
            (i, order, amount, i % 6 + 1)
        })
        .collect()
}

/// The tables as SQL; `schema` qualifies them, `ci` declares `status` case-insensitive.
fn int_sql(schema: &str, ci: bool) -> String {
    let opt = |v: Option<String>| v.unwrap_or_else(|| "NULL".into());
    let collate = if ci { " COLLATE ci" } else { "" };
    let mut sql = format!(
        "CREATE TABLE {schema}orders(id bigint, client_id bigint, status varchar(16){collate}, total numeric(12,2));
         CREATE TABLE {schema}payments(id bigint, order_id bigint, amount numeric(12,2), parcel integer);"
    );
    for (i, c, s, t) in int_orders() {
        sql += &format!(
            "INSERT INTO {schema}orders VALUES ({i}, {}, '{s}', {t});",
            opt(c.map(|c| c.to_string()))
        );
    }
    for (i, o, a, p) in int_payments() {
        sql += &format!(
            "INSERT INTO {schema}payments VALUES ({i}, {}, {}, {p});",
            opt(o.map(|o| o.to_string())),
            opt(a.map(|a| a.to_string()))
        );
    }
    sql
}

/// A stored `crm` graph of 40 clients (integer `id`, some only `bob` sees), a virtual graph of
/// orders and payments in `kind`'s warehouse with a table-level ACL only `alice` passes, the
/// link `PLACED_BY` by the clients' `id`, and the `oracle` graph holding all of it stored.
fn int_fixture(kind: Kind) -> Option<Fx> {
    std::env::var_os("BRAINWIRE_WAREHOUSE_IT")?;
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let schema = format!(
        "hint{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let tables = format!(r#"{{"orders":"{schema}.orders","payments":"{schema}.payments"}}"#);
    let var = |k: &str| std::env::var(k).unwrap();
    let source = if kind == Kind::Redshift {
        let sql = format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; {}",
            int_sql(&format!("{schema}."), true)
        );
        sh(
            std::process::Command::new("docker").args([
                "exec",
                "-i",
                &var("WH_PG_CONTAINER"),
                "psql",
                "-q",
                "-U",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
            ]),
            &sql,
        );
        format!(
            r#"{{"kind":"redshift","host":"127.0.0.1","port":{},"database":"postgres","user":"postgres","tables":{tables}}}"#,
            var("PGPORT")
        )
    } else {
        let file = dir.path().join("int.duckdb");
        duckdb::Connection::open(&file)
            .unwrap()
            .execute_batch(&int_sql("", false))
            .unwrap();
        let body = serde_json::json!({"path": file, "schema": schema}).to_string();
        let url = format!("http://{}/mock/load", var("WH_DATABRICKS_HOST"));
        sh(
            std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
            &body,
        );
        format!(
            r#"{{"kind":"databricks","host":"{}","warehouse_id":"wh1","schema":"hyb","tables":{tables}}}"#,
            var("WH_DATABRICKS_HOST")
        )
    };
    let acl = r#""acl":{"allow":{"const":["alice"]}}"#;
    let mapping = format!(
        r#"{{"version":"1","source":{source},"governed":true,
 "nodes":[{{"label":"Order","table":"orders","key":["id"],"properties":{{"status":"status","total":"total"}},{acl}}},
          {{"label":"Payment","table":"payments","key":["id"],"properties":{{"amount":"amount","parcel":"parcel"}},{acl}}}],
 "edges":[{{"type":"PAYS","table":"payments","key":["id"],
   "source":{{"label":"Payment","columns":["id"]}},"target":{{"label":"Order","columns":["order_id"]}}}}]}}"#
    );
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&config).unwrap();
        let crm = dbs.create("crm").unwrap();
        let oracle = dbs.create("oracle").unwrap();
        let ontology = |json: &str| -> brainwire_core::schema::GraphMapping {
            serde_json::from_str(json).unwrap()
        };
        let client = r#"{"label":"Client","properties":["id"],"indexed_fields":["id"]}"#;
        crm.apply_ontology(&ontology(&format!(
            r#"{{"version":"1","nodes":[{client}],"edges":[]}}"#
        )))
        .unwrap();
        oracle
            .apply_ontology(&ontology(&format!(
                r#"{{"version":"1","nodes":[{client},
                {{"label":"Order","properties":["status","total"]}},
                {{"label":"Payment","properties":["amount","parcel"]}}],
              "edges":[{{"type":"PLACED_BY","from":{{"label":"Order"}},"to":{{"label":"Client"}},"properties":[]}},
                       {{"type":"PAYS","from":{{"label":"Payment"}},"to":{{"label":"Order"}},"properties":[]}}]}}"#
            )))
            .unwrap();
        let mut stored = String::new();
        for c in 1..=40 {
            stored += &format!("CREATE (:Client {{entity_id:'k{c}', id:{c}}}) ");
        }
        run_stored(&crm, &stored);
        run_stored(&oracle, &stored);
        for c in (5..=40).step_by(9) {
            let call =
                format!("CALL db.setNodeAcl({{label:'Client', entityId:'k{c}', allow:['bob']}})");
            run_stored(&crm, &call);
            run_stored(&oracle, &call);
        }
        let virtual_acl = |label: &str, id: i64| {
            format!("CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:['alice']}})")
        };
        for (i, c, s, t) in int_orders() {
            run_stored(
                &oracle,
                &format!("CREATE (:Order {{entity_id:'{i}', status:'{s}', total:{t:?}}})"),
            );
            if let Some(c) = c.filter(|c| *c <= 40) {
                run_stored(
                    &oracle,
                    &format!("MATCH (o:Order {{entity_id:'{i}'}}), (c:Client {{id:{c}}}) CREATE (o)-[:PLACED_BY]->(c)"),
                );
            }
            run_stored(&oracle, &virtual_acl("Order", i));
        }
        for (i, o, a, p) in int_payments() {
            let amount = a.map_or(String::new(), |a| format!(", amount:{a:?}"));
            run_stored(
                &oracle,
                &format!("CREATE (:Payment {{entity_id:'{i}', parcel:{p}{amount}}})"),
            );
            if let Some(o) = o.filter(|o| *o <= 120) {
                run_stored(
                    &oracle,
                    &format!("MATCH (g:Payment {{entity_id:'{i}'}}), (o:Order {{entity_id:'{o}'}}) CREATE (g)-[:PAYS]->(o)"),
                );
            }
            run_stored(&oracle, &virtual_acl("Payment", i));
        }
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(
        r#"{"version":"1","attach":["lake"],"links":[
            {"type":"PLACED_BY","virtual":"lake","table":"orders","key":["id"],
             "source":{"label":"Order","columns":["id"]},
             "target":{"label":"Client","columns":["client_id"]},
             "stored_key":{"property":"id"}}]}"#,
    )
    .unwrap();
    brainwire_virtual::hybrid::save(&config.server.data_dir, "crm", &def).unwrap();
    let dbs = Arc::new(Databases::open_all(&config).unwrap());
    let attached = dbs.hybrid("crm").unwrap();
    assert!(attached.status().is_ok(), "{:?}", attached.states());
    Some(Fx {
        _dir: dir,
        config,
        dbs: Some(dbs),
        lake_writer: None,
        files: None,
        schema: Some(schema),
    })
}

/// Every query has a total `ORDER BY` or one row.
const INT_KEY_CORPUS: &[&str] = &[
    // virtual→stored: grouped at the warehouse by the link column, probed per key
    "MATCH (:Order)-[r:PLACED_BY]->(:Client) RETURN count(r) AS v",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Client) WITH c.id AS id, count(o) AS n ORDER BY n DESC, id LIMIT 5 RETURN id, n",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Client) RETURN c.id AS id, sum(o.total) AS t, count(*) AS n, max(o.total) AS m ORDER BY id",
    "MATCH (o:Order)-[:PLACED_BY]->(c:Client) WHERE o.status = 'ok' RETURN c.id AS id, count(o) AS n ORDER BY id",
    // a stored filter keeps the bind join
    "MATCH (c:Client) WHERE c.id > 30 MATCH (o:Order)-[:PLACED_BY]->(c) RETURN count(o) AS n",
    // virtual→virtual: one warehouse join
    "MATCH (:Payment)-[r:PAYS]->(:Order) RETURN count(r) AS v",
    "MATCH (g:Payment)-[:PAYS]->(o:Order) WHERE o.status IN ['ok', 'late'] RETURN o.status AS k, sum(g.amount) AS v, count(*) AS n ORDER BY k",
    "MATCH (g:Payment)-[:PAYS]->(o:Order) RETURN o.status AS k, count(DISTINCT o) AS d, count(g.amount) AS c, min(g.parcel) AS lo, max(g.amount) AS hi, avg(g.parcel) AS a ORDER BY k",
    "MATCH (g:Payment)-[:PAYS]->(o:Order) WHERE g.parcel >= 3 RETURN g.parcel AS p, sum(o.total) AS t ORDER BY p",
    // both: a virtual join under a link aggregate
    "MATCH (g:Payment)-[:PAYS]->(o:Order)-[:PLACED_BY]->(c:Client) RETURN c.id AS id, count(g) AS n, sum(g.amount) AS s ORDER BY id",
    "MATCH (g:Payment)-[:PAYS]->(o:Order)-[:PLACED_BY]->(c:Client) RETURN count(DISTINCT c) AS n",
];

/// Readers of the integer fixture: unrestricted, `alice` (sees the warehouse tables), `bob`
/// (sees the clients only he may), `mallory` (no warehouse table), and deny-all.
fn int_readers() -> Vec<(&'static str, Option<ReadVisibility>)> {
    let who = |p: &[&str]| ReadVisibility {
        allow_all: false,
        deny_all: false,
        principals: p.iter().map(|s| s.to_string()).collect(),
        allowed_connectors: None,
        open_connectors: vec![],
        entry_strict: false,
        knowledge_grants: None,
        table_scope: None,
        ..Default::default()
    };
    vec![
        ("unrestricted", None),
        ("alice", Some(who(&["alice"]))),
        ("alice-and-bob", Some(who(&["alice", "bob"]))),
        ("mallory", Some(who(&["mallory"]))),
        (
            "deny-all",
            Some(ReadVisibility {
                deny_all: true,
                ..who(&["alice"])
            }),
        ),
    ]
}

fn int_keys(kind: Kind) {
    let Some(fx) = int_fixture(kind) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
        return;
    };
    let p = BTreeMap::new();
    let mut diffs = vec![];
    let mut seen = 0;
    for (reader, v) in int_readers() {
        for q in INT_KEY_CORPUS {
            let want = run(&fx, "oracle", q, &p, v.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &p, v.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            seen += want.iter().filter(|r| !r.contains("Int(0)")).count();
            if got != want {
                diffs.push(format!("{reader}: {q}\n  got  {got:?}\n  want {want:?}"));
            }
        }
    }
    assert!(
        seen > 20,
        "nothing came back: the comparison proves nothing"
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    // The shapes went to the warehouse whole: the link aggregate as one grouped fragment
    // (no bind join), the virtual join as one statement.
    let text = explain(&fx, INT_KEY_CORPUS[0]);
    assert!(
        !text.contains("BindJoin") && text.contains("bw:a0"),
        "{text}"
    );
    // A query on the virtual side alone runs whole (EXPLAIN plans it per island).
    let before = warehouse_statements(kind).len();
    run(&fx, "crm", INT_KEY_CORPUS[5], &p, None).unwrap();
    assert!(
        warehouse_statements(kind)[before..]
            .iter()
            .any(|s| s.contains("bw:t1") && s.contains("bw:a0")),
        "the join was not sent whole"
    );
    let text = explain(&fx, INT_KEY_CORPUS[4]);
    assert!(text.contains("BindJoin"), "{text}");
}

#[test]
fn warehouse_integer_keys_push_joins_and_link_aggregates_redshift() {
    int_keys(Kind::Redshift);
}

#[test]
fn warehouse_integer_keys_push_joins_and_link_aggregates_databricks() {
    int_keys(Kind::Databricks);
}

// ---- cross-source semi joins ---------------------------------------------------------------

/// A stored node reached from two attached graphs (or twice), where the query needs only the
/// stored nodes and how often each matched. Every query has a total `ORDER BY` or one row; the
/// flag says whether it plans as a semi join (else today's path).
const SEMI_CORPUS: &[(&str, bool)] = &[
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN count(DISTINCT c) AS n", true),
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(t:Ticket) RETURN count(*) AS n, count(o) AS m, count(DISTINCT c) AS d", true),
    ("MATCH (:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN c.segment AS s, count(DISTINCT c) AS d, count(*) AS n ORDER BY s", true),
    ("MATCH (:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN DISTINCT c.name AS n ORDER BY n", true),
    ("MATCH (c:Customer) MATCH (c)<-[:PLACED_BY]-(:Order) MATCH (c)<-[:FILED_BY]-(:Ticket) RETURN min(c.name) AS a, max(c.name) AS b, count(DISTINCT c.segment) AS s", true),
    // the same source twice: a product of the counts
    ("MATCH (c:Customer) MATCH (c)<-[:PLACED_BY]-(o:Order) MATCH (c)<-[:PLACED_BY]-(o2:Order) RETURN count(*) AS n, count(DISTINCT c) AS d", true),
    // one source: DISTINCT is what rule 7 cannot fold
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN count(DISTINCT c) AS n", true),
    // pushed filters: the first island runs as an anchor, the second filters in its fragment
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(t:Ticket) WHERE o.status = 'late' RETURN count(DISTINCT c) AS n, count(*) AS m", true),
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(t:Ticket) WHERE t.severity > 1 RETURN count(DISTINCT c) AS n", true),
    // today's path: a stored filter, an island value, a multiplicity-sensitive aggregate
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) WHERE c.segment = 'retail' RETURN count(DISTINCT c) AS n", false),
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN count(DISTINCT o) AS n", false),
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN count(c.name) AS n", false),
    ("MATCH (o:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN c.name AS n ORDER BY n", false),
];

/// Every query of `corpus` equals the oracle for every reader of `readers`, and plans as a
/// semi join exactly when flagged.
fn semi_joins_match(
    fx: &Fx,
    corpus: &[(&str, bool)],
    readers: Vec<(&str, Option<ReadVisibility>)>,
) {
    let p = BTreeMap::new();
    let mut diffs = vec![];
    let mut seen = 0;
    for (reader, v) in readers {
        for (q, _) in corpus {
            let want = run(fx, "oracle", q, &p, v.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(fx, "crm", q, &p, v.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            seen += want.iter().filter(|r| !r.starts_with("Int(0)")).count();
            if got != want {
                diffs.push(format!("{reader}: {q}\n  got  {got:?}\n  want {want:?}"));
            }
        }
    }
    assert!(seen > 5, "nothing came back: the comparison proves nothing");
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    for (q, semi) in corpus {
        let text = explain(fx, q);
        assert_eq!(text.contains("SemiJoin"), *semi, "{q}: {text}");
    }
}

#[test]
fn semi_joins_across_two_attached_graphs_match_the_oracle() {
    let mut fx = fixture(Kind::File).unwrap();
    attach_desk(&mut fx);
    semi_joins_match(&fx, SEMI_CORPUS, readers());
    // Not vacuous: c1 and c3 have orders and tickets; c9's ticket and order name no stored node.
    let q = SEMI_CORPUS[1].0;
    assert_eq!(
        run(&fx, "crm", q, &BTreeMap::new(), None).unwrap(),
        ["Int(5) | Int(5) | Int(2)"]
    );
}

/// Links that key the stored node differently (entity id, a normalized email, an external id)
/// intersect by stored node, after each source's keys are probed.
#[test]
fn semi_joins_over_links_by_property_match_the_oracle() {
    let Some(mut fx) = fixture(Kind::File) else {
        return;
    };
    attach_help(&mut fx, Kind::File);
    let corpus = [
        ("MATCH (o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket) RETURN count(DISTINCT c) AS n, count(*) AS m", true),
        ("MATCH (t1:Ticket)-[:FILED_BY]->(c)<-[:ABOUT]-(t2:Ticket) RETURN count(DISTINCT c) AS n, count(*) AS m", true),
        ("MATCH (:Order)-[:PLACED_BY]->(c:Customer)<-[:FILED_BY]-(:Ticket) RETURN c.segment AS s, count(DISTINCT c) AS d ORDER BY s", true),
    ];
    semi_joins_match(&fx, &corpus, readers());
}

/// The two sources on two warehouses: orders on the PostgreSQL stand-in for Redshift, tickets on
/// the Databricks mock. Each reads its keys grouped at the source, once.
#[test]
fn warehouse_semi_joins_across_two_warehouses_match_the_oracle() {
    let Some(mut fx) = fixture(Kind::Redshift) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
        return;
    };
    attach_desk_on(&mut fx, Kind::Databricks);
    let rs = warehouse_statements(Kind::Redshift).len();
    let dbx = warehouse_statements(Kind::Databricks).len();
    semi_joins_match(&fx, SEMI_CORPUS, readers());
    let schema = fx.schema.clone().unwrap();
    let grouped = |kind: Kind, from: usize| {
        warehouse_statements(kind)[from..]
            .iter()
            .any(|s| s.contains(&schema) && s.to_uppercase().contains("GROUP BY"))
    };
    assert!(
        grouped(Kind::Redshift, rs),
        "no grouped key read on Redshift"
    );
    assert!(
        grouped(Kind::Databricks, dbx),
        "no grouped key read on Databricks"
    );
}

/// Audit M6: a restricted reader gets the source error's code with a fixed message; an
/// unrestricted one keeps the detail.
#[test]
fn a_restricted_reader_gets_no_source_error_detail() {
    let fx = fixture(Kind::File).unwrap();
    let q = "MATCH (o:Order) RETURN o.entity_id AS o, o.amount / 0 AS m ORDER BY o";
    let p = BTreeMap::new();
    let open = run(&fx, "crm", q, &p, None);
    let Err(ExecError::External { code, message }) = open else {
        panic!("{open:?}")
    };
    assert!(!message.contains("error id"), "{message}");
    let restricted = readers().into_iter().find_map(|(_, v)| v).unwrap();
    let hidden = run(&fx, "crm", q, &p, Some(restricted));
    let Err(ExecError::External {
        code: c,
        message: m,
    }) = hidden
    else {
        panic!("{hidden:?}")
    };
    assert_eq!(c, code);
    assert!(m.contains("error id") && !m.contains(&message), "{m}");
}
