#![cfg(feature = "duckdb-engine")]
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::check::check_source;
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

fn ext_dir() -> Option<PathBuf> {
    let dir = std::env::var_os("BRAINWIRE_TEST_FILES_EXTENSION_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            let home = std::env::var_os("HOME")?;
            Some(Path::new(&home).join(".duckdb/extensions"))
        })
        .filter(|d| has_extension(d, "delta"));
    if dir.is_none() {
        // CI must never turn a missing extension directory into a silent pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "BRAINWIRE_TEST_FILES_EXTENSION_DIR must be set in CI"
        );
        eprintln!("skipped: no DuckDB extension directory with delta");
    }
    dir
}

/// DuckDB appends `<version>/<platform>`; any platform directory will do.
fn has_extension(dir: &Path, name: &str) -> bool {
    std::fs::read_dir(dir.join("v2.0.1")).is_ok_and(|platforms| {
        platforms
            .flatten()
            .any(|p| p.path().join(format!("{name}.duckdb_extension")).exists())
    })
}

fn options(ext: Option<PathBuf>) -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: ext,
        spill: None,
    }
}

fn no_charge(_: usize) -> Result<(), VirtualError> {
    Ok(())
}

fn count(txn: &mut brainwire_virtual::duck::SourceTxn, table: &str) -> i64 {
    match txn
        .query(
            &format!("SELECT count(*) FROM {table}"),
            &[],
            &mut no_charge,
        )
        .unwrap()[0][0]
    {
        Value::Int(i) => i,
        ref v => panic!("{v:?}"),
    }
}

const ORDERS_SQL: &str = "
CREATE TABLE customers(customer_id BIGINT, name VARCHAR, region VARCHAR, acl_allow VARCHAR[]);
INSERT INTO customers VALUES (1,'Ana','eu',['user:a']), (2,'Zoe','eu',['user:a','user:b']),
 (3,'Dan','us',['user:b']), (4,'Eve','us',['user:a']);
CREATE TABLE products(sku VARCHAR, title VARCHAR, acl_allow VARCHAR[]);
INSERT INTO products VALUES ('A','Anvil',['user:a','user:b']), ('B','Bolt',['user:a']);
CREATE TABLE bought(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
INSERT INTO bought VALUES (1,1,'A',2),(2,1,'B',3),(3,2,'A',1),(4,3,'B',5),(5,4,'A',7);
";

fn mapping(source: &str) -> String {
    format!(
        r#"{{"version":"1","source":{source},"governed":true,
 "nodes":[
  {{"label":"Customer","table":"customers","key":["customer_id"],
    "properties":{{"name":"name","region":"region"}},"acl":{{"allow":"acl_allow"}}}},
  {{"label":"Product","table":"products","key":["sku"],"properties":{{"title":"title"}},
    "acl":{{"allow":"acl_allow"}}}}],
 "edges":[{{"type":"BOUGHT","table":"bought","key":["line_id"],
   "source":{{"label":"Customer","columns":["customer_id"]}},
   "target":{{"label":"Product","columns":["sku"]}},
   "properties":{{"quantity":"quantity"}}}}]}}"#
    )
}

fn budget() -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

fn run(g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str) -> Vec<Vec<Out>> {
    let mut rows = g
        .begin(v)
        .unwrap()
        .run(q, &BTreeMap::new(), &mut budget())
        .unwrap()
        .rows;
    rows.sort_by_key(|r| format!("{r:?}"));
    rows
}

#[test]
fn files_parquet_graph_answers_like_duckdb() {
    let d = tempfile::tempdir().unwrap();
    let db = d.path().join("shop.duckdb");
    let c = duckdb::Connection::open(&db).unwrap();
    c.execute_batch(ORDERS_SQL).unwrap();
    // customers: a directory of two files with a hive partition; the others: one file each.
    let root = d.path().join("pq");
    for r in ["eu", "us"] {
        std::fs::create_dir_all(root.join(format!("customers/region={r}"))).unwrap();
        c.execute_batch(&format!(
            "COPY (SELECT customer_id, name, acl_allow FROM customers WHERE region='{r}')
             TO '{}/customers/region={r}/part.parquet' (FORMAT parquet);",
            root.display()
        ))
        .unwrap();
    }
    for t in ["products", "bought"] {
        c.execute_batch(&format!(
            "COPY {t} TO '{}/{t}.parquet' (FORMAT parquet);",
            root.display()
        ))
        .unwrap();
    }
    drop(c);
    let files = mapping(
        r#"{"kind":"files","tables":{
          "customers":{"format":"parquet","path":"pq/customers"},
          "products":{"format":"parquet","path":"pq/products.parquet"},
          "bought":{"format":"parquet","path":"pq/bou*.parquet"}}}"#,
    );
    let mut m = VirtualMapping::from_json(&files).unwrap();
    m.source = m.source.resolve_paths(d.path()).unwrap();
    let gf = VirtualGraph::open("f", m.clone(), &options(None)).unwrap();
    let plain = mapping(&format!(r#"{{"kind":"duckdb","path":"{}"}}"#, db.display()));
    let gd = VirtualGraph::open(
        "d",
        VirtualMapping::from_json(&plain).unwrap(),
        &options(None),
    )
    .unwrap();

    let s = DuckSource::open(&m.source, &options(None)).unwrap();
    let report = check_source(&m, &s).unwrap();
    assert_eq!(report.rows["customers"], 4);
    assert_eq!(report.rows["bought"], 5);

    let a = ReadVisibility {
        principals: vec!["user:a".into()],
        ..Default::default()
    };
    for (v, q) in [
        (None, "MATCH (c:Customer) RETURN count(c)"),
        (
            None,
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c.name, p.title, b.quantity",
        ),
        (
            Some(&a),
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c.name, p.title, b.quantity",
        ),
        (Some(&a), "MATCH (c:Customer) RETURN c.name"),
    ] {
        let (x, y) = (run(&gf, v, q), run(&gd, v, q));
        assert!(!x.is_empty());
        assert_eq!(x, y, "{q}");
    }
    // The hive column is a column of the table.
    assert_eq!(
        run(&gf, None, "MATCH (c:Customer) RETURN c.region").len(),
        4
    );
}

#[test]
fn files_parquet_transaction_is_pinned() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("t");
    std::fs::create_dir_all(&dir).unwrap();
    let c = duckdb::Connection::open_in_memory().unwrap();
    let write = |n: u32| {
        c.execute_batch(&format!(
            "COPY (SELECT range AS id FROM range({n})) TO '{}/p{n}.parquet' (FORMAT parquet);",
            dir.display()
        ))
        .unwrap()
    };
    write(2);
    let spec = brainwire_virtual::mapping::SourceSpec::Files {
        tables: [(
            "t".to_string(),
            brainwire_virtual::mapping::FileTable {
                format: brainwire_virtual::mapping::FileFormat::Parquet,
                path: dir.display().to_string(),
            },
        )]
        .into(),
        region: None,
        s3: None,
    };
    let src = DuckSource::open(&spec, &options(None)).unwrap();
    let mut txn = src.begin(None).unwrap();
    assert_eq!(count(&mut txn, "t"), 2);
    write(3);
    assert_eq!(count(&mut txn, "t"), 2);
    // An interrupt-style restart keeps the pinned view.
    txn.restart().unwrap();
    assert_eq!(count(&mut txn, "t"), 2);
    let mut fresh = src.begin(None).unwrap();
    assert_eq!(count(&mut fresh, "t"), 5);
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let t = to.join(e.file_name());
        if e.path().is_dir() {
            copy_dir(&e.path(), &t);
        } else {
            std::fs::copy(e.path(), t).unwrap();
        }
    }
}

#[test]
fn files_delta_reads_and_pins_version() {
    let Some(ext) = ext_dir() else { return };
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/delta");
    let d = tempfile::tempdir().unwrap();
    let table = d.path().join("items");
    copy_dir(&fixture.join("items"), &table);
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"items":{{"format":"delta","path":"{}"}}}}}},
 "nodes":[{{"label":"Item","table":"items","key":["id"],"properties":{{"n":"n"}}}}]}}"#,
        table.display()
    );
    let m = VirtualMapping::from_json(&json).unwrap();
    // Without the extension directory the source is refused, by name.
    let e = DuckSource::open(&m.source, &options(None)).err().unwrap();
    assert!(
        e.to_string().contains("virtual_duckdb_extension_dir"),
        "{e}"
    );
    let src = DuckSource::open(&m.source, &options(Some(ext.clone()))).unwrap();
    let mut txn = src.begin(None).unwrap();
    assert_eq!(count(&mut txn, "items"), 3);
    // Version 2 lands while the transaction is open.
    copy_dir(&fixture.join("v2"), &table);
    assert_eq!(count(&mut txn, "items"), 3);
    let mut fresh = src.begin(None).unwrap();
    assert_eq!(count(&mut fresh, "items"), 4);
    // Whole graph over it.
    let g = VirtualGraph::open("g", m, &options(Some(ext))).unwrap();
    assert_eq!(
        run(&g, None, "MATCH (i:Item) RETURN count(i)"),
        vec![vec![Out::Value(Value::Int(4))]]
    );
}

/// A Delta snapshot whose log could not be read whole is never used: the failure is reported,
/// and once the log is readable again every row comes back. (The extension keeps the files it
/// listed before the failure and reads only those from then on, without an error.)
#[test]
fn a_delta_log_that_failed_once_does_not_lose_rows_later() {
    let Some(ext) = ext_dir() else { return };
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/delta");
    let d = tempfile::tempdir().unwrap();
    let table = d.path().join("items");
    copy_dir(&fixture.join("items"), &table);
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"items":{{"format":"delta","path":"{}"}}}}}},
 "nodes":[{{"label":"Item","table":"items","key":["id"],"properties":{{"n":"n"}}}}]}}"#,
        table.display()
    );
    let m = VirtualMapping::from_json(&json).unwrap();
    let src = DuckSource::open(&m.source, &options(Some(ext))).unwrap();
    let first = table.join("_delta_log/00000000000000000000.json");
    let away = d.path().join("away.json");
    let rows = |txn: &mut brainwire_virtual::duck::SourceTxn| {
        txn.query("SELECT id FROM items", &[], &mut no_charge)
            .map(|rows| rows.len())
    };
    // The log cannot be read whole when the version is attached: an error, nothing kept.
    std::fs::rename(&first, &away).unwrap();
    assert!(src.begin(None).and_then(|mut t| rows(&mut t)).is_err());
    std::fs::rename(&away, &first).unwrap();
    assert_eq!(rows(&mut src.begin(None).unwrap()).unwrap(), 3);
    // A new version whose log goes away after its columns were read and before its first scan.
    copy_dir(&fixture.join("v2"), &table);
    let mut txn = src.begin(None).unwrap();
    txn.query("DESCRIBE items", &[], &mut no_charge).unwrap();
    std::fs::rename(&first, &away).unwrap();
    let during = rows(&mut txn);
    std::fs::rename(&away, &first).unwrap();
    assert!(during.is_err() || during.is_ok_and(|n| n == 4));
    drop(txn);
    assert_eq!(rows(&mut src.begin(None).unwrap()).unwrap(), 4);
}

#[test]
fn files_mapping_errors() {
    let err = |tables: &str| {
        VirtualMapping::from_json(&format!(
            r#"{{"version":"1","source":{{"kind":"files","tables":{tables}}},
              "nodes":[{{"label":"A","table":"t","key":["id"]}}]}}"#
        ))
        .unwrap_err()
        .to_string()
    };
    let e = err(r#"{"t":{"format":"csv","path":"/x"}}"#);
    assert!(e.contains("csv"), "{e}");
    let e = err(r#"{"t":{"format":"parquet","path":"ftp://h/x"}}"#);
    assert!(
        e.contains("unsupported path scheme") && e.contains("ftp"),
        "{e}"
    );
    let e = err(r#"{"t-1":{"format":"parquet","path":"/x"}}"#);
    assert!(e.contains("t-1") && e.contains("identifier"), "{e}");
    let e = err("{}");
    assert!(e.contains("between 1 and 1000"), "{e}");
    let e = err(r#"{"u":{"format":"parquet","path":"/x"}}"#);
    assert!(e.contains("not declared"), "{e}");
}

#[test]
fn files_path_rules() {
    let err = |table: &str| {
        VirtualMapping::from_json(&format!(
            r#"{{"version":"1","source":{{"kind":"files","tables":{{"x":{table}}}}},
              "nodes":[{{"label":"A","table":"x","key":["id"]}}]}}"#
        ))
        .unwrap_err()
        .to_string()
    };
    for t in [
        r#"{"format":"delta","path":"https://h/t"}"#,
        r#"{"format":"parquet","path":"https://h/dir/"}"#,
        r#"{"format":"parquet","path":"https://h/*.parquet"}"#,
    ] {
        let e = err(t);
        assert!(
            e.contains(r#"table "x""#) && e.contains("one Parquet file"),
            "{e}"
        );
    }
    for t in [
        r#"{"format":"delta","path":"/d/a[1]/t"}"#,
        r#"{"format":"parquet","path":"s3://b/a*/"}"#,
    ] {
        let e = err(t);
        assert!(
            e.contains(r#"table "x""#) && e.contains("cannot contain"),
            "{e}"
        );
    }
    // A glob path keeps working; one https file is accepted.
    err_free(r#"{"format":"parquet","path":"/d/a*.parquet"}"#);
    err_free(r#"{"format":"parquet","path":"https://h/f.parquet"}"#);
}

fn err_free(table: &str) {
    VirtualMapping::from_json(&format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"x":{table}}}}},
          "nodes":[{{"label":"A","table":"x","key":["id"]}}]}}"#
    ))
    .unwrap();
}

#[test]
fn files_s3_opens_without_credentials() {
    let Some(ext) = ext_dir() else { return };
    if !has_extension(&ext, "aws") {
        eprintln!("skipped: no aws extension");
        return;
    }
    // Run in a child with AWS_* removed: the test process env is shared.
    if std::env::var_os("BW_CHILD").is_none() {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "files_s3_opens_without_credentials",
            "--exact",
            "--nocapture",
        ])
        .env("BW_CHILD", "1");
        for (k, _) in std::env::vars() {
            if k.starts_with("AWS_") {
                cmd.env_remove(k);
            }
        }
        assert!(cmd.status().unwrap().success());
        return;
    }
    let spec = VirtualMapping::from_json(
        r#"{"version":"1","source":{"kind":"files","region":"us-east-1",
          "tables":{"x":{"format":"parquet","path":"s3://bucket/x/"}}},
          "nodes":[{"label":"A","table":"x","key":["id"]}]}"#,
    )
    .unwrap();
    let src = DuckSource::open(&spec.source, &options(Some(ext))).unwrap();
    // Missing credentials surface when the table is read.
    assert!(src.begin(None).is_err());
}
