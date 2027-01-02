#![cfg(feature = "duckdb-engine")]
use brainwire_core::acl::{NodeAcl, ReadVisibility, TableScope};
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, QueryMemoryPool};
use brainwire_virtual::duck::{ColumnType, DuckOptions, DuckSource};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::{SnapshotSpec, SourceSpec, VirtualMapping};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: None,
        spill: None,
    }
}

fn make_db(dir: &Path, setup: &str) -> SourceSpec {
    let path = dir.join("src.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(setup).unwrap();
    drop(c);
    SourceSpec::DuckDb { path }
}

fn no_charge(_: usize) -> Result<(), VirtualError> {
    Ok(())
}

#[test]
fn opens_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(
        dir.path(),
        "CREATE TABLE t(a INTEGER); INSERT INTO t VALUES (1);",
    );
    let src = DuckSource::open(&spec, &options()).unwrap();
    let mut txn = src.begin(None).unwrap();
    assert!(txn
        .query("INSERT INTO t VALUES (2)", &[], &mut no_charge)
        .is_err());
    let mut txn = src.begin(None).unwrap();
    assert!(txn
        .query("CREATE TABLE u(a INTEGER)", &[], &mut no_charge)
        .is_err());
    let mut txn = src.begin(None).unwrap();
    let rows = txn
        .query("SELECT count(*) FROM t", &[], &mut no_charge)
        .unwrap();
    assert_eq!(rows, vec![vec![Value::Int(1)]]);
}

#[test]
fn reads_typed_values() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(
        dir.path(),
        "CREATE TABLE t(b BOOLEAN, i BIGINT, f DOUBLE, s VARCHAR, l VARCHAR[], d DATE, ts TIMESTAMP, n INTEGER,
           tz TIMESTAMPTZ);
         INSERT INTO t VALUES (true, 7, 1.5, 'x', ['a','b'], DATE '2024-03-05', TIMESTAMP '2024-03-05 01:02:03', NULL,
           TIMESTAMPTZ '2024-03-05 01:02:03.25+02');",
    );
    let src = DuckSource::open(&spec, &options()).unwrap();
    let mut txn = src.begin(None).unwrap();
    let rows = txn
        .query(
            "SELECT b,i,f,s,l,d,ts,n,tz FROM t WHERE i = $1",
            &[Value::Int(7)],
            &mut no_charge,
        )
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::Bool(true),
            Value::Int(7),
            Value::Float(1.5),
            Value::Str("x".into()),
            Value::List(vec![Value::Str("a".into()), Value::Str("b".into())]),
            Value::Str("2024-03-05".into()),
            Value::Str("2024-03-05T01:02:03".into()),
            Value::Null,
            // A time zone value is normalised to UTC, marked `Z`.
            Value::Str("2024-03-04T23:02:03.25Z".into()),
        ]]
    );
    // `bw_iso` is the same text, in SQL.
    let iso = txn
        .query(
            "SELECT bw_iso(d), bw_iso(ts), bw_iso(tz), bw_iso(CAST(NULL AS DATE)), \
                bw_iso(TIMESTAMP_NS '2024-03-05 01:02:03.123456789') FROM t",
            &[],
            &mut no_charge,
        )
        .unwrap();
    assert_eq!(
        iso,
        vec![vec![
            Value::Str("2024-03-05".into()),
            Value::Str("2024-03-05T01:02:03".into()),
            Value::Str("2024-03-04T23:02:03.25Z".into()),
            Value::Null,
            Value::Str("2024-03-05T01:02:03.123456789".into()),
        ]]
    );
    let cols = txn.columns("t").unwrap();
    let types: Vec<_> = cols.iter().map(|(_, t)| t.clone()).collect();
    assert_eq!(
        types,
        vec![
            ColumnType::Boolean,
            ColumnType::Integer,
            ColumnType::Float,
            ColumnType::String,
            ColumnType::StringList,
            ColumnType::Temporal,
            ColumnType::Temporal,
            ColumnType::Integer,
            ColumnType::Temporal,
        ]
    );
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

/// One ACL row as the source stores it: every list and text column may be NULL, and a list may
/// hold NULL elements.
type RawList = Option<Vec<Option<String>>>;
#[derive(Debug, Clone)]
struct RawAcl {
    allow: RawList,
    deny: RawList,
    connector_ids: RawList,
    source_table: Option<String>,
    sources: RawList,
}

impl RawAcl {
    /// The row as the Rust rule reads it: a NULL `allow`, or one that is exactly `['']` once
    /// NULL elements are dropped, is a row without ACL; NULL lists are empty, NULL elements are
    /// absent and an empty `source_table` is none.
    fn node_acl(&self) -> Option<NodeAcl> {
        let list = |l: &RawList| -> Vec<String> { l.iter().flatten().flatten().cloned().collect() };

        let allow = list(&self.allow);
        if self.allow.is_none() || allow == [""] {
            let deny = list(&self.deny);
            return (!deny.is_empty()).then_some(NodeAcl {
                deny,
                ..Default::default()
            });
        }
        Some(NodeAcl {
            allow,
            deny: list(&self.deny),
            connector_ids: list(&self.connector_ids),
            source_table: self.source_table.clone().filter(|t| !t.is_empty()),
            sources: list(&self.sources),
        })
    }
}

fn check_visible(visibility: &ReadVisibility, acl: &RawAcl, doc: bool) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let src = DuckSource::open(&spec, &options()).unwrap();
    let mut txn = src.begin(Some(visibility)).unwrap();
    let text = |x: &Option<String>| x.as_ref().map_or("NULL".into(), |x| format!("'{x}'"));
    let lit = |v: &RawList| match v {
        None => "NULL::VARCHAR[]".to_string(),
        Some(v) => format!(
            "[{}]::VARCHAR[]",
            v.iter().map(text).collect::<Vec<_>>().join(",")
        ),
    };
    let args = format!(
        "{}, {}, {}, {}::VARCHAR, {}",
        lit(&acl.allow),
        lit(&acl.deny),
        lit(&acl.connector_ids),
        text(&acl.source_table),
        lit(&acl.sources)
    );
    let rows = txn
        .query(
            &format!("SELECT bw_visible({args}, {doc})"),
            &[],
            &mut no_charge,
        )
        .unwrap();
    match &rows[0][0] {
        Value::Bool(b) => *b,
        other => panic!("{other:?}"),
    }
}

fn item() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("user:a".to_string()),
        Just("user:b".to_string()),
        Just("c1".to_string()),
        Just("c2".to_string()),
        Just(String::new()),
        Just(format!("knowledge-doc:{}", "a".repeat(64))),
        Just("doc_props__x".to_string()),
        Just("s.t1".to_string()),
        Just("S.T1".to_string()),
        // Other spellings of `s.t1`: one table in canonical form.
        Just("s/t1".to_string()),
        Just(" \"S\".\"T1\" ".to_string()),
        Just("*".to_string()),
    ]
}
fn table_scope() -> impl Strategy<Value = Option<TableScope>> {
    let name = prop_oneof![
        Just("s.t1".to_string()),
        Just("s.T1".to_string()),
        Just("s/t1".to_string()),
        Just("s.t2".to_string())
    ];
    prop::option::of(
        (prop::collection::vec(name, 0..3), any::<bool>())
            .prop_map(|(names, allow)| TableScope { names, allow }),
    )
}
fn items() -> impl Strategy<Value = Vec<String>> {
    prop::collection::vec(item(), 0..4)
}
fn raw_list() -> impl Strategy<Value = RawList> {
    prop::option::of(prop::collection::vec(prop::option::of(item()), 0..4))
}
fn acl() -> impl Strategy<Value = RawAcl> {
    let allow = prop_oneof![
        3 => raw_list(),
        1 => Just(Some(vec![Some(String::new())])),
    ];
    (
        allow,
        raw_list(),
        raw_list(),
        prop::option::of(item()),
        raw_list(),
    )
        .prop_map(
            |(allow, deny, connector_ids, source_table, sources)| RawAcl {
                allow,
                deny,
                connector_ids,
                source_table,
                sources,
            },
        )
}
fn visibility() -> impl Strategy<Value = ReadVisibility> {
    (
        any::<bool>(),
        any::<bool>(),
        items(),
        prop::option::of(items()),
        items(),
        any::<bool>(),
        prop::option::of(items()),
        table_scope(),
    )
        .prop_map(
            |(
                allow_all,
                deny_all,
                principals,
                allowed_connectors,
                open_connectors,
                entry_strict,
                knowledge_grants,
                table_scope,
            )| {
                ReadVisibility {
                    allow_all,
                    deny_all,
                    principals,
                    allowed_connectors,
                    open_connectors,
                    entry_strict,
                    knowledge_grants,
                    table_scope,
                    ..Default::default()
                }
            },
        )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn visibility_function_matches_rust_rule(v in visibility(), a in acl(), doc in any::<bool>()) {
        prop_assert_eq!(check_visible(&v, &a, doc), v.is_visible(a.node_acl().as_ref(), doc));
    }

    /// Readers without document grants take the compiled SQL rule, not the Rust function.
    #[test]
    fn sql_rule_matches_rust_rule(mut v in visibility(), a in acl(), doc in any::<bool>()) {
        v.allow_all = false;
        v.deny_all = false;
        v.knowledge_grants = None;
        prop_assert_eq!(check_visible(&v, &a, doc), v.is_visible(a.node_acl().as_ref(), doc));
    }

    /// Document grants and the table axis compile to SQL too (no empty strings: those keep the
    /// Rust function), so a platform reader, which always carries grants, filters vectorized.
    #[test]
    fn sql_rule_with_grants_and_tables_matches_rust_rule(mut v in visibility(), a in acl(), doc in any::<bool>()) {
        let keep = |l: &mut Vec<String>| l.retain(|x| !x.is_empty());
        keep(&mut v.principals);
        keep(&mut v.open_connectors);
        v.allowed_connectors.iter_mut().for_each(keep);
        v.knowledge_grants.iter_mut().for_each(keep);
        prop_assert_eq!(check_visible(&v, &a, doc), v.is_visible(a.node_acl().as_ref(), doc));
    }
}

/// A row without ACL (NULL or `['']` allow) whose connector ids are all open stays hidden from
/// a restricted reader: the connector branch applies only to rows that carry an ACL.
#[test]
fn row_without_acl_ignores_its_connector_ids() {
    let v = ReadVisibility {
        principals: s(&["user:x"]),
        allowed_connectors: Some(s(&["jira"])),
        open_connectors: s(&["jira"]),
        ..Default::default()
    };
    for allow in [None, Some(vec![Some(String::new())])] {
        let a = RawAcl {
            allow,
            deny: None,
            connector_ids: Some(vec![Some("jira".into())]),
            source_table: None,
            sources: None,
        };
        assert!(!v.is_visible(a.node_acl().as_ref(), false));
        assert!(!check_visible(&v, &a, false), "{a:?}");
    }
}

#[test]
fn two_transactions_keep_their_own_visibility() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(
        dir.path(),
        "CREATE TABLE t(id INTEGER, allow VARCHAR[]);
         INSERT INTO t VALUES (1, ['user:a']), (2, ['user:b']);",
    );
    let src = DuckSource::open(&spec, &options()).unwrap();
    let vis = |p: &str| ReadVisibility {
        principals: s(&[p]),
        ..Default::default()
    };
    let (va, vb) = (vis("user:a"), vis("user:b"));
    let mut a = src.begin(Some(&va)).unwrap();
    let mut b = src.begin(Some(&vb)).unwrap();
    let sql = "SELECT id FROM t WHERE bw_visible(allow, NULL, NULL, NULL, NULL, false)";
    assert_eq!(
        a.query(sql, &[], &mut no_charge).unwrap(),
        vec![vec![Value::Int(1)]]
    );
    assert_eq!(
        b.query(sql, &[], &mut no_charge).unwrap(),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        a.query(sql, &[], &mut no_charge).unwrap(),
        vec![vec![Value::Int(1)]]
    );
}

#[test]
fn interrupt_stops_a_long_query() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let src = DuckSource::open(&spec, &options()).unwrap();
    let mut txn = src.begin(None).unwrap();
    let handle = txn.interrupt_handle();
    let start = std::time::Instant::now();
    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        handle.interrupt();
    });
    let err = txn
        .query(
            // A streaming scan: a cross join buffers, and on a fast host could hit the
            // memory limit before the interrupt lands.
            "SELECT sum(range) FROM range(1000000000000)",
            &[],
            &mut no_charge,
        )
        .unwrap_err();
    t.join().unwrap();
    assert!(matches!(err, VirtualError::Cancelled), "{err:?}");
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn spill_lets_a_sort_larger_than_memory_finish_and_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let base = dir.path().join("spill");
    let opts = |spill| DuckOptions {
        memory_limit_mib: 64,
        threads: 2,
        extension_dir: None,
        spill,
    };
    let sql = "SELECT count(*) FROM (SELECT md5(range::VARCHAR) || md5((range + 1)::VARCHAR) AS s \
               FROM range(4000000) ORDER BY s OFFSET 1)";
    let tight = DuckSource::open(&spec, &opts(None)).unwrap();
    let err = tight
        .begin(None)
        .unwrap()
        .query(sql, &[], &mut no_charge)
        .unwrap_err();
    assert!(matches!(err, VirtualError::SourceMemory(_)), "{err:?}");
    let src = DuckSource::open(&spec, &opts(Some((base.clone(), 2048)))).unwrap();
    let rows = src
        .begin(None)
        .unwrap()
        .query(sql, &[], &mut no_charge)
        .unwrap();
    assert_eq!(rows, vec![vec![Value::Int(3_999_999)]]);
    assert_eq!(std::fs::read_dir(&base).unwrap().count(), 1);
    drop(src);
    assert_eq!(std::fs::read_dir(&base).unwrap().count(), 0);
}

#[test]
fn memory_limit_is_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let tiny = DuckOptions {
        memory_limit_mib: 1,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    let src = DuckSource::open(&spec, &tiny).unwrap();
    let mut txn = src.begin(None).unwrap();
    let err = txn
        .query(
            "SELECT string_agg(CAST(i AS VARCHAR), ',') FROM range(50000000) t(i)",
            &[],
            &mut no_charge,
        )
        .unwrap_err();
    assert!(matches!(err, VirtualError::SourceMemory(_)), "{err:?}");
    assert!(
        err.to_string().contains("virtual_duckdb_memory_mib"),
        "{err}"
    );
}

#[test]
fn a_large_sort_fails_instead_of_spilling_to_disk() {
    // Spilling would write outside every limit, next to the source by default.
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let tiny = DuckOptions {
        memory_limit_mib: 16,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    let src = DuckSource::open(&spec, &tiny).unwrap();
    let mut txn = src.begin(None).unwrap();
    let err = txn
        .query(
            "SELECT max(rn) FROM (SELECT row_number() OVER (ORDER BY repeat('x', 64) || i DESC) AS rn \
             FROM range(3000000) t(i))",
            &[],
            &mut no_charge,
        )
        .unwrap_err();
    assert!(matches!(err, VirtualError::SourceMemory(_)), "{err:?}");
    let entries: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !entries.iter().any(|e| e.contains(".tmp")),
        "spilled: {entries:?}"
    );
}

#[test]
fn charge_refusal_stops_reading() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let src = DuckSource::open(&spec, &options()).unwrap();
    let mut txn = src.begin(None).unwrap();
    let mut seen = 0;
    let err = txn
        .query("SELECT i FROM range(1000) t(i)", &[], &mut |_| {
            seen += 1;
            if seen == 3 {
                Err(VirtualError::TimedOut)
            } else {
                Ok(())
            }
        })
        .unwrap_err();
    assert!(matches!(err, VirtualError::TimedOut));
    assert_eq!(seen, 3);
}

#[test]
fn a_result_larger_than_the_budget_streams_and_stops() {
    // A tiny DuckDB memory limit and a tiny budget: the result (~250 MB if built whole) must be
    // refused after the budget plus one row, without DuckDB producing more than a few chunks.
    const LIMIT: usize = 64 << 10;
    const ROWS: u64 = 2_000_000;
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let tiny = DuckOptions {
        memory_limit_mib: 16,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    let src = DuckSource::open(&spec, &tiny).unwrap();
    let mut txn = src.begin(None).unwrap();
    txn.query("CREATE TEMP SEQUENCE produced", &[], &mut no_charge)
        .unwrap();
    // Committed, so it survives the abort below.
    txn.execute("COMMIT; BEGIN TRANSACTION;").unwrap();
    let mut charged = 0usize;
    let mut largest = 0usize;
    let err = txn
        .query(
            &format!("SELECT nextval('produced'), repeat('x', 64) FROM range({ROWS})"),
            &[],
            &mut |bytes| {
                charged += bytes;
                largest = largest.max(bytes);
                if charged > LIMIT {
                    Err(VirtualError::Memory(
                        brainwire_cypher::ExecError::MemoryLimit {
                            limit: LIMIT,
                            attempted: charged,
                        },
                    ))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
    assert!(matches!(err, VirtualError::Memory(_)), "{err:?}");
    assert!(charged <= LIMIT + largest, "charged {charged}");
    // DuckDB 2.0 aborts the transaction when the stream is dropped early.
    txn.restart().unwrap();
    let rows = txn
        .query("SELECT currval('produced')", &[], &mut no_charge)
        .unwrap();
    let Value::Int(produced) = rows[0][0] else {
        panic!("{rows:?}")
    };
    eprintln!("produced {produced} of {ROWS} rows, charged {charged} bytes");
    assert!(
        (produced as u64) < ROWS / 10,
        "DuckDB produced {produced} of {ROWS} rows"
    );
}

#[test]
fn errors_are_classified_by_their_type_prefix() {
    // Only DuckDB's leading "<type> Error:" decides; words quoted later in the message do not.
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let src = DuckSource::open(&spec, &options()).unwrap();
    let run = |sql: &str| {
        let mut txn = src.begin(None).unwrap();
        txn.query(sql, &[], &mut no_charge).unwrap_err()
    };
    let e = run("SELECT CAST('interrupted: out of memory, read-only mode' AS INTEGER)");
    assert!(matches!(e, VirtualError::TypeMismatch(_)), "{e:?}");
    assert_eq!(e.code(), "Neo.ClientError.Statement.TypeError");
    let e = run("SELECT CAST(9223372036854775807 AS BIGINT) * 2");
    assert!(matches!(e, VirtualError::Arithmetic(_)), "{e:?}");
    assert_eq!(e.code(), "Neo.ClientError.Statement.ArithmeticError");
    let e = run("INSERT INTO t VALUES (1)");
    assert!(matches!(e, VirtualError::ReadOnly), "{e:?}");
    // Binder and catalog errors stay source errors here; the graph layer diagnoses them.
    let e = run("SELECT nope FROM t");
    assert!(
        matches!(&e, VirtualError::Source(m) if m.starts_with("Binder Error:")),
        "{e:?}"
    );
}

/// Bundled or linked against the official prebuilt libduckdb, the engine is DuckDB 2.0.1 with
/// parquet and json built in (the extension directory holds the others, for this version).
#[test]
fn duckdb_is_2_0_1_with_parquet_and_json_built_in() {
    let c = duckdb::Connection::open_in_memory().unwrap();
    let version: String = c
        .query_row("SELECT library_version FROM pragma_version()", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(version, "v2.0.1");
    let loaded: i64 = c
        .query_row(
            "SELECT count(*) FROM duckdb_extensions() \
             WHERE loaded AND extension_name IN ('parquet', 'json')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(loaded, 2, "parquet and json must be built in");
}

#[test]
fn ducklake_snapshot_is_pinned() {
    let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
        // CI must never turn a missing extension directory into a silent pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR must be set in CI"
        );
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let meta_file = dir.path().join("meta.sqlite");
    // A reader's open transaction must not block the writer: sqlite needs WAL for that.
    std::process::Command::new("python3")
        .args([
            "-c",
            "import sqlite3,sys; sqlite3.connect(sys.argv[1]).execute('PRAGMA journal_mode=WAL')",
        ])
        .arg(&meta_file)
        .status()
        .unwrap();
    let meta = format!("sqlite:{}", meta_file.display());
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let w = duckdb::Connection::open_in_memory().unwrap();
    w.execute_batch(&format!(
        "SET extension_directory='{ext}'; LOAD ducklake; LOAD sqlite;
         ATTACH 'ducklake:{meta}' AS lk (DATA_PATH '{}');
         CREATE TABLE lk.t(a INTEGER); INSERT INTO lk.t VALUES (1);",
        data.display()
    ))
    .unwrap();
    // DuckDB 2.0 creates catalog version 1.1; the reader below must open it (read-only).
    let version: String = w
        .query_row(
            &format!(
                "SELECT value FROM sqlite_scan('{}', 'ducklake_metadata') WHERE key = 'version'",
                meta_file.display()
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, "1.1");
    let spec = SourceSpec::DuckLake {
        catalog: meta.clone(),
        data_path: Some(data.display().to_string()),
        snapshot: SnapshotSpec::Latest,
        s3: None,
    };
    let opts = DuckOptions {
        extension_dir: Some(ext.into()),
        ..options()
    };
    let src = DuckSource::open(&spec, &opts).unwrap();
    let mut txn = src.begin(None).unwrap();
    let snap = txn.snapshot().expect("pinned snapshot");
    w.execute_batch("INSERT INTO lk.t VALUES (2);").unwrap();
    let pinned = format!("SELECT count(*) FROM t AT (VERSION => {snap})");
    assert_eq!(
        txn.query(&pinned, &[], &mut no_charge).unwrap(),
        vec![vec![Value::Int(1)]]
    );
    drop(txn);
    let mut fresh = src.begin(None).unwrap();
    assert_eq!(
        fresh
            .query("SELECT count(*) FROM t", &[], &mut no_charge)
            .unwrap(),
        vec![vec![Value::Int(2)]]
    );
    // A plan names the version, but to a restricted reader: hidden writes make new ones too.
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"ducklake","catalog":"{meta}","data_path":"{}"}},
            "nodes":[{{"label":"T","table":"t","key":["a"]}}]}}"#,
        data.display()
    );
    let graph = VirtualGraph::open("lk", VirtualMapping::from_json(&json).unwrap(), &opts).unwrap();
    let plan = |who: Option<&ReadVisibility>| {
        let mut budget = ExternalQueryBudget::begin(
            &ExecutionLimits::default(),
            &Arc::new(QueryMemoryPool::new(64 << 20)),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        let query = "EXPLAIN MATCH (t:T) RETURN t.a";
        let mut txn = graph.begin(who).unwrap();
        txn.run(query, &BTreeMap::new(), &mut budget).unwrap().rows
    };
    let reader = ReadVisibility {
        principals: vec!["ana".into()],
        ..Default::default()
    };
    let (shown, whole) = (plan(Some(&reader)), plan(None));
    w.execute_batch("INSERT INTO lk.t VALUES (3);").unwrap();
    assert_eq!(plan(Some(&reader)), shown);
    assert_ne!(plan(None), whole);
}

#[test]
fn null_allow_means_no_acl_even_with_other_fields() {
    let dir = tempfile::tempdir().unwrap();
    let spec = make_db(dir.path(), "CREATE TABLE t(a INTEGER);");
    let src = DuckSource::open(&spec, &options()).unwrap();
    for v in [
        ReadVisibility {
            principals: s(&["user:a"]),
            ..Default::default()
        },
        ReadVisibility {
            allow_all: true,
            ..Default::default()
        },
        ReadVisibility {
            principals: s(&["user:a"]),
            allowed_connectors: Some(s(&["c1"])),
            ..Default::default()
        },
    ] {
        let mut txn = src.begin(Some(&v)).unwrap();
        let rows = txn
            .query(
                "SELECT bw_visible(NULL, ['user:a'], ['c1'], 'x', ['y'], false)",
                &[],
                &mut no_charge,
            )
            .unwrap();
        assert_eq!(rows[0][0], Value::Bool(v.is_visible(None, false)));
    }
}

#[test]
fn missing_extension_dir_names_the_key_and_the_files() {
    let open = |source: &str| {
        let m = brainwire_virtual::mapping::VirtualMapping::from_json(&format!(
            r#"{{"version":"1","source":{source},
              "nodes":[{{"label":"A","table":"t","key":["id"]}}]}}"#
        ))
        .unwrap();
        DuckSource::open(&m.source, &options())
            .err()
            .unwrap()
            .to_string()
    };
    let e = open(r#"{"kind":"files","tables":{"t":{"format":"delta","path":"s3://b/t"}}}"#);
    for want in [
        "server.virtual_duckdb_extension_dir",
        "BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR",
        "delta.duckdb_extension",
        "httpfs.duckdb_extension",
        "aws.duckdb_extension",
    ] {
        assert!(e.contains(want), "{want}: {e}");
    }
    let e = open(
        r#"{"kind":"ducklake","catalog":"postgres:dbname=x","data_path":"s3://b/d/","snapshot":"latest"}"#,
    );
    for want in [
        "ducklake.duckdb_extension",
        "postgres_scanner.duckdb_extension",
        "aws.duckdb_extension",
    ] {
        assert!(e.contains(want), "{want}: {e}");
    }
    let e = open(r#"{"kind":"ducklake","catalog":"/x/m.sqlite","snapshot":"latest"}"#);
    assert!(
        !e.contains("httpfs") && e.contains("ducklake.duckdb_extension"),
        "{e}"
    );
}

#[test]
fn explicit_deny_precedes_document_grants_and_missing_allow() {
    let grant = format!("knowledge-doc:{}", "a".repeat(64));
    let mut reader = ReadVisibility {
        principals: s(&["user:x"]),
        allow_all: true,
        knowledge_grants: Some(vec![grant.clone()]),
        ..Default::default()
    };
    let mut acl = RawAcl {
        allow: Some(vec![Some(grant)]),
        deny: Some(vec![Some("user:x".into())]),
        connector_ids: None,
        source_table: None,
        sources: None,
    };
    assert!(!check_visible(&reader, &acl, true));
    reader.knowledge_grants = None;
    acl.allow = None;
    assert!(!check_visible(&reader, &acl, false));
    acl.deny = None;
    assert!(check_visible(&reader, &acl, false));
}
