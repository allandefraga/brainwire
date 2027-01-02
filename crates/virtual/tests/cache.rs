#![cfg(feature = "duckdb-engine")]
//! The local sorted cache answers exactly as the source, and only for its own snapshot.
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SETUP: &str = "
CREATE TABLE customers(customer_id BIGINT, name VARCHAR, joined DATE, seen TIMESTAMPTZ, junk VARCHAR,
    acl_allow VARCHAR[], acl_deny VARCHAR[], acl_cids VARCHAR[]);
INSERT INTO customers VALUES
 (3, NULL, '2024-03-01', '2024-03-01 10:00:00+00', 'x', ['user:b'], NULL, NULL),
 (1, 'Ana', '2023-01-05', '2023-01-05 08:30:00+00', 'x', ['user:a'], []::VARCHAR[], ['c1']),
 (5, 'Eve', NULL, NULL, 'x', NULL, NULL, NULL),
 (2, 'Zoë', '2024-07-09', '2024-07-09 23:59:59.5+00', 'x', ['user:a','user:b'], ['user:a'], ['c1']),
 (4, 'Dan', '2022-12-31', NULL, 'x', ['user:a'], NULL, ['c1']);
CREATE TABLE products(sku VARCHAR, name VARCHAR, acl_allow VARCHAR[]);
INSERT INTO products VALUES ('B-2','Bolt',['user:a']), ('A-1','Anvil',['user:a','user:b']), ('é-3','Café',['user:b']);
CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
INSERT INTO order_lines VALUES (4,1,'B-2',5), (1,1,'A-1',2), (3,2,'B-2',1), (2,1,'A-1',3), (5,4,'é-3',1), (6,9,'A-1',1);
CREATE TABLE knows(k BIGINT, a BIGINT, b BIGINT);
INSERT INTO knows VALUES (1,1,2), (2,2,4), (3,4,4), (4,3,1);
";

fn mapping(governed: bool, path: &Path) -> String {
    let acl = |cols: &str| {
        if governed {
            format!(r#","acl":{{{cols}}}"#)
        } else {
            String::new()
        }
    };
    let (c, a) = (
        acl(r#""allow":"acl_allow","deny":"acl_deny","connector_ids":"acl_cids""#),
        acl(r#""allow":"acl_allow""#),
    );
    format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path:?}}},"governed":{governed},"cache":true,
 "nodes":[
  {{"label":"Customer","table":"customers","key":["customer_id"],
    "properties":{{"name":"name","joined":"joined","seen":"seen"}}{c}}},
  {{"label":"Product","table":"products","key":["sku"],"properties":{{"name":"name"}}{a}}}],
 "edges":[{{"type":"BOUGHT","table":"order_lines","key":["line_id"],
   "source":{{"label":"Customer","columns":["customer_id"]}},
   "target":{{"label":"Product","columns":["sku"]}},
   "properties":{{"quantity":"quantity"}}}},
  {{"type":"KNOWS","table":"knows","key":["k"],
   "source":{{"label":"Customer","columns":["a"]}},
   "target":{{"label":"Customer","columns":["b"]}}}}]}}"#,
        path = path.to_string_lossy()
    )
}

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: None,
        spill: None,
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

fn run(txn: &mut VirtualTxn, q: &str) -> Vec<Vec<Out>> {
    txn.run(q, &BTreeMap::new(), &mut budget())
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .rows
}

/// EXPLAIN's `cache` flag and SQL for a new transaction.
fn explain(g: &VirtualGraph, q: &str) -> (bool, String) {
    let out = run(&mut g.begin(None).unwrap(), &format!("EXPLAIN {q}"));
    let Out::Value(Value::Str(sql)) = &out[0][3] else {
        panic!()
    };
    (out[0][4] == Out::Value(Value::Bool(true)), sql.clone())
}

fn wait_cached(g: &VirtualGraph) {
    let start = Instant::now();
    while !explain(g, "MATCH (n) RETURN n").0 {
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "cache never ready"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Rows as sorted text, without the per-run numeric ids.
fn norm(rows: Vec<Vec<Out>>) -> Vec<String> {
    fn one(o: &Out) -> String {
        match o {
            Out::Node(n) => format!("N {:?} {:?}", n.element_id, n.props),
            Out::Relationship(r) => format!(
                "R {} {:?} {:?} {:?}",
                r.element_id, r.start_element_id, r.end_element_id, r.props
            ),
            Out::List(l) => l.iter().map(one).collect::<Vec<_>>().join(","),
            o => format!("{o:?}"),
        }
    }
    let mut out: Vec<String> = rows
        .iter()
        .map(|r| r.iter().map(one).collect::<Vec<_>>().join(" | "))
        .collect();
    out.sort();
    out
}

fn pair(dir: &Path, governed: bool) -> (VirtualGraph, VirtualGraph) {
    pair_json(dir, |path| mapping(governed, path))
}

fn pair_json(dir: &Path, json: impl Fn(&Path) -> String) -> (VirtualGraph, VirtualGraph) {
    let path = dir.join("shop.duckdb");
    if !path.exists() {
        let c = duckdb::Connection::open(&path).unwrap();
        c.execute_batch(SETUP).unwrap();
    }
    let m = VirtualMapping::from_json(&json(&path)).unwrap();
    let plain = VirtualGraph::open("shop", m.clone(), &options()).unwrap();
    let cached =
        VirtualGraph::open_with_cache("shop", m, &options(), Some(&dir.join("cache"))).unwrap();
    wait_cached(&cached);
    (plain, cached)
}

const QUERIES: &[&str] = &[
    "MATCH (c:Customer {customer_id: 1}) RETURN c",
    "MATCH (c:Customer)-[r:BOUGHT]->(p:Product) RETURN c, r, p",
    "MATCH (p:Product {sku: 'A-1'})<-[r:BOUGHT]-(c) RETURN p, r, c",
    "MATCH (c:Customer {customer_id: 1})-[r1]-(m)-[r2]-(x) RETURN m, r2, x",
    "MATCH (c:Customer {customer_id: 2})-[r1]-(m)-[r2]-(x) RETURN m, r2, x ORDER BY x.entity_id, r2.entity_id LIMIT 3",
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[r:BOUGHT]->(p) RETURN c.customer_id, r, p.sku",
    "MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS n",
    "MATCH (c:Customer) WHERE c.joined >= '2024-01-01' AND c.seen < '2024-07-09T23:59:59.6Z' RETURN c.customer_id, c.joined, c.seen",
    "MATCH (n) RETURN labels(n), count(n)",
];

#[test]
fn cached_graph_returns_the_rows_of_the_source() {
    let d = tempfile::tempdir().unwrap();
    let (plain, cached) = pair(d.path(), false);
    for q in QUERIES {
        let a = norm(run(&mut plain.begin(None).unwrap(), q));
        let mut txn = cached.begin(None).unwrap();
        let b = norm(run(&mut txn, q));
        assert_eq!(a, b, "{q}");
        assert!(!a.is_empty(), "{q} returned nothing");
    }
    // An incoming hop joins the copy sorted by target, an outgoing one the copy by source.
    let (on, sql) = explain(&cached, QUERIES[2]);
    assert!(on && sql.contains("\"t:BOUGHT:order_lines\""), "{sql}");
    assert!(!sql.contains("\"s:BOUGHT:order_lines\""), "{sql}");
    let (_, sql) = explain(&cached, QUERIES[1]);
    assert!(sql.contains("\"s:BOUGHT:order_lines\""), "{sql}");
    assert!(sql.contains("\"n:customers\""), "{sql}");
    let (on, sql) = explain(&plain, QUERIES[2]);
    assert!(!on && !sql.contains("bwcache"), "{sql}");
}

/// One DuckDB file mapped with `file.schema.table` names: the build resolves them as the
/// serving instance does (the catalog is named after the file stem).
#[test]
fn single_file_with_three_part_names_gets_a_cache() {
    let d = tempfile::tempdir().unwrap();
    let (plain, cached) = pair_json(d.path(), |path| {
        let mut json = mapping(true, path);
        for t in ["customers", "products", "order_lines", "knows"] {
            json = json.replace(
                &format!(r#""table":"{t}""#),
                &format!(r#""table":"shop.main.{t}""#),
            );
        }
        json
    });
    let (on, sql) = explain(&cached, QUERIES[1]);
    assert!(
        on && sql.contains("\"s:BOUGHT:shop/main/order_lines\""),
        "{sql}"
    );
    for q in QUERIES {
        let a = norm(run(&mut plain.begin(None).unwrap(), q));
        assert_eq!(a, norm(run(&mut cached.begin(None).unwrap(), q)), "{q}");
    }
}

#[test]
fn cached_graph_filters_restricted_readers_like_the_source() {
    let d = tempfile::tempdir().unwrap();
    let (plain, cached) = pair(d.path(), true);
    let readers = [
        ReadVisibility {
            principals: vec!["user:a".into()],
            ..Default::default()
        },
        ReadVisibility {
            principals: vec!["user:a".into(), "user:b".into()],
            allowed_connectors: Some(vec!["c1".into()]),
            ..Default::default()
        },
    ];
    for v in &readers {
        for q in QUERIES {
            let a = norm(run(&mut plain.begin(Some(v)).unwrap(), q));
            let b = norm(run(&mut cached.begin(Some(v)).unwrap(), q));
            assert_eq!(a, b, "{q} {v:?}");
            // A copy is dropped by any write to the source, so a plan does not tell of it.
            let plan = |g: &VirtualGraph, v| run(&mut g.begin(v).unwrap(), &format!("EXPLAIN {q}"));
            assert_eq!(plan(&plain, Some(v)), plan(&cached, Some(v)), "{q}");
            assert_ne!(plan(&plain, None), plan(&cached, None), "{q}");
        }
    }
}

#[test]
fn cache_flag_is_a_boolean_and_off_by_default() {
    let base = r#"{"version":"1","source":{"kind":"duckdb","path":"/x.duckdb"},
        "nodes":[{"label":"A","table":"a","key":["id"]}]"#;
    assert!(
        !VirtualMapping::from_json(&format!("{base}}}"))
            .unwrap()
            .cache
    );
    assert!(
        VirtualMapping::from_json(&format!(r#"{base},"cache":true}}"#))
            .unwrap()
            .cache
    );
    assert!(VirtualMapping::from_json(&format!(r#"{base},"cache":"yes"}}"#)).is_err());
}

fn cache_files(root: &Path) -> usize {
    // Each published snapshot is a directory holding its file.
    std::fs::read_dir(root.join("people"))
        .unwrap()
        .filter(|e| e.as_ref().unwrap().path().join("cache.duckdb").exists())
        .count()
}

fn count(txn: &mut VirtualTxn) -> Out {
    run(txn, "MATCH (p:Person) RETURN count(p)")
        .remove(0)
        .remove(0)
}

/// A `files` source: adding a Parquet file is a new snapshot. The generation an open transaction
/// holds stays attached and on disk through the swap, and goes when the transaction ends.
#[test]
fn held_generation_survives_a_swap() {
    let d = tempfile::tempdir().unwrap();
    let data = d.path().join("people");
    std::fs::create_dir(&data).unwrap();
    let w = duckdb::Connection::open_in_memory().unwrap();
    let write = |n: i64, file: &str| {
        w.execute_batch(&format!(
            "COPY (SELECT range + {n} AS id, 'p' || range AS name FROM range(3)) TO '{}' (FORMAT parquet);",
            data.join(file).display()
        ))
        .unwrap();
    };
    write(0, "a.parquet");
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"people":{{"format":"parquet","path":"{}/"}}}}}},
        "cache":true,"nodes":[{{"label":"Person","table":"people","key":["id"],"properties":{{"name":"name"}}}}]}}"#,
        data.display()
    );
    let root = d.path().join("cache");
    let g = VirtualGraph::open_with_cache(
        "people",
        VirtualMapping::from_json(&json).unwrap(),
        &options(),
        Some(&root),
    )
    .unwrap();
    wait_cached(&g);
    let mut held = g.begin(None).unwrap();
    assert_eq!(count(&mut held), Out::Value(Value::Int(3)));
    write(10, "b.parquet");
    // A new snapshot: read from the source until its cache is built.
    let (on, _) = explain(&g, "MATCH (p:Person) RETURN p");
    assert!(!on);
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(6))
    );
    wait_cached(&g);
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(6))
    );
    assert_eq!(cache_files(&root), 2, "the held generation was deleted");
    assert_eq!(count(&mut held), Out::Value(Value::Int(3)));
    drop(held);
    assert_eq!(cache_files(&root), 1);
}

/// A Parquet file overwritten under the same name (`UNLOAD … ALLOWOVERWRITE`) is a new snapshot:
/// the token carries each file's size and modification time, not just its name.
#[test]
fn overwritten_parquet_file_is_a_new_snapshot() {
    let d = tempfile::tempdir().unwrap();
    let file = d.path().join("people.parquet");
    let w = duckdb::Connection::open_in_memory().unwrap();
    let write = |rows: i64, name: &str| {
        w.execute_batch(&format!(
            "COPY (SELECT range AS id, '{name}' || range AS name FROM range({rows})) TO '{}' (FORMAT parquet);",
            file.display()
        ))
        .unwrap();
    };
    write(3, "old");
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"people":{{"format":"parquet","path":"{}"}}}}}},
        "cache":true,"nodes":[{{"label":"Person","table":"people","key":["id"],"properties":{{"name":"name"}}}}]}}"#,
        file.display()
    );
    let g = VirtualGraph::open_with_cache(
        "people",
        VirtualMapping::from_json(&json).unwrap(),
        &options(),
        Some(&d.path().join("cache")),
    )
    .unwrap();
    wait_cached(&g);
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(3))
    );
    write(4, "new");
    let (on, _) = explain(&g, "MATCH (p:Person) RETURN p");
    assert!(!on, "the cache of the old file served the new one");
    let names = |g: &VirtualGraph| {
        norm(run(
            &mut g.begin(None).unwrap(),
            "MATCH (p:Person {id: 0}) RETURN p.name",
        ))
    };
    assert_eq!(names(&g), ["Value(Str(\"new0\"))"]);
    wait_cached(&g);
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(4))
    );
    assert_eq!(names(&g), ["Value(Str(\"new0\"))"]);
}

/// An https server need not send `Last-Modified`, so a cached graph cannot read https files.
#[test]
fn cache_refuses_https_files() {
    let json = r#"{"version":"1","source":{"kind":"files","tables":{"people":{"format":"parquet","path":"https://example.com/p.parquet"}}},
        "cache":true,"nodes":[{"label":"Person","table":"people","key":["id"],"properties":{}}]}"#;
    let e = VirtualMapping::from_json(json).unwrap_err().to_string();
    assert!(e.contains("\"cache\": true") && e.contains("https"), "{e}");
    VirtualMapping::from_json(&json.replace(r#""cache":true,"#, "")).unwrap();
}

/// DuckLake: a cache built at snapshot S serves only transactions pinned at S.
#[test]
fn ducklake_cache_follows_the_snapshot() {
    let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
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
         CREATE TABLE lk.people(id BIGINT, name VARCHAR); INSERT INTO lk.people VALUES (1, 'a');",
        data.display()
    ))
    .unwrap();
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"ducklake","catalog":"{meta}","data_path":"{}","snapshot":"latest"}},
        "cache":true,"nodes":[{{"label":"Person","table":"people","key":["id"],"properties":{{"name":"name"}}}}]}}"#,
        data.display()
    );
    let opts = DuckOptions {
        extension_dir: Some(ext.into()),
        ..options()
    };
    let root = dir.path().join("cache");
    let g = VirtualGraph::open_with_cache(
        "people",
        VirtualMapping::from_json(&json).unwrap(),
        &opts,
        Some(&root),
    )
    .unwrap();
    wait_cached(&g);
    let mut s1 = g.begin(None).unwrap();
    assert_eq!(count(&mut s1), Out::Value(Value::Int(1)));
    drop(s1);
    w.execute_batch("INSERT INTO lk.people VALUES (2, 'b');")
        .unwrap();
    let (on, sql) = explain(&g, "MATCH (p:Person) RETURN p");
    assert!(!on, "{sql}");
    assert!(sql.contains("AT (VERSION =>"), "{sql}");
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(2))
    );
    wait_cached(&g);
    let (on, sql) = explain(&g, "MATCH (p:Person) RETURN p");
    assert!(on && !sql.contains("AT (VERSION =>"), "{sql}");
    assert_eq!(
        count(&mut g.begin(None).unwrap()),
        Out::Value(Value::Int(2))
    );
    assert_eq!(
        norm(run(
            &mut g.begin(None).unwrap(),
            "MATCH (p:Person) RETURN p.name"
        )),
        ["Value(Str(\"a\"))", "Value(Str(\"b\"))"]
    );
}

#[test]
fn cache_copies_only_replace_the_temporal_columns_they_hold() {
    // One table is a node and an edge, and has a timestamp column no mapping uses: neither
    // copy holds it, so the ISO conversion must not name it.
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("shop.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE t(id BIGINT, a BIGINT, b BIGINT, seen TIMESTAMP, unused TIMESTAMP);
             INSERT INTO t VALUES (1,1,2,'2024-01-01 10:00:00','2020-01-01 00:00:00'),
                                  (2,2,1,'2024-01-02 11:00:00.5','2020-01-02 00:00:00');",
        )
        .unwrap();
    let json = |p: &Path| {
        format!(
            r#"{{"version":"1","source":{{"kind":"duckdb","path":{:?}}},"cache":true,
 "nodes":[{{"label":"N","table":"t","key":["id"],"properties":{{"seen":"seen"}}}}],
 "edges":[{{"type":"E","table":"t","key":["id"],
   "source":{{"label":"N","columns":["a"]}},"target":{{"label":"N","columns":["b"]}}}}]}}"#,
            p.to_string_lossy()
        )
    };
    let (plain, cached) = pair_json(d.path(), json);
    for q in [
        "MATCH (n:N)-[r:E]->(m:N) RETURN n.seen, m.seen, r.entity_id",
        "MATCH (n:N {id: 1})-[r1]-(m)-[r2]-(x) RETURN m.seen, x.seen",
    ] {
        let a = norm(run(&mut plain.begin(None).unwrap(), q));
        assert!(!a.is_empty(), "{q}");
        assert_eq!(a, norm(run(&mut cached.begin(None).unwrap(), q)), "{q}");
    }
}
