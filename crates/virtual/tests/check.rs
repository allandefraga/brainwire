#![cfg(feature = "duckdb-engine")]
use brainwire_virtual::check::check_source;
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::mapping::VirtualMapping;
use std::path::Path;

fn open(dir: &Path, setup: &str, mapping: &str) -> (VirtualMapping, DuckSource) {
    let path = dir.join("src.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(setup).unwrap();
    drop(c);
    let json = mapping.replace("PATH", &path.to_string_lossy());
    let m = VirtualMapping::from_json(&json).unwrap();
    let o = DuckOptions {
        memory_limit_mib: 256,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    let s = DuckSource::open(&m.source, &o).unwrap();
    (m, s)
}

const SIMPLE: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
 "nodes":[{"label":"P","table":"p","key":["id"],"properties":{"n":"n"}}]}"#;

fn msg(r: Result<impl std::fmt::Debug, impl std::fmt::Display>) -> String {
    r.unwrap_err().to_string()
}

#[test]
fn check_reports_duplicate_keys() {
    let d = tempfile::tempdir().unwrap();
    let (m, s) = open(
        d.path(),
        "CREATE TABLE p(id INTEGER, n VARCHAR); INSERT INTO p VALUES (1,'a'),(1,'b');",
        SIMPLE,
    );
    let e = msg(check_source(&m, &s));
    assert!(e.contains("p") && e.contains("duplicate"), "{e}");
}

#[test]
fn check_counts_rows_without_a_key_and_accepts_the_source() {
    let d = tempfile::tempdir().unwrap();
    let (m, s) = open(
        d.path(),
        "CREATE TABLE p(id INTEGER, n VARCHAR); INSERT INTO p VALUES (1,'a'),(NULL,'b'),(NULL,'c');",
        SIMPLE,
    );
    let r = check_source(&m, &s).unwrap();
    assert_eq!((r.rows["p"], r.rows_without_key["P"]), (1, 2));
    assert_eq!(
        r.left_out().unwrap(),
        "rows left out (NULL in the key): P 2"
    );
    // A repeated key still refuses, beside rows without one.
    let (m, s) = open(d.path(), "INSERT INTO p VALUES (1,'d');", SIMPLE);
    assert!(msg(check_source(&m, &s)).contains("duplicate"));
}

/// An edge row is left out for its own NULL key first; a NULL end dangles, and so does an end
/// that names a node without a whole key.
#[test]
fn check_tells_edges_without_a_key_from_dangling_ones() {
    let d = tempfile::tempdir().unwrap();
    let (m, s) = open(
        d.path(),
        "CREATE TABLE p(id INTEGER); CREATE TABLE q(id INTEGER); CREATE TABLE e(id INTEGER, a INTEGER, b INTEGER);
         INSERT INTO p VALUES (1),(NULL); INSERT INTO q VALUES (10);
         INSERT INTO e VALUES (1,1,10),(2,NULL,10),(3,1,NULL),(NULL,1,10),(NULL,NULL,10);",
        GRAPH,
    );
    let r = check_source(&m, &s).unwrap();
    assert_eq!((r.rows["e"], r.rows_without_key["KNOWS"]), (3, 2));
    assert_eq!(r.dangling_edges["KNOWS"], 2);
    assert_eq!((r.rows["p"], r.rows_without_key["P"]), (1, 1));
}

#[test]
fn check_refuses_unsupported_column_type() {
    let d = tempfile::tempdir().unwrap();
    let (m, s) = open(d.path(), "CREATE TABLE p(id INTEGER, n BLOB);", SIMPLE);
    let e = msg(check_source(&m, &s));
    assert!(e.contains("p") && e.contains("n"), "{e}");
    let (m, s) = open(
        d.path(),
        "CREATE OR REPLACE TABLE p(id DOUBLE, n VARCHAR);",
        SIMPLE,
    );
    let e = msg(check_source(&m, &s));
    assert!(e.contains("p") && e.contains("id"), "{e}");
    let acl = r#"{"version":"1","governed":true,"source":{"kind":"duckdb","path":"PATH"},
     "nodes":[{"label":"P","table":"p","key":["id"],"acl":{"allow":"a"}}]}"#;
    let (m, s) = open(
        d.path(),
        "CREATE OR REPLACE TABLE p(id INTEGER, a VARCHAR);",
        acl,
    );
    let e = msg(check_source(&m, &s));
    assert!(e.contains("p") && e.contains("a"), "{e}");
    let (m, s) = open(d.path(), "CREATE OR REPLACE TABLE p(id INTEGER);", SIMPLE);
    let e = msg(check_source(&m, &s));
    assert!(e.contains("n"), "{e}");
}

const GRAPH: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
 "nodes":[{"label":"P","table":"p","key":["id"]},{"label":"Q","table":"q","key":["id"]}],
 "edges":[{"type":"KNOWS","table":"e","key":["id"],
   "source":{"label":"P","columns":["a"]},"target":{"label":"Q","columns":["b"]}}]}"#;

#[test]
fn check_counts_dangling_edges() {
    let d = tempfile::tempdir().unwrap();
    let (m, s) = open(
        d.path(),
        "CREATE TABLE p(id INTEGER); CREATE TABLE q(id INTEGER); CREATE TABLE e(id INTEGER, a INTEGER, b INTEGER);
         INSERT INTO p VALUES (1),(2); INSERT INTO q VALUES (10);
         INSERT INTO e VALUES (1,1,10),(2,2,11),(3,9,10),(4,9,11);",
        GRAPH,
    );
    let r = check_source(&m, &s).unwrap();
    assert_eq!(r.rows["p"], 2);
    assert_eq!(r.rows["q"], 1);
    assert_eq!(r.rows["e"], 4);
    assert_eq!(r.dangling_edges["KNOWS"], 3);
    assert_eq!(r.snapshot, None);
}

#[test]
fn check_accepts_composite_keys() {
    let d = tempfile::tempdir().unwrap();
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
     "nodes":[{"label":"P","table":"p","key":["a","b"]}]}"#;
    let (m, s) = open(
        d.path(),
        "CREATE TABLE p(a INTEGER, b VARCHAR); INSERT INTO p VALUES (1,'x'),(1,'y'),(2,'x');",
        json,
    );
    assert_eq!(check_source(&m, &s).unwrap().rows["p"], 3);
    let (m, s) = open(
        d.path(),
        "CREATE OR REPLACE TABLE p(a INTEGER, b VARCHAR); INSERT INTO p VALUES (1,'x'),(1,'x');",
        json,
    );
    assert!(msg(check_source(&m, &s)).contains("duplicate"));
    let (m, s) = open(
        d.path(),
        "CREATE OR REPLACE TABLE p(a INTEGER, b VARCHAR); INSERT INTO p VALUES (1,NULL),(1,NULL),(1,'x');",
        json,
    );
    let r = check_source(&m, &s).unwrap();
    assert_eq!((r.rows["p"], r.rows_without_key["P"]), (1, 2));
}

#[test]
fn check_refuses_a_repeated_pair_on_an_edge_keyed_by_its_ends() {
    let d = tempfile::tempdir().unwrap();
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
     "nodes":[{"label":"P","table":"p","key":["id"]}],
     "edges":[{"type":"K","table":"k","key":["a","b"],
       "source":{"label":"P","columns":["a"]},"target":{"label":"P","columns":["b"]}}]}"#;
    let setup = "CREATE OR REPLACE TABLE p(id INTEGER); INSERT INTO p VALUES (1),(2),(3);
                 CREATE OR REPLACE TABLE k(a INTEGER, b INTEGER);";
    let (m, s) = open(
        d.path(),
        &format!("{setup} INSERT INTO k VALUES (1,2),(2,1),(1,3);"),
        json,
    );
    assert_eq!(check_source(&m, &s).unwrap().rows["k"], 3);
    let (m, s) = open(
        d.path(),
        &format!("{setup} INSERT INTO k VALUES (1,2),(1,2);"),
        json,
    );
    assert!(msg(check_source(&m, &s)).contains("duplicate"));
}
