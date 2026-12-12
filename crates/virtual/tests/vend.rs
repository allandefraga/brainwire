#![cfg(feature = "duckdb-engine")]
//! Vended credentials (`unity`) against a loopback stand-in that is both the Unity Catalog API
//! and an S3 endpoint serving the Delta fixture. Hermetic: no container, no network.
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::credentials::Credentials;
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn ext_dir() -> Option<PathBuf> {
    let dir = std::env::var_os("BRAINWIRE_TEST_FILES_EXTENSION_DIR")
        .map(PathBuf::from)
        .or_else(|| Some(Path::new(&std::env::var_os("HOME")?).join(".duckdb/extensions")))
        .filter(|d| {
            ["delta", "httpfs", "aws"].iter().all(|n| {
                std::fs::read_dir(d.join("v2.0.1")).is_ok_and(|ps| {
                    ps.flatten()
                        .any(|p| p.path().join(format!("{n}.duckdb_extension")).exists())
                })
            })
        });
    if dir.is_none() {
        assert!(
            std::env::var_os("CI").is_none(),
            "BRAINWIRE_TEST_FILES_EXTENSION_DIR must be set in CI"
        );
        eprintln!("skipped: no DuckDB extension directory with delta, httpfs and aws");
    }
    dir
}

/// What the stand-in vends and refuses.
#[derive(Default)]
struct State {
    /// Key ids handed out so far (`k1`, `k2`, ...).
    vended: AtomicUsize,
    /// Key ids storage now answers with `ExpiredToken`.
    expired: Mutex<BTreeSet<String>>,
}

/// Serves `root` as bucket `lake` (path style) and the two Unity calls a `unity` source makes.
fn stand_in(root: PathBuf, ttl_s: u64) -> (String, Arc<State>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let state = Arc::new(State::default());
    let s = state.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let (root, s) = (root.clone(), s.clone());
            std::thread::spawn(move || serve(stream, &root, &s, ttl_s));
        }
    });
    (addr, state)
}

fn serve(stream: TcpStream, root: &Path, s: &State, ttl_s: u64) {
    let mut r = BufReader::new(stream.try_clone().unwrap());
    loop {
        let mut line = String::new();
        if r.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut headers = BTreeMap::new();
        loop {
            let mut h = String::new();
            r.read_line(&mut h).unwrap();
            if h.trim().is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let len = headers
            .get("content-length")
            .map_or(0, |v| v.parse().unwrap());
        let mut body = vec![0; len];
        r.read_exact(&mut body).unwrap();
        let mut parts = line.split_whitespace();
        let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
        let (status, extra, payload) = answer(method, target, &headers, root, s, ttl_s);
        let head = method == "HEAD";
        let mut w = &stream;
        let _ = write!(
            w,
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{extra}\r\n",
            payload.len()
        );
        if !head {
            let _ = w.write_all(&payload);
        }
    }
}

type Reply = (&'static str, String, Vec<u8>);

fn answer(
    method: &str,
    target: &str,
    headers: &BTreeMap<String, String>,
    root: &Path,
    s: &State,
    ttl_s: u64,
) -> Reply {
    let json = |v: serde_json::Value| ("200 OK", String::new(), v.to_string().into_bytes());
    if target.starts_with("/api/2.1/unity-catalog/tables/") {
        return json(serde_json::json!({
            "data_source_format": "DELTA", "storage_location": "s3://lake/items", "table_id": "t1"}));
    }
    if target == "/api/2.1/unity-catalog/temporary-table-credentials" {
        let n = s.vended.fetch_add(1, Ordering::SeqCst) + 1;
        let until =
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + Duration::from_secs(ttl_s);
        return json(serde_json::json!({
            "aws_temp_credentials": {"access_key_id": format!("k{n}"),
                "secret_access_key": "secret", "session_token": "token"},
            "expiration_time": until.as_millis() as u64}));
    }
    // S3: signed with the vended key id, `Credential=<key id>/<date>/...`.
    let key = headers
        .get("authorization")
        .and_then(|a| a.split("Credential=").nth(1))
        .and_then(|c| c.split('/').next())
        .unwrap_or_default();
    if s.expired.lock().unwrap().contains(key) {
        let body = "<?xml version=\"1.0\"?><Error><Code>ExpiredToken</Code>\
                    <Message>The provided token has expired.</Message></Error>";
        return ("400 Bad Request", String::new(), body.into());
    }
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let path = percent_decode(path.trim_start_matches("/lake").trim_start_matches('/'));
    if query.contains("list-type=2") {
        let prefix = query
            .split('&')
            .find_map(|kv| kv.strip_prefix("prefix="))
            .map(percent_decode)
            .unwrap_or_default();
        let mut keys = vec![];
        walk(root, root, &mut keys);
        let contents: String = keys
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(k, size)| {
                format!(
                    "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                     <ETag>\"e\"</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>"
                )
            })
            .collect();
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>lake</Name>\
             <Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
        );
        return ("200 OK", String::new(), body.into());
    }
    let Ok(bytes) = std::fs::read(root.join(&path)) else {
        let body = "<Error><Code>NoSuchKey</Code></Error>";
        return ("404 Not Found", String::new(), body.into());
    };
    let meta =
        "Last-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\nETag: \"e\"\r\nAccept-Ranges: bytes\r\n"
            .to_string();
    if method == "HEAD" {
        // Content-Length is the file's; the body is not sent.
        return ("200 OK", meta, bytes);
    }
    match headers.get("range").and_then(|r| r.strip_prefix("bytes=")) {
        Some(range) => {
            let (a, b) = range.split_once('-').unwrap();
            let a: usize = a.parse().unwrap();
            let b: usize = b
                .parse()
                .map_or(bytes.len() - 1, |b: usize| b.min(bytes.len() - 1));
            let extra = format!("{meta}Content-Range: bytes {a}-{b}/{}\r\n", bytes.len());
            ("206 Partial Content", extra, bytes[a..=b].to_vec())
        }
        None => ("200 OK", meta, bytes),
    }
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = vec![];
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// Every file under `dir` as `(key relative to root, size)`.
fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, u64)>) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            walk(root, &p, out);
        } else {
            let k = p
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            out.push((k, e.metadata().unwrap().len()));
        }
    }
    out.sort();
}

fn count(g: &VirtualGraph) -> Result<i64, String> {
    let mut budget = ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let rows = g
        .begin(None)
        .map_err(|e| e.to_string())?
        .run(
            "MATCH (i:Item) RETURN count(i)",
            &BTreeMap::new(),
            &mut budget,
        )
        .map_err(|e| e.to_string())?
        .rows;
    match &rows[0][0] {
        Out::Value(Value::Int(n)) => Ok(*n),
        v => panic!("{v:?}"),
    }
}

/// The credentials a graph holds stop working before the time they were vended for (the host
/// slept past it, a revocation): the next transaction is vended new ones and reads, instead of
/// failing with storage's `ExpiredToken` until the graph is reopened.
#[test]
fn unity_credentials_storage_refuses_are_vended_again_and_the_read_retried() {
    let Some(ext) = ext_dir() else { return };
    let root = tempfile::tempdir().unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/delta/items");
    copy_dir(&fixture, &root.path().join("items"));
    // Valid for an hour by the vendor's clock: never stale by time alone in this test.
    let (addr, state) = stand_in(root.path().to_path_buf(), 3600);
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"unity","host":"{addr}","catalog":"main",
  "tables":{{"items":"crm.items"}},"region":"us-east-1",
  "s3":{{"endpoint":"{addr}","url_style":"path","use_ssl":false}}}},
 "nodes":[{{"label":"Item","table":"items","key":["id"],"properties":{{"n":"n"}}}}]}}"#
    );
    let mut m = VirtualMapping::from_json(&json).unwrap();
    m.credentials = Some(Credentials::DatabricksToken("dapi-test".into()));
    let options = DuckOptions {
        memory_limit_mib: 256,
        threads: 2,
        extension_dir: Some(ext),
        spill: None,
    };
    let g = VirtualGraph::open("u", m, &options).unwrap();
    assert_eq!(count(&g), Ok(3));
    let first = state.vended.load(Ordering::SeqCst);
    assert_eq!(count(&g), Ok(3));
    assert_eq!(
        state.vended.load(Ordering::SeqCst),
        first,
        "still valid: kept"
    );
    // Storage now refuses every key vended so far.
    state
        .expired
        .lock()
        .unwrap()
        .extend((1..=first).map(|n| format!("k{n}")));
    assert_eq!(count(&g), Ok(3));
    assert_eq!(state.vended.load(Ordering::SeqCst), first + 1);
    // And again with the new key: the Delta version attached earlier reads with it too.
    assert_eq!(count(&g), Ok(3));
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
