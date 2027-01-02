//! Virtual graphs end to end: the `vgraph` CLI and Bolt sessions against a spawned server.
#![cfg(feature = "virtual-duckdb-engine")]
use brainwire_bolt::{
    chunk::encode_message,
    handshake::MAGIC,
    packstream::{pack, unpack, PackValue},
};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(root: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_brainwire"));
    c.current_dir(root);
    for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("BRAINWIRE_")) {
        c.env_remove(key);
    }
    c.env("BRAINWIRE_SERVER_DATA_DIR", root.join("data"))
        .env("BRAINWIRE_SERVER_DEFAULT_DATABASE", "default")
        .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
        .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB")
        .env("BRAINWIRE_MEMORY_QUERY", "64MiB");
    c
}

fn run(root: &Path, args: &[&str]) -> Output {
    command(root).args(args).output().unwrap()
}

fn ok(out: Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn source(path: &Path, sql: &str) {
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

const CUSTOMERS: &str = "
CREATE TABLE customers(customer_id BIGINT, name VARCHAR, acl_allow VARCHAR[]);
INSERT INTO customers VALUES (1,'Ana',['user:a']), (2,'Bo',['user:b']), (3,'Cy',['user:a','user:b']);
CREATE VIEW slow AS SELECT i AS id, i AS n, ['user:a'] AS acl_allow FROM range(10) t(i);";

fn mapping(db: &Path, with_slow: bool) -> String {
    let slow = if with_slow {
        r#",{"label":"Slow","table":"slow","key":["id"],"properties":{"n":"n"},"acl":{"allow":"acl_allow"}}"#
    } else {
        ""
    };
    format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path}}},"governed":true,
 "nodes":[{{"label":"Customer","table":"customers","key":["customer_id"],
   "properties":{{"name":"name"}},"acl":{{"allow":"acl_allow"}}}}{slow}],"edges":[]}}"#,
        path = serde_json::to_string(&db.display().to_string()).unwrap()
    )
}

/// A DuckDB source plus its stored virtual graph `name`.
fn create_graph(root: &Path, name: &str, with_slow: bool) -> std::path::PathBuf {
    let db = root.join(format!("{name}.duckdb"));
    source(&db, CUSTOMERS);
    let file = root.join(format!("{name}.json"));
    std::fs::write(&file, mapping(&db, with_slow)).unwrap();
    ok(run(
        root,
        &[
            "vgraph",
            "create",
            name,
            "--mapping",
            file.to_str().unwrap(),
        ],
    ));
    db
}

fn serve(root: &Path, extra: &[(&str, String)]) -> (Server, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    let mut cmd = command(root);
    cmd.arg("serve").env("BRAINWIRE_SERVER_LISTEN", &address);
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let mut server = Server(
        cmd.stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(&address).is_err() {
        assert!(server.0.try_wait().unwrap().is_none(), "server exited");
        assert!(Instant::now() < deadline, "server did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    (server, address)
}

struct Bolt(TcpStream);
impl Bolt {
    fn connect(address: &str, token: Option<&str>) -> Self {
        let mut stream = TcpStream::connect(address).unwrap_or_else(|e| {
            let from = Instant::now();
            while from.elapsed() < Duration::from_secs(10) {
                if TcpStream::connect(address).is_ok() {
                    panic!("DIAG {address}: {e}; it came up {:?} later", from.elapsed());
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            panic!("DIAG {address}: {e}; it never came back");
        });
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let mut greeting = [0; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        stream.write_all(&greeting).unwrap();
        let mut version = [0; 4];
        stream.read_exact(&mut version).unwrap();
        let mut client = Self(stream);
        client.control(0x01, vec![PackValue::Map(vec![])]);
        let auth = match token {
            Some(principal) => vec![
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::String(principal.into())),
                ("credentials".into(), PackValue::String("a".repeat(64))),
            ],
            None => vec![("scheme".into(), PackValue::String("none".into()))],
        };
        client.control(0x6a, vec![PackValue::Map(auth)]);
        client
    }
    fn send(&mut self, tag: u8, fields: Vec<PackValue>) {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        self.0.write_all(&encode_message(&payload)).unwrap();
    }
    fn receive(&mut self) -> PackValue {
        let mut body = Vec::new();
        loop {
            let mut header = [0; 2];
            self.0.read_exact(&mut header).unwrap();
            let size = usize::from(u16::from_be_bytes(header));
            if size == 0 && !body.is_empty() {
                return unpack(&mut body.as_slice()).unwrap();
            }
            let start = body.len();
            body.resize(start + size, 0);
            self.0.read_exact(&mut body[start..]).unwrap();
        }
    }
    fn control(&mut self, tag: u8, fields: Vec<PackValue>) {
        self.send(tag, fields);
        assert!(matches!(
            self.receive(),
            PackValue::Struct { tag: 0x70, .. }
        ));
    }
    fn begin(&mut self, db: &str, visibility: Option<PackValue>) {
        let mut extra = vec![("db".into(), PackValue::String(db.into()))];
        if let Some(v) = visibility {
            extra.push((
                "tx_metadata".into(),
                PackValue::Map(vec![("brainwire_visibility".into(), v)]),
            ));
        }
        self.control(0x11, vec![PackValue::Map(extra)]);
    }
    fn commit(&mut self) {
        self.control(0x12, vec![]);
    }
    /// RUN then PULL inside the open transaction (or autocommit with `extra`).
    fn query(
        &mut self,
        text: &str,
        extra: Vec<(String, PackValue)>,
    ) -> Result<Vec<Vec<PackValue>>, PackValue> {
        self.send(
            0x10,
            vec![
                PackValue::String(text.into()),
                PackValue::Map(vec![]),
                PackValue::Map(extra),
            ],
        );
        match self.receive() {
            PackValue::Struct { tag: 0x70, .. } => {}
            PackValue::Struct {
                tag: 0x7f,
                mut fields,
            } => return Err(fields.remove(0)),
            other => panic!("RUN {text}: {other:?}"),
        }
        self.send(0x3f, vec![PackValue::Map(vec![])]);
        let mut rows = Vec::new();
        loop {
            match self.receive() {
                PackValue::Struct {
                    tag: 0x71,
                    mut fields,
                } => match fields.remove(0) {
                    PackValue::List(row) => rows.push(row),
                    other => panic!("invalid record: {other:?}"),
                },
                PackValue::Struct { tag: 0x70, .. } => return Ok(rows),
                PackValue::Struct {
                    tag: 0x7f,
                    mut fields,
                } => return Err(fields.remove(0)),
                other => panic!("PULL {text}: {other:?}"),
            }
        }
    }
    /// Autocommit read of a named graph.
    fn read(&mut self, db: &str, text: &str) -> Result<Vec<Vec<PackValue>>, PackValue> {
        self.query(text, vec![("db".into(), PackValue::String(db.into()))])
    }
}

fn code(failure: &PackValue) -> String {
    match failure.get("code") {
        Some(PackValue::String(code)) => code.clone(),
        other => panic!("no code: {other:?}"),
    }
}

fn names(rows: Vec<Vec<PackValue>>) -> Vec<String> {
    rows.into_iter()
        .map(|row| match &row[0] {
            PackValue::String(s) => s.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn create_status_drop_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let created = {
        let db = root.join("shop.duckdb");
        source(&db, CUSTOMERS);
        std::fs::write(root.join("shop.json"), mapping(&db, false)).unwrap();
        ok(run(
            root,
            &["vgraph", "create", "shop", "--mapping", "shop.json"],
        ))
    };
    assert!(created.contains("shop"), "{created}");
    assert!(created.contains("customers"), "{created}");
    let status: serde_json::Value =
        serde_json::from_str(&ok(run(root, &["vgraph", "status", "--json"]))).unwrap();
    assert_eq!(status[0]["name"], "shop");
    assert_eq!(status[0]["status"], "ok");
    assert_eq!(status[0]["report"]["rows"]["customers"], 3);
    ok(run(root, &["vgraph", "status", "shop"]));
    ok(run(root, &["vgraph", "drop", "shop"]));
    assert!(!run(root, &["vgraph", "status", "shop"]).status.success());
    assert!(!run(root, &["vgraph", "drop", "shop"]).status.success());
}

#[test]
fn a_draft_is_what_create_takes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    source(
        &root.join("crm.duckdb"),
        "CREATE TABLE customers AS SELECT i AS id, 'n' || i AS name, 's' AS api_token
           FROM range(5) t(i);
         CREATE TABLE orders AS SELECT i AS id, i % 5 AS customer_id FROM range(20) t(i);",
    );
    let out = run(root, &["vgraph", "draft", "crm.duckdb"]);
    let notes = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        notes.contains("high confidence: (:Order)-[:CUSTOMER]->(:Customer)"),
        "{notes}"
    );
    assert!(notes.contains("skipped customers.api_token"), "{notes}");
    std::fs::write(root.join("crm.json"), ok(out)).unwrap();
    // Nothing was stored.
    assert!(!root.join("data/.vgraphs").join("crm.json").exists());
    assert!(!ok(run(root, &["vgraph", "list"])).contains("crm"));
    ok(run(
        root,
        &["vgraph", "create", "crm", "--mapping", "crm.json"],
    ));
    let status = ok(run(root, &["vgraph", "status", "crm", "--json"]));
    assert!(
        status.contains("\"CUSTOMER\":0") || status.contains("\"CUSTOMER\": 0"),
        "{status}"
    );
}

#[test]
fn create_refuses_invalid_mapping_and_name_clash() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = root.join("shop.duckdb");
    source(&db, CUSTOMERS);
    let bad = mapping(&db, false).replace("\"customers\"", "\"missing_table\"");
    std::fs::write(root.join("bad.json"), bad).unwrap();
    assert!(
        !run(root, &["vgraph", "create", "shop", "--mapping", "bad.json"])
            .status
            .success()
    );
    std::fs::write(root.join("good.json"), mapping(&db, false)).unwrap();
    ok(run(root, &["db", "create", "stored"]));
    assert!(!run(
        root,
        &["vgraph", "create", "stored", "--mapping", "good.json"]
    )
    .status
    .success());
    assert!(!run(
        root,
        &["vgraph", "create", "default", "--mapping", "good.json"]
    )
    .status
    .success());
    let status = ok(run(root, &["vgraph", "status", "--json"]));
    assert_eq!(status.trim(), "[]");
}

#[test]
fn db_create_refuses_a_virtual_graph_name() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    create_graph(root, "shop", false);
    let out = run(root, &["db", "create", "shop"]);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("virtual graph"),
        "{out:?}"
    );
    assert!(!root.join("data/shop").exists());
    ok(run(root, &["db", "create", "other"]));
}

#[test]
fn create_stores_absolute_source_paths() {
    // `serve` may start in another directory than `vgraph create` ran in.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    source(&root.join("shop.duckdb"), CUSTOMERS);
    let relative = mapping(Path::new("shop.duckdb"), false);
    std::fs::write(root.join("shop.json"), relative).unwrap();
    ok(run(
        root,
        &["vgraph", "create", "shop", "--mapping", "shop.json"],
    ));
    let saved: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("data/.vgraphs/shop.json")).unwrap(),
    )
    .unwrap();
    let expected = std::fs::canonicalize(root.join("shop.duckdb")).unwrap();
    assert_eq!(
        saved["source"]["path"],
        expected.display().to_string(),
        "{saved}"
    );
}

#[test]
fn bolt_reads_virtual_nodes() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    let rows = bolt
        .read("shop", "MATCH (c:Customer) RETURN c.name ORDER BY c.name")
        .unwrap();
    assert_eq!(names(rows), ["Ana", "Bo", "Cy"]);
}

#[test]
fn bolt_reads_a_result_larger_than_the_query_pool() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("big.duckdb");
    source(
        &db,
        "CREATE TABLE customers AS SELECT i AS customer_id, repeat('x', 64) AS name,
           ['user:a'] AS acl_allow FROM range(50000) t(i);",
    );
    let file = dir.path().join("big.json");
    std::fs::write(&file, mapping(&db, false)).unwrap();
    ok(run(
        dir.path(),
        &[
            "vgraph",
            "create",
            "big",
            "--mapping",
            file.to_str().unwrap(),
        ],
    ));
    // 50,000 whole nodes reserve well over 8 MiB at once; pages of 1000 fit.
    let (_server, address) = serve(
        dir.path(),
        &[("BRAINWIRE_MEMORY_QUERY", "8MiB".to_string())],
    );
    let mut bolt = Bolt::connect(&address, None);
    let rows = bolt.read("big", "MATCH (c:Customer) RETURN c").unwrap();
    assert_eq!(rows.len(), 50_000);
    let rows = bolt
        .read(
            "big",
            "MATCH (c:Customer) RETURN c.customer_id ORDER BY c.customer_id",
        )
        .unwrap();
    let ids: Vec<i64> = rows
        .iter()
        .map(|row| match row[..] {
            [PackValue::Int(id)] => id,
            _ => panic!("{row:?}"),
        })
        .collect();
    assert_eq!(ids, (0..50_000).collect::<Vec<_>>());
}

/// One file per element, the table behind a view in another schema: the layout a
/// per-element exporter writes. The view must bind inside its own file once attached.
fn element_file(dir: &Path, name: &str, columns: &str, rows: &str) {
    source(
        &dir.join(format!("{name}.duckdb")),
        &format!(
            "CREATE SCHEMA w; CREATE TABLE w.data({columns}); INSERT INTO w.data VALUES {rows};
             CREATE SCHEMA graph; CREATE VIEW graph.\"{name}\" AS SELECT * FROM w.data;"
        ),
    );
}

#[test]
fn directory_source_attaches_each_file() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let parts = root.join("parts");
    std::fs::create_dir(&parts).unwrap();
    element_file(
        &parts,
        "n_Person",
        "entity_id VARCHAR, name VARCHAR",
        "('p1','Ana'), ('p2','Bo'), ('p3','Cy')",
    );
    element_file(
        &parts,
        "e_KNOWS__Person__Person",
        "edge_id VARCHAR, from_id VARCHAR, to_id VARCHAR",
        "('k1','p1','p2'), ('k2','p2','p3')",
    );
    std::fs::write(parts.join("notes.txt"), "not a database").unwrap();
    let mapping = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path}}},
 "nodes":[{{"label":"Person","table":"n_Person.graph.n_Person","key":["entity_id"],
   "properties":{{"name":"name"}}}}],
 "edges":[{{"type":"KNOWS","table":"e_KNOWS__Person__Person.graph.e_KNOWS__Person__Person",
   "key":["edge_id"],"source":{{"label":"Person","columns":["from_id"]}},
   "target":{{"label":"Person","columns":["to_id"]}}}}]}}"#,
        path = serde_json::to_string(&parts.display().to_string()).unwrap()
    );
    std::fs::write(root.join("parts.json"), mapping).unwrap();
    ok(run(
        root,
        &["vgraph", "create", "parts", "--mapping", "parts.json"],
    ));
    let (_server, address) = serve(root, &[]);
    let mut bolt = Bolt::connect(&address, None);
    let rows = bolt
        .read(
            "parts",
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name + '>' + b.name AS pair ORDER BY pair",
        )
        .unwrap();
    assert_eq!(names(rows), ["Ana>Bo", "Bo>Cy"]);

    let empty = root.join("empty");
    std::fs::create_dir(&empty).unwrap();
    let none = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path}}},
 "nodes":[{{"label":"Person","table":"n_Person.graph.n_Person","key":["entity_id"]}}]}}"#,
        path = serde_json::to_string(&empty.display().to_string()).unwrap()
    );
    std::fs::write(root.join("empty.json"), none).unwrap();
    let out = run(
        root,
        &["vgraph", "create", "empty", "--mapping", "empty.json"],
    );
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no .duckdb files"),
        "{out:?}"
    );
}

#[test]
fn bolt_write_is_not_supported() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    let failure = bolt
        .read("shop", "CREATE (:Customer {name:'Dee'})")
        .unwrap_err();
    assert_eq!(code(&failure), "Neo.ClientError.Statement.NotSupported");
}

fn delegate_policy(root: &Path) -> (String, String) {
    std::fs::write(
        root.join("policy.json"),
        r#"{"principals":[{"id":"delegate","token_sha256":"ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb","graphs":{"shop":"read"},"instance_admin":false,"visibility_delegate":true}]}"#,
    )
    .unwrap();
    (
        "BRAINWIRE_SERVER_AUTH_FILE".into(),
        root.join("policy.json").display().to_string(),
    )
}

fn visible_to(principal: &str) -> PackValue {
    PackValue::Map(vec![(
        "principals".into(),
        PackValue::List(vec![PackValue::String(principal.into())]),
    )])
}

#[test]
fn two_principals_in_parallel_see_their_own_rows() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (key, value) = delegate_policy(dir.path());
    let (_server, address) = serve(dir.path(), &[(&key, value)]);
    let mut a = Bolt::connect(&address, Some("delegate"));
    let mut b = Bolt::connect(&address, Some("delegate"));
    a.begin("shop", Some(visible_to("user:a")));
    b.begin("shop", Some(visible_to("user:b")));
    let q = "MATCH (c:Customer) RETURN c.name ORDER BY c.name";
    // Interleaved: each answer reflects only its own transaction's visibility.
    assert_eq!(names(a.query(q, vec![]).unwrap()), ["Ana", "Cy"]);
    assert_eq!(names(b.query(q, vec![]).unwrap()), ["Bo", "Cy"]);
    assert_eq!(names(a.query(q, vec![]).unwrap()), ["Ana", "Cy"]);
    a.commit();
    b.commit();
    // A delegate that omits visibility is denied, as on a stored graph.
    let mut c = Bolt::connect(&address, Some("delegate"));
    assert!(c.read("shop", q).is_err());
}

#[test]
fn bolt_timeout_interrupts() {
    let dir = tempfile::tempdir().unwrap();
    let db = create_graph(dir.path(), "shop", true);
    // Slow only once serving: creating the graph validated the fast definition.
    source(
        &db,
        "CREATE OR REPLACE VIEW slow AS
         SELECT 1 AS id, sum(a.i * b.i) AS n, ['user:a'] AS acl_allow FROM range(300000) a(i), range(30000) b(i);",
    );
    let (_server, address) = serve(
        dir.path(),
        &[("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS", "300".into())],
    );
    let mut bolt = Bolt::connect(&address, None);
    let started = Instant::now();
    let failure = bolt.read("shop", "MATCH (s:Slow) RETURN s.n").unwrap_err();
    assert_eq!(
        code(&failure),
        "Neo.ClientError.Statement.ExecutionTimedOut"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    // The session recovers and the next query is not interrupted.
    bolt.control(0x0f, vec![]);
    assert_eq!(
        names(
            bolt.read("shop", "MATCH (c:Customer) RETURN c.name ORDER BY c.name")
                .unwrap()
        ),
        ["Ana", "Bo", "Cy"]
    );
}

#[test]
fn missing_source_does_not_block_other_graphs() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let lost = create_graph(root, "lost", false);
    create_graph(root, "shop", false);
    std::fs::remove_file(&lost).unwrap();
    // A failed source makes `status` exit 1 but still print the report.
    let out = run(root, &["vgraph", "status", "--json"]);
    assert!(!out.status.success());
    let status: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let state = |name: &str| {
        status
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap()["status"]
            .clone()
    };
    assert_eq!(state("lost"), "failed");
    assert_eq!(state("shop"), "ok");
    let (_server, address) = serve(root, &[]);
    let mut bolt = Bolt::connect(&address, None);
    assert_eq!(
        names(
            bolt.read("shop", "MATCH (c:Customer) RETURN c.name ORDER BY c.name")
                .unwrap()
        )
        .len(),
        3
    );
    let failure = bolt
        .read("lost", "MATCH (c:Customer) RETURN c.name")
        .unwrap_err();
    assert_eq!(code(&failure), "Neo.ClientError.Database.DatabaseNotFound");
}

#[test]
fn stored_graphs_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    ok(run(dir.path(), &["db", "create", "stored"]));
    let listed = ok(run(dir.path(), &["db", "list"]));
    assert!(listed.lines().any(|l| l == "stored"), "{listed}");
    assert!(
        !listed.contains("vgraphs") && !listed.contains("shop"),
        "{listed}"
    );
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    let rows = bolt.read("stored", "RETURN 1 AS one").unwrap();
    assert_eq!(rows, vec![vec![PackValue::Int(1)]]);
    let rows = bolt.read("default", "RETURN 2 AS two").unwrap();
    assert_eq!(rows, vec![vec![PackValue::Int(2)]]);
}

/// The longest operator chains the parser accepts fail as one query, never as the process.
#[test]
fn a_deeply_nested_query_does_not_end_the_server() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (mut server, address) = serve(dir.path(), &[]);
    for (operand, operator) in [("'a'", "+"), ("c.name = 'a'", " OR "), ("c.name", " + ")] {
        let chain = vec![operand; 1000].join(operator);
        let filter = if operator == " OR " {
            chain
        } else {
            format!("c.name = {chain}")
        };
        let mut bolt = Bolt::connect(&address, None);
        let outcome = bolt.read(
            "shop",
            &format!("MATCH (c:Customer) WHERE {filter} RETURN count(c)"),
        );
        if let Err(failure) = outcome {
            assert_ne!(code(&failure), "");
        }
        assert!(server.0.try_wait().unwrap().is_none(), "server exited");
    }
    let mut bolt = Bolt::connect(&address, None);
    assert!(!names(
        bolt.read("shop", "MATCH (c:Customer) RETURN c.name")
            .unwrap()
    )
    .is_empty());
}

#[test]
fn virtual_graph_requires_a_grant() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    // The principal may read `default` only; `shop` is another graph.
    std::fs::write(
        dir.path().join("policy.json"),
        r#"{"principals":[{"id":"reader","token_sha256":"ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb","graphs":{"default":"read"},"instance_admin":false}]}"#,
    )
    .unwrap();
    let (_server, address) = serve(
        dir.path(),
        &[(
            "BRAINWIRE_SERVER_AUTH_FILE",
            dir.path().join("policy.json").display().to_string(),
        )],
    );
    let mut bolt = Bolt::connect(&address, Some("reader"));
    let failure = bolt
        .read("shop", "MATCH (c:Customer) RETURN c.name")
        .unwrap_err();
    assert_eq!(code(&failure), "Neo.ClientError.Security.Forbidden");
}

#[test]
fn db_memory_reports_the_server_pool_to_administrators_only() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let principal = |id: &str, admin: bool| {
        format!(
            r#"{{"id":"{id}","token_sha256":"ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb","graphs":{{"default":"read","shop":"read"}},"instance_admin":{admin}}}"#
        )
    };
    std::fs::write(
        dir.path().join("policy.json"),
        format!(
            r#"{{"principals":[{},{}]}}"#,
            principal("admin", true),
            principal("reader", false)
        ),
    )
    .unwrap();
    let (_server, address) = serve(
        dir.path(),
        &[(
            "BRAINWIRE_SERVER_AUTH_FILE",
            dir.path().join("policy.json").display().to_string(),
        )],
    );
    let q = "CALL db.memory() YIELD poolLimitBytes, poolRejections RETURN poolLimitBytes, poolRejections";
    // One pool serves both kinds of graph.
    let mut admin = Bolt::connect(&address, Some("admin"));
    let stored = admin.read("default", q).unwrap();
    let virtual_rows = admin.read("shop", q).unwrap();
    assert!(
        matches!(virtual_rows[0][0], PackValue::Int(n) if n > 0),
        "{virtual_rows:?}"
    );
    assert_eq!(virtual_rows, stored);
    let mut reader = Bolt::connect(&address, Some("reader"));
    let stored = reader.read("default", q).unwrap_err();
    reader.control(0x0f, vec![]);
    let failure = reader.read("shop", q).unwrap_err();
    assert_eq!(
        (code(&failure), message(&failure)),
        (code(&stored), message(&stored))
    );
    assert_eq!(code(&failure), "Neo.ClientError.Security.Forbidden");
}

#[test]
fn virtual_graph_refuses_unauthenticated() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (key, value) = delegate_policy(dir.path());
    let (_server, address) = serve(dir.path(), &[(&key, value)]);
    // No LOGON: the session never gains access to any graph.
    let mut stream = TcpStream::connect(&address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut greeting = [0; 20];
    greeting[..4].copy_from_slice(&MAGIC);
    greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
    stream.write_all(&greeting).unwrap();
    let mut version = [0; 4];
    stream.read_exact(&mut version).unwrap();
    let mut bolt = Bolt(stream);
    bolt.control(0x01, vec![PackValue::Map(vec![])]);
    let failure = bolt
        .read("shop", "MATCH (c:Customer) RETURN c.name")
        .unwrap_err();
    assert_ne!(code(&failure), "");
    assert!(code(&failure).contains("Security") || code(&failure).contains("Request"));
}

#[test]
fn run_naming_another_db_inside_a_transaction_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    bolt.begin("shop", None);
    let failure = bolt
        .query(
            "MATCH (c:Customer) RETURN c.name",
            vec![("db".into(), PackValue::String("default".into()))],
        )
        .unwrap_err();
    // The session refuses it before the engine, exactly as for a stored graph.
    assert!(
        [
            "Neo.ClientError.Security.Forbidden",
            "Neo.ClientError.Request.Invalid"
        ]
        .contains(&code(&failure).as_str()),
        "{failure:?}"
    );
}

#[test]
fn startup_fails_on_name_clash_with_a_stored_graph() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = root.join("shop.duckdb");
    source(&db, CUSTOMERS);
    ok(run(root, &["db", "create", "stored"]));
    // `vgraph create` refuses this name, so plant the definition the way a bad restore would.
    let definitions = root.join("data").join(".vgraphs");
    std::fs::create_dir_all(&definitions).unwrap();
    std::fs::write(definitions.join("stored.json"), mapping(&db, false)).unwrap();
    let mut serve = command(root)
        .arg("serve")
        .env("BRAINWIRE_SERVER_LISTEN", "127.0.0.1:0")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = serve.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = serve.kill();
            panic!("serve kept running despite the name clash");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success());
    let mut stderr = String::new();
    serve
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("same name as a stored graph"), "{stderr}");
}

#[test]
fn bolt_returns_virtual_nodes_and_relationships() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = root.join("shop.duckdb");
    source(
        &db,
        "CREATE TABLE customers(customer_id BIGINT, name VARCHAR);
         INSERT INTO customers VALUES (1,'Ana');
         CREATE TABLE products(sku VARCHAR, name VARCHAR);
         INSERT INTO products VALUES ('A-1','Anvil');
         CREATE TABLE lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR);
         INSERT INTO lines VALUES (7,1,'A-1');",
    );
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path}}},
 "nodes":[{{"label":"Customer","table":"customers","key":["customer_id"],"properties":{{"name":"name"}}}},
  {{"label":"Product","table":"products","key":["sku"],"properties":{{"name":"name"}}}}],
 "edges":[{{"type":"BOUGHT","table":"lines","key":["line_id"],
  "source":{{"label":"Customer","columns":["customer_id"]}},
  "target":{{"label":"Product","columns":["sku"]}},"properties":{{}}}}]}}"#,
        path = serde_json::to_string(&db.display().to_string()).unwrap()
    );
    std::fs::write(root.join("shop.json"), json).unwrap();
    ok(run(
        root,
        &["vgraph", "create", "shop", "--mapping", "shop.json"],
    ));
    let (_server, address) = serve(root, &[]);
    let mut bolt = Bolt::connect(&address, None);
    let rows = bolt
        .read(
            "shop",
            "MATCH (c:Customer)-[r:BOUGHT]->(p:Product) RETURN c, r, p",
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let text = |v: &PackValue| match v {
        PackValue::String(s) => s.clone(),
        o => panic!("{o:?}"),
    };
    let (
        PackValue::Struct {
            tag: 0x4e,
            fields: c,
        },
        PackValue::Struct {
            tag: 0x52,
            fields: r,
        },
        PackValue::Struct {
            tag: 0x4e,
            fields: p,
        },
    ) = (&rows[0][0], &rows[0][1], &rows[0][2])
    else {
        panic!("{:?}", rows[0])
    };
    assert_eq!(text(&c[3]), "v:Customer:1");
    assert_eq!(text(&p[3]), "v:Product:A-1");
    assert_eq!(text(&r[5]), "v:BOUGHT:7");
    assert_eq!(text(&r[6]), "v:Customer:1");
    assert_eq!(text(&r[7]), "v:Product:A-1");
    assert_eq!((&r[1], &r[2]), (&c[0], &p[0]));
}

#[test]
fn bolt_answers_the_adapter_discovery_calls() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    let components = bolt
        .read(
            "shop",
            "CALL dbms.components() YIELD name, versions RETURN name, versions",
        )
        .unwrap();
    assert_eq!(components.len(), 1);
    assert_eq!(components[0][0], PackValue::String("Brainwire".into()));
    assert_eq!(
        components[0][1],
        PackValue::List(vec![PackValue::String(env!("CARGO_PKG_VERSION").into())])
    );
    let schema = bolt
        .read(
            "shop",
            "CALL db.schema() YIELD nodes, relationships RETURN nodes, relationships",
        )
        .unwrap();
    let PackValue::List(nodes) = &schema[0][0] else {
        panic!("{schema:?}");
    };
    assert_eq!(nodes.len(), 1);
    assert_eq!(
        nodes[0].get("label"),
        Some(&PackValue::String("Customer".into()))
    );
    assert_eq!(schema[0][1], PackValue::List(vec![]));
    let indexes = bolt
        .read(
            "shop",
            "CALL db.indexes() YIELD label, property, state RETURN label, property, state",
        )
        .unwrap();
    assert!(indexes.is_empty());
    let failure = bolt.read("shop", "CALL db.checkpoint()").unwrap_err();
    assert_eq!(code(&failure), "Neo.ClientError.Statement.NotSupported");
}

fn message(failure: &PackValue) -> String {
    match failure.get("message") {
        Some(PackValue::String(message)) => message.clone(),
        other => panic!("no message: {other:?}"),
    }
}

#[test]
fn discovery_runs_under_the_query_budget_as_on_a_stored_graph() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (mut server, address) = serve(
        dir.path(),
        // Long enough for a busy machine to open the source inside the first query.
        &[("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS", "2000".into())],
    );
    let mut bolt = Bolt::connect(&address, None);
    for q in [
        // Over the 64 MiB per-query limit.
        "CALL dbms.components() YIELD name RETURN size(range(1, 20000000)) AS n",
        // Allocating this list would abort the server.
        "CALL dbms.components() YIELD name RETURN size(range(1, 35184372088832)) AS n",
        // Billions of steps, little memory: ends at the timeout.
        "CALL dbms.components() YIELD name \
         RETURN reduce(s = 0, x IN range(1, 100000) | s + size([y IN range(1, 100000) WHERE y > x])) AS n",
    ] {
        let stored = bolt.read("default", q).unwrap_err();
        bolt.control(0x0f, vec![]);
        let started = Instant::now();
        let failure = bolt.read("shop", q).unwrap_err();
        bolt.control(0x0f, vec![]);
        assert!(started.elapsed() < Duration::from_secs(10), "{q}");
        assert_eq!(
            (code(&failure), message(&failure)),
            (code(&stored), message(&stored)),
            "{q}"
        );
        assert!(server.0.try_wait().unwrap().is_none(), "{q}: server exited");
    }
    assert_eq!(
        names(
            bolt.read("shop", "CALL db.labels() YIELD label RETURN label")
                .unwrap()
        ),
        ["Customer"]
    );
}

#[test]
fn a_read_only_delegate_may_inspect_under_any_visibility() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    let (key, value) = delegate_policy(dir.path());
    let (_server, address) = serve(dir.path(), &[(&key, value)]);
    let mut bolt = Bolt::connect(&address, Some("delegate"));
    let q = "CALL db.labels() YIELD label RETURN label";
    for who in ["user:a", "user:nobody"] {
        bolt.begin("shop", Some(visible_to(who)));
        assert_eq!(names(bolt.query(q, vec![]).unwrap()), ["Customer"]);
        bolt.commit();
    }
    // Without visibility a delegate is denied before any procedure runs, as on a stored graph.
    let mut denied = Bolt::connect(&address, Some("delegate"));
    assert!(denied.read("shop", q).is_err());
}

#[test]
fn the_catalog_host_is_private_under_the_definitions_dir_and_wiped_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    create_graph(dir.path(), "shop", false);
    create_graph(dir.path(), "shop2", false);
    let host = dir.path().join("data/.vgraphs/.catalog-host");
    let q = "CALL db.labels() YIELD label RETURN label";
    {
        let (_server, address) = serve(dir.path(), &[]);
        let mut bolt = Bolt::connect(&address, None);
        // Two virtual graphs, one host.
        assert_eq!(names(bolt.read("shop", q).unwrap()), ["Customer"]);
        assert_eq!(names(bolt.read("shop2", q).unwrap()), ["Customer"]);
        assert!(host.is_dir());
        std::fs::write(host.join("stale"), b"x").unwrap();
    } // killed, not shut down: nothing cleaned up
    let (_server, address) = serve(dir.path(), &[]);
    let mut bolt = Bolt::connect(&address, None);
    // The definitions scan skips the host directory, and the first inspection wipes the leftovers.
    assert_eq!(names(bolt.read("shop", q).unwrap()), ["Customer"]);
    assert!(!host.join("stale").exists());
}

const CUSTOMER_ROWS: &str = "MATCH (c:Customer) RETURN c.entity_id, c.name ORDER BY c.entity_id";

#[test]
fn materialize_cli_loads_then_applies_changes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = create_graph(root, "shop", false);
    let report: serde_json::Value = serde_json::from_str(&ok(run(
        root,
        &["vgraph", "materialize", "shop", "--into", "stored"],
    )))
    .unwrap();
    assert_eq!(report["tables"]["Customer"]["upserted"], 3, "{report}");
    assert!(report["seconds"].is_number());
    let read = |db: &str| {
        let (_server, address) = serve(root, &[]);
        let mut bolt = Bolt::connect(&address, None);
        format!("{:?}", bolt.read(db, CUSTOMER_ROWS).unwrap())
    };
    assert_eq!(read("stored"), read("shop"));
    source(
        &db,
        "UPDATE customers SET name = 'Ana B' WHERE customer_id = 1;
         DELETE FROM customers WHERE customer_id = 3;
         INSERT INTO customers VALUES (4,'Di',['user:a']);",
    );
    let report: serde_json::Value = serde_json::from_str(&ok(run(
        root,
        &["vgraph", "materialize", "shop", "--into", "stored"],
    )))
    .unwrap();
    let t = &report["tables"]["Customer"];
    assert_eq!(
        (&t["upserted"], &t["deleted"], &t["unchanged"]),
        (&2.into(), &1.into(), &1.into()),
        "{report}"
    );
    assert_eq!(read("stored"), read("shop"));
}

#[test]
fn materialize_refuses_a_virtual_target_name() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    create_graph(root, "shop", false);
    create_graph(root, "other", false);
    let out = run(root, &["vgraph", "materialize", "shop", "--into", "other"]);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("virtual graph"),
        "{out:?}"
    );
}

/// Holds a POSIX write lock on the default database's LOCK file, like a running server does.
#[cfg(unix)]
fn hold_server_lock(root: &Path) -> std::fs::File {
    use std::os::fd::AsRawFd;
    let dir = root.join("data").join("default");
    std::fs::create_dir_all(&dir).unwrap();
    let file = std::fs::File::create(dir.join("LOCK")).unwrap();
    unsafe {
        let mut lock: libc::flock = std::mem::zeroed();
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        assert_eq!(libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &lock), 0);
    }
    file
}

#[cfg(unix)]
#[test]
fn create_and_drop_say_to_restart_only_when_a_server_runs() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = root.join("shop.duckdb");
    source(&db, CUSTOMERS);
    std::fs::write(root.join("shop.json"), mapping(&db, false)).unwrap();
    let create = |name: &str| run(root, &["vgraph", "create", name, "--mapping", "shop.json"]);
    assert!(!ok(create("quiet")).contains("restart"));
    assert!(!ok(run(root, &["vgraph", "drop", "quiet"])).contains("restart"));
    let _lock = hold_server_lock(root);
    assert!(ok(create("live")).contains("restart it to load"));
    assert!(ok(run(root, &["vgraph", "drop", "live"])).contains("restart it to unload"));
}

#[test]
fn status_exits_nonzero_when_a_source_fails_and_says_when_empty() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(ok(run(root, &["vgraph", "status"])).contains("no virtual graphs defined"));
    let db = create_graph(root, "shop", false);
    ok(run(root, &["vgraph", "status"]));
    std::fs::remove_file(&db).unwrap();
    let out = run(root, &["vgraph", "status", "--json"]);
    assert!(!out.status.success(), "{out:?}");
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows[0]["status"], "failed");
    assert!(String::from_utf8_lossy(&out.stderr).contains("1 virtual graph(s) failed"));
}

#[test]
fn list_and_show_read_the_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(ok(run(root, &["vgraph", "list"])).contains("no virtual graphs defined"));
    create_graph(root, "shop", false);
    let text = ok(run(root, &["vgraph", "list"]));
    assert!(
        text.contains("shop source=duckdb governed=true cache=false nodes=1 edges=0"),
        "{text}"
    );
    let rows: serde_json::Value =
        serde_json::from_str(&ok(run(root, &["vgraph", "list", "--json"]))).unwrap();
    assert_eq!(rows[0]["name"], "shop");
    assert_eq!(rows[0]["source"], "duckdb");
    // `show` prints one JSON document: the stored mapping (absolute source path) and the status.
    let shown: serde_json::Value =
        serde_json::from_str(&ok(run(root, &["vgraph", "show", "shop"]))).unwrap();
    assert_eq!(shown["mapping"]["nodes"][0]["label"], "Customer");
    assert!(shown["mapping"]["source"]["path"]
        .as_str()
        .unwrap()
        .ends_with("shop.duckdb"));
    assert_eq!(shown["status"]["status"], "ok");
    assert!(!run(root, &["vgraph", "show", "nope"]).status.success());
}

#[test]
fn show_redacts_secrets_and_exits_nonzero_for_a_failed_source() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let definitions = root.join("data").join(".vgraphs");
    std::fs::create_dir_all(&definitions).unwrap();
    std::fs::write(
        definitions.join("lake.json"),
        r#"{"version":"1","source":{"kind":"ducklake","catalog":"postgres:host=h PASSWORD = s3cret user=u",
 "data_path":"s3://key:topsecret@bucket/data","snapshot":"latest"},"governed":false,
 "nodes":[{"label":"A","table":"a","key":["id"],"properties":{}}],"edges":[]}"#,
    )
    .unwrap();
    let out = run(root, &["vgraph", "show", "lake"]);
    assert!(!out.status.success(), "{out:?}");
    let text = String::from_utf8_lossy(&out.stdout);
    let shown: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(shown["status"]["status"], "failed");
    assert_eq!(
        shown["mapping"]["source"]["catalog"],
        "postgres:host=h PASSWORD = *** user=u"
    );
    assert_eq!(
        shown["mapping"]["source"]["data_path"],
        "s3://key:***@bucket/data"
    );
    assert!(
        !text.contains("s3cret") && !text.contains("topsecret"),
        "{text}"
    );
}

/// A definition stored by an older version that today's rules refuse (a DuckLake catalog with a
/// password) next to a valid graph.
fn with_invalid_definition(root: &Path) {
    create_graph(root, "shop", false);
    std::fs::write(
        root.join("data").join(".vgraphs").join("legacy.json"),
        r#"{"version":"1","source":{"kind":"ducklake","catalog":"postgres:host=h password=s3cret",
 "snapshot":"latest"},"governed":false,
 "nodes":[{"label":"A","table":"a","key":["id"],"properties":{}}],"edges":[]}"#,
    )
    .unwrap();
}

#[test]
fn an_invalid_definition_does_not_break_the_valid_ones() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    with_invalid_definition(root);
    // status: the invalid one is failed (exit 1), the valid one is ok.
    let out = run(root, &["vgraph", "status", "--json"]);
    assert!(!out.status.success());
    let rows: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let state = |name: &str| {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .unwrap()
            .clone()
    };
    assert_eq!(state("shop")["status"], "ok");
    assert_eq!(state("legacy")["status"], "failed");
    assert!(!String::from_utf8_lossy(&out.stdout).contains("s3cret"));
    // list: both appear, nothing is opened, exit 0.
    let list = ok(run(root, &["vgraph", "list"]));
    assert!(list.contains("shop source=duckdb"), "{list}");
    assert!(list.contains("legacy failed:"), "{list}");
    // show: the other graph still works.
    ok(run(root, &["vgraph", "show", "shop"]));
    // materialize of the valid graph works; the invalid one is a clear error.
    ok(run(
        root,
        &["vgraph", "materialize", "shop", "--into", "stored"],
    ));
    let out = run(
        root,
        &["vgraph", "materialize", "legacy", "--into", "stored2"],
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("legacy"),
        "{out:?}"
    );
    // The server skips the invalid definition and serves the valid one.
    let (_server, address) = serve(root, &[]);
    let mut bolt = Bolt::connect(&address, None);
    assert_eq!(
        names(
            bolt.read("shop", "MATCH (c:Customer) RETURN c.name ORDER BY c.name")
                .unwrap()
        )
        .len(),
        3
    );
    let failure = bolt.read("legacy", "MATCH (n) RETURN n").unwrap_err();
    assert_eq!(code(&failure), "Neo.ClientError.Database.DatabaseNotFound");
}

/// What `property_scope` and `denied_tables` hide is in no message of a stored graph. A virtual
/// graph whose label names no table hides it whole under a denied table, and refuses the
/// transaction where a rule would hide one property of rows that stay visible.
#[test]
fn a_delegated_property_scope_hides_over_bolt() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    create_graph(root, "shop", false);
    ok(run(root, &["db", "create", "stored"]));
    {
        let (_server, address) = serve(root, &[]);
        let mut bolt = Bolt::connect(&address, None);
        for q in [
            "CALL db.createLabel('P')",
            "CALL db.createRelationshipType('KNOWS', 'P', 'P')",
            "CREATE (a:P {entity_id:'a', name:'shown', phone:'secret', title:'secret', title_from:'hr'})\
             -[:KNOWS {since:'shown', note:'secret', acl_sources:['CRM','erp']}]->\
             (b:P {entity_id:'b', name:'shown', phone:'secret'})\
             -[:KNOWS {note:'secret', acl_sources:['erp','hr']}]->(:P {entity_id:'c', name:'secret'})",
            "CALL db.setNodeAcls([\
             {label:'P', entityId:'a', allow:['user:a'], sources:['crm','erp']},\
             {label:'P', entityId:'b', allow:['user:a'], sources:['CRM','erp']},\
             {label:'P', entityId:'c', allow:['user:a'], sources:['erp','hr']}]) \
             YIELD updated RETURN updated",
        ] {
            bolt.read("stored", q).unwrap_or_else(|e| panic!("{q}: {e:?}"));
        }
        // The server says it knows the two fields.
        let known = bolt
            .read(
                "stored",
                "CALL dbms.components() YIELD name, versions RETURN name, versions",
            )
            .unwrap();
        assert_eq!(known[1][0], PackValue::String("Read visibility".into()));
        assert!(format!("{:?}", known[1][1]).contains("property_scope"));
    }
    std::fs::write(
        root.join("policy.json"),
        r#"{"principals":[{"id":"delegate","token_sha256":"ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb","graphs":{"shop":"read","stored":"read"},"instance_admin":false,"visibility_delegate":true}]}"#,
    )
    .unwrap();
    let auth = root.join("policy.json").display().to_string();
    let (_server, address) = serve(root, &[("BRAINWIRE_SERVER_AUTH_FILE", auth)]);
    let text = |s: &str| PackValue::String(s.into());
    let list = |s: &str| PackValue::List(vec![PackValue::String(s.into())]);
    let map = |k: &str, v: PackValue| PackValue::Map(vec![(k.into(), v)]);
    let policy = PackValue::Map(vec![
        ("principals".into(), list("user:a")),
        ("denied_tables".into(), list("hr")),
        (
            "property_scope".into(),
            PackValue::Map(vec![
                ("phone".into(), map("tables", list("crm"))),
                ("note".into(), map("tables", list("\"crm\""))),
                ("title".into(), map("writer", text("title_from"))),
            ]),
        ),
    ]);
    let mut bolt = Bolt::connect(&address, Some("delegate"));
    bolt.begin("stored", Some(policy.clone()));
    for q in [
        "MATCH (n) RETURN n",
        "MATCH (n) RETURN properties(n), n{.*}, keys(n), [n], {n: n}, n.phone",
        "MATCH (a)-[r]->(b) RETURN r, a, b, r.note, properties(r)",
        "MATCH p = (a)-[*]->(b) RETURN p, nodes(p), relationships(p)",
        "MATCH (a)-[r]->(b) RETURN collect(a), collect(r), collect(b)",
        "MATCH p = shortestPath((a:P {entity_id:'a'})-[*..3]->(b:P {entity_id:'b'})) RETURN p",
    ] {
        let rows = format!("{:?}", bolt.query(q, vec![]).unwrap());
        assert!(
            rows.contains("shown") && !rows.contains("secret"),
            "{q}: {rows}"
        );
    }
    let count = "MATCH (n) WHERE n.phone = 'secret' OR n.title IS NOT NULL RETURN count(n)";
    assert_eq!(bolt.query(count, vec![]).unwrap(), [[PackValue::Int(0)]]);
    bolt.commit();
    // Refused, not ignored.
    let begin = |policy: PackValue, db: &str| {
        let mut bolt = Bolt::connect(&address, Some("delegate"));
        bolt.send(
            0x11,
            vec![PackValue::Map(vec![
                ("db".into(), PackValue::String(db.into())),
                (
                    "tx_metadata".into(),
                    PackValue::Map(vec![("brainwire_visibility".into(), policy)]),
                ),
            ])],
        );
        let begun = bolt.receive();
        match begun {
            PackValue::Struct { tag: 0x7f, .. } => Err(()),
            _ => bolt
                .query("MATCH (n) RETURN count(n) > 0", vec![])
                .map(|rows| rows[0][0].clone())
                .map_err(drop),
        }
    };
    let some = |rows: bool| Ok(PackValue::Bool(rows));
    assert_eq!(begin(visible_to("user:a"), "shop"), some(true));
    assert_eq!(begin(policy, "shop"), some(false));
    let one_property = PackValue::Map(vec![
        ("principals".into(), list("user:a")),
        (
            "property_scope".into(),
            map("name", map("tables", list("crm"))),
        ),
    ]);
    assert_eq!(begin(one_property, "shop"), Err(()));
    let unknown = PackValue::Map(vec![("property_scopes".into(), PackValue::Map(vec![]))]);
    assert_eq!(begin(unknown, "stored"), Err(()));
}
