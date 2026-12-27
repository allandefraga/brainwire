//! Housekeeping on a running server (docs/guides/housekeeping.md): garbage made offline is
//! cleaned by the background routines, the data stays, and a server killed while it cleans
//! restarts consistent.
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use brainwire_bolt::{
    chunk::encode_message,
    handshake::MAGIC,
    packstream::{pack, unpack, PackValue},
};
use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_store::{
    db::{Database, Resources, StoreConfig},
    graph::{detach_delete, merge_edge, merge_node},
    txn::Cf,
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(dir: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_brainwire"));
    c.current_dir(dir);
    for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("BRAINWIRE_")) {
        c.env_remove(key);
    }
    c.env("BRAINWIRE_SERVER_DATA_DIR", dir.join("data"))
        .env("BRAINWIRE_SERVER_DEFAULT_DATABASE", "tickets")
        .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
        .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB")
        .env("BRAINWIRE_MEMORY_QUERY", "16MiB")
        .env("BRAINWIRE_HOUSEKEEPING_INTERVAL_SECS", "1")
        .env("BRAINWIRE_HOUSEKEEPING_SCAN_INTERVAL_SECS", "1")
        .env("BRAINWIRE_HOUSEKEEPING_SCHEMA_PRUNE", "true")
        .env("BRAINWIRE_HOUSEKEEPING_SCHEMA_PRUNE_GRACE_SECS", "1")
        .env("BRAINWIRE_HOUSEKEEPING_ROCKSDB_LOG_KEEP", "5");
    c
}

fn start(dir: &Path, log: &str) -> (Server, String) {
    launch(command(dir), dir, log)
}

/// As `start`, with at most `soft` open files, and `hard` for what the server may raise it to.
/// Not through a shell: macOS drops the path of the DuckDB library on the way.
#[cfg(unix)]
fn start_limited(dir: &Path, log: &str, soft: u64, hard: Option<u64>) -> (Server, String) {
    use std::os::unix::process::CommandExt;
    let mut limited = command(dir);
    let limit = move || {
        let mut now = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: plain system calls on a local value, allowed between fork and exec.
        let set = unsafe {
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut now);
            now.rlim_cur = soft;
            now.rlim_max = hard.unwrap_or(now.rlim_max);
            libc::setrlimit(libc::RLIMIT_NOFILE, &now)
        };
        if set == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    };
    // SAFETY: `limit` allocates nothing and takes no lock.
    unsafe { limited.pre_exec(limit) };
    launch(limited, dir, log)
}

fn launch(mut command: Command, dir: &Path, log: &str) -> (Server, String) {
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let mut server = Server(
        command
            .arg("serve")
            .env("BRAINWIRE_SERVER_LISTEN", &address)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(dir.join(log)).unwrap())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(&address).is_err() {
        assert!(server.0.try_wait().unwrap().is_none(), "server exited");
        assert!(Instant::now() < deadline, "server not ready");
        std::thread::sleep(Duration::from_millis(30));
    }
    (server, address)
}

struct Bolt(TcpStream);
impl Bolt {
    fn connect(address: &str) -> Self {
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(60)))
            .unwrap();
        let mut greeting = [0u8; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        stream.write_all(&greeting).unwrap();
        let mut version = [0u8; 4];
        stream.read_exact(&mut version).unwrap();
        let mut bolt = Self(stream);
        bolt.query_ok(0x01, vec![PackValue::Map(vec![])]);
        bolt.query_ok(0x6a, vec![PackValue::Map(vec![])]);
        bolt
    }

    fn send(&mut self, tag: u8, fields: Vec<PackValue>) {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        self.0.write_all(&encode_message(&payload)).unwrap();
    }

    fn receive(&mut self) -> PackValue {
        let mut body = Vec::new();
        loop {
            let mut size = [0u8; 2];
            self.0.read_exact(&mut size).unwrap();
            let size = usize::from(u16::from_be_bytes(size));
            if size == 0 && !body.is_empty() {
                return unpack(&mut body.as_slice()).unwrap();
            }
            let start = body.len();
            body.resize(start + size, 0);
            self.0.read_exact(&mut body[start..]).unwrap();
        }
    }

    fn query_ok(&mut self, tag: u8, fields: Vec<PackValue>) {
        self.send(tag, fields);
        match self.receive() {
            PackValue::Struct { tag: 0x70, .. } => {}
            other => panic!("request {tag:#x} failed: {other:?}"),
        }
    }

    /// Auto-commit RUN + PULL: the records, or the failure message.
    fn run(&mut self, query: &str) -> Result<Vec<Vec<PackValue>>, String> {
        self.send(
            0x10,
            vec![
                PackValue::String(query.into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        );
        match self.receive() {
            PackValue::Struct { tag: 0x70, .. } => {}
            PackValue::Struct { tag: 0x7f, fields } => {
                self.query_ok(0x0f, vec![]);
                return Err(format!("{:?}", fields[0].get("message")));
            }
            other => panic!("{query}: {other:?}"),
        }
        self.send(0x3f, vec![PackValue::Map(vec![])]);
        let mut rows = vec![];
        loop {
            match self.receive() {
                PackValue::Struct { tag: 0x71, fields } => match fields.into_iter().next() {
                    Some(PackValue::List(row)) => rows.push(row),
                    other => panic!("bad record {other:?}"),
                },
                PackValue::Struct { tag: 0x70, .. } => return Ok(rows),
                other => panic!("{query}: {other:?}"),
            }
        }
    }

    fn query(&mut self, query: &str) -> Vec<Vec<PackValue>> {
        self.run(query).unwrap_or_else(|e| panic!("{query}: {e}"))
    }

    fn strings(&mut self, query: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .query(query)
            .into_iter()
            .map(|row| match &row[0] {
                PackValue::String(s) => s.clone(),
                other => panic!("{other:?}"),
            })
            .collect();
        out.sort();
        out
    }
}

fn mapping(json: &str) -> GraphMapping {
    serde_json::from_str(json).unwrap()
}

const OLD: &str = r#"{"version":"2","nodes":[
    {"label":"OldA","properties":["code"],"indexed_fields":["code"]},
    {"label":"OldB","properties":["name"]},
    {"label":"_Internal","properties":[]}],
  "edges":[{"type":"OLD_REL","from":{"label":"OldA"},"to":{"label":"OldB"}}]}"#;

/// The kept data (first call only), and garbage: an old ontology's empty declarations,
/// thousands of deleted nodes, a node whose row is lost (orphaned index, pk, ACL and edge
/// entries), and forty rotated info logs.
fn make_garbage(dir: &Path, first: bool) {
    let path = dir.join("data").join("tickets");
    let res = Resources::new(StoreConfig::for_tests());
    let db = Database::open(&path, &res).unwrap();
    let catalog = db.apply_ontology(&mapping(OLD)).unwrap();
    let props = |pairs: &[(&str, &str)]| -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
            .collect()
    };
    let mut txn = db.begin();
    let company = merge_node(
        &mut txn,
        &catalog,
        "Company",
        "k1",
        &props(&[("industry", "it")]),
    )
    .unwrap();
    if first {
        let customer = merge_node(
            &mut txn,
            &catalog,
            "Customer",
            "c1",
            &props(&[("email", "kept@example.com")]),
        )
        .unwrap();
        merge_edge(
            &mut txn,
            &catalog,
            customer,
            "WORKS_AT",
            company,
            &BTreeMap::new(),
        )
        .unwrap();
    }
    let lost = merge_node(
        &mut txn,
        &catalog,
        "Customer",
        &format!("lost-{}", db.latest_sequence()),
        &props(&[("email", "lost@example.com")]),
    )
    .unwrap();
    merge_edge(
        &mut txn,
        &catalog,
        lost,
        "WORKS_AT",
        company,
        &BTreeMap::new(),
    )
    .unwrap();
    txn.commit().unwrap();
    let mut txn = db.begin();
    txn.delete(Cf::Node, lost.0.to_be_bytes().to_vec());
    txn.commit().unwrap();
    let mut ids = Vec::new();
    let mut txn = db.begin();
    for i in 0..3000 {
        ids.push(
            merge_node(
                &mut txn,
                &catalog,
                "OldA",
                &format!("bulk{i}"),
                &BTreeMap::new(),
            )
            .unwrap(),
        );
    }
    txn.commit().unwrap();
    let mut txn = db.begin();
    for id in ids {
        detach_delete(&mut txn, id).unwrap();
    }
    txn.commit().unwrap();
    drop(db);
    for n in 0..40u64 {
        std::fs::write(path.join(format!("LOG.old.{}", 1_000_000 + n)), b"old log").unwrap();
    }
}

fn info_logs(dir: &Path) -> usize {
    std::fs::read_dir(dir.join("data").join("tickets"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("LOG"))
        .count()
}

fn create(dir: &Path) {
    std::fs::write(
        dir.join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(dir)
        .args(["db", "create", "tickets", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
}

fn check(dir: &Path) {
    let checked = command(dir)
        .args(["db", "check", "tickets"])
        .output()
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
}

fn kept_data(bolt: &mut Bolt) {
    assert_eq!(
        bolt.query("MATCH (c:Customer {email:'kept@example.com'})-[:WORKS_AT]->(k:Company) RETURN c.entity_id, k.entity_id"),
        vec![vec![PackValue::String("c1".into()), PackValue::String("k1".into())]]
    );
    assert_eq!(
        bolt.query("MATCH (c:Customer) RETURN count(c)"),
        vec![vec![PackValue::Int(1)]]
    );
}

#[test]
fn background_housekeeping_cleans_garbage_and_keeps_data() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    make_garbage(dir.path(), true);
    assert!(info_logs(dir.path()) > 40);
    let (server, address) = start(dir.path(), "serve.log");
    let mut bolt = Bolt::connect(&address);
    // The background loop (every second, scan every second, grace one second) drops the
    // old declarations and repairs the orphans without being asked.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let labels = bolt.strings("CALL db.labels() YIELD label RETURN label");
        let orphans: i64 = bolt
            .query("CALL dbms.housekeeping.verify() YIELD found")
            .iter()
            .map(|r| match r[0] {
                PackValue::Int(n) => n,
                _ => -1,
            })
            .sum();
        if labels == ["Company", "Customer", "_Internal"] && orphans == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "not cleaned: {labels:?}, {orphans} orphans"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    assert_eq!(
        bolt.strings("CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType"),
        ["WORKS_AT"]
    );
    kept_data(&mut bolt);
    assert!(
        info_logs(dir.path()) <= 5,
        "{} info logs",
        info_logs(dir.path())
    );

    // Status: one row per routine plus the run summary.
    let status = bolt.query("CALL dbms.housekeeping.status() YIELD routine, items");
    let routines: BTreeMap<String, PackValue> = status
        .into_iter()
        .map(|r| match (&r[0], &r[1]) {
            (PackValue::String(s), v) => (s.clone(), v.clone()),
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(matches!(routines["run"], PackValue::Int(n) if n > 0));
    for routine in ["flush", "compaction", "info_logs", "orphans", "schema"] {
        assert!(routines.contains_key(routine), "{routine}");
    }

    // Explicit drops: refused with data, allowed once the label is empty.
    let refused = bolt
        .run("CALL dbms.housekeeping.dropLabel('Company')")
        .unwrap_err();
    assert!(refused.contains("Company"), "{refused}");
    // The background prune waits for its one-second grace; these run well inside it.
    bolt.query("CALL db.createLabel('Scratch')");
    bolt.query("CREATE (:Scratch {entity_id:'s1'})");
    assert!(bolt
        .run("CALL dbms.housekeeping.dropLabel('Scratch')")
        .is_err());
    bolt.query("MATCH (s:Scratch) DETACH DELETE s");
    assert_eq!(
        bolt.query("CALL dbms.housekeeping.dropLabel('Scratch')"),
        vec![vec![
            PackValue::String("tickets".into()),
            PackValue::String("label".into()),
            PackValue::String("Scratch".into())
        ]]
    );
    assert!(!bolt
        .strings("CALL db.labels() YIELD label RETURN label")
        .contains(&"Scratch".to_string()));
    // The label can be declared again and used.
    bolt.query("CALL db.createLabel('Scratch')");
    bolt.query("CREATE (:Scratch {entity_id:'s2'})");
    assert_eq!(
        bolt.query("MATCH (s:Scratch) RETURN s.entity_id"),
        vec![vec![PackValue::String("s2".into())]]
    );
    let run = bolt.query("CALL dbms.housekeeping.run()");
    assert_eq!(run.len(), 9);
    drop(bolt);
    drop(server);
    let log = std::fs::read_to_string(dir.path().join("serve.log")).unwrap();
    assert!(log.contains("housekeeping: run 1 took"), "{log}");
    check(dir.path());
}

#[test]
fn a_server_killed_during_housekeeping_restarts_consistent() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    for (round, delay) in [150u64, 400, 900, 1300, 2000].into_iter().enumerate() {
        make_garbage(dir.path(), round == 0);
        let (mut server, address) = start(dir.path(), &format!("serve-{round}.log"));
        let mut bolt = Bolt::connect(&address);
        // Writes go on while housekeeping flushes, compacts, repairs and drops.
        for i in 0..5 {
            bolt.query(&format!("CREATE (:Company {{entity_id:'w{round}-{i}'}})"));
        }
        std::thread::sleep(Duration::from_millis(delay));
        server.0.kill().unwrap();
        server.0.wait().unwrap();
        drop(bolt);
        // The store opens, and what was written stays.
        let (server, address) = start(dir.path(), &format!("serve-{round}-after.log"));
        let mut bolt = Bolt::connect(&address);
        assert_eq!(
            bolt.query("MATCH (k:Company) WHERE k.entity_id STARTS WITH 'w' RETURN count(k)"),
            vec![vec![PackValue::Int(5 * (round as i64 + 1))]]
        );
        kept_data(&mut bolt);
        // A full pass finishes what the killed one began.
        bolt.query("CALL dbms.housekeeping.run()");
        bolt.query("CALL dbms.housekeeping.pruneSchema()");
        drop(bolt);
        drop(server);
        check(dir.path());
    }
}

/// Each graph keeps several files open: a service that starts with a low soft limit gets what the
/// system allows, and one that can get no more says so.
#[cfg(unix)]
#[test]
fn many_graphs_open_whatever_the_soft_limit_of_open_files() {
    let temp = tempfile::tempdir().unwrap();
    let (server, address) = start_limited(temp.path(), "soft.log", 128, None);
    let mut bolt = Bolt::connect(&address);
    for i in 0..20 {
        bolt.query(&format!("CREATE DATABASE g{i}"));
    }
    drop(server);

    let temp = tempfile::tempdir().unwrap();
    let (_server, address) = start_limited(temp.path(), "hard.log", 128, Some(128));
    let log = std::fs::read_to_string(temp.path().join("hard.log")).unwrap();
    assert!(log.contains("may keep 128 files open"), "{log}");
    let mut bolt = Bolt::connect(&address);
    let refused = (0..20).find(|i| bolt.run(&format!("CREATE DATABASE g{i}")).is_err());
    let refused = refused.expect("20 graphs need more than 128 files");
    // Once there is room, the graph that could not be created can be.
    bolt.query("DROP DATABASE g0");
    bolt.query("DROP DATABASE g1");
    bolt.query(&format!("CREATE DATABASE g{refused}"));
}

/// A log collector may die before the server does. Nothing the server says can then be written,
/// and that must neither fail a statement nor the shutdown.
#[cfg(unix)]
#[test]
fn a_server_whose_log_nobody_reads_any_more_goes_on_and_ends_well() {
    let dir = tempfile::tempdir().unwrap();
    let port = {
        let free = TcpListener::bind("127.0.0.1:0").unwrap();
        free.local_addr().unwrap().port()
    };
    let mut server = Server(
        command(dir.path())
            .env("BRAINWIRE_SERVER_LISTEN", format!("127.0.0.1:{port}"))
            .arg("serve")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    // Its first line says that it serves.
    let mut out = server.0.stdout.take().unwrap();
    assert_ne!(out.read(&mut [0; 4096]).unwrap(), 0, "it stopped");
    drop((out, server.0.stderr.take()));
    // Housekeeping runs each second here, and says so.
    std::thread::sleep(Duration::from_secs(3));
    assert!(TcpStream::connect(("127.0.0.1", port)).is_ok());
    // SAFETY: a signal to the child this test started.
    unsafe { libc::kill(server.0.id() as i32, libc::SIGTERM) };
    assert!(server.0.wait().unwrap().success());
}
