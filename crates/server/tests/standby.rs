//! A primary and its standby as two servers with mutual TLS (docs/standby.md): either one is
//! killed at any moment while clients write, and in the end both hold the same.
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command},
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};

use brainwire_bolt::{
    chunk::encode_message,
    handshake::MAGIC,
    packstream::{pack, unpack, PackValue},
};
use brainwire_store::db::{Database, Resources, StoreConfig};
use rocksdb::{IteratorMode, Options, DB};

#[allow(dead_code)]
#[path = "../../replication/tests/certs/mod.rs"]
mod certs;

const TOKEN: &str = "0123456789abcdefTOKEN0123456789abcdef";

struct Server(Child);
impl Server {
    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }

    /// Asked to stop, as an orchestrator does.
    fn stop(mut self) {
        let pid = self.0.id().to_string();
        assert!(Command::new("kill").arg(pid).status().unwrap().success());
        let status = self.0.wait().unwrap();
        assert!(status.success(), "{status:?}");
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

fn free() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

struct Side {
    role: &'static str,
    bolt: String,
    metrics: String,
}

impl Side {
    fn new(role: &'static str) -> Side {
        Side {
            role,
            bolt: free(),
            metrics: free(),
        }
    }

    fn command(&self, dir: &Path) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_brainwire"));
        c.current_dir(dir);
        for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("BRAINWIRE_")) {
            c.env_remove(key);
        }
        c.env("BRAINWIRE_SERVER_DATA_DIR", dir.join(self.role))
            .env("BRAINWIRE_SERVER_LISTEN", &self.bolt)
            .env("BRAINWIRE_SERVER_METRICS_LISTEN", &self.metrics)
            .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
            .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB")
            .env("BRAINWIRE_MEMORY_QUERY", "16MiB");
        c
    }

    fn start(&self, dir: &Path) -> Server {
        let log = std::fs::File::options()
            .create(true)
            .append(true)
            .open(dir.join(format!("{}.log", self.role)))
            .unwrap();
        let mut server = Server(
            self.command(dir)
                .args(["serve", "--standby-config"])
                .arg(format!("{}.toml", self.role))
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        while TcpStream::connect(&self.bolt).is_err() {
            assert!(server.0.try_wait().unwrap().is_none(), "server exited");
            assert!(Instant::now() < deadline, "server not ready");
            std::thread::sleep(Duration::from_millis(20));
        }
        server
    }

    /// `brainwire standby status`: whether it succeeded, and what it said.
    fn status(&self, dir: &Path, args: &[&str]) -> (bool, String) {
        let mut command = self.command(dir);
        let out = command.args(["standby", "status"]).args(args).output();
        let out = out.unwrap();
        let text = [out.stdout, out.stderr].concat();
        (out.status.success(), String::from_utf8(text).unwrap())
    }

    fn metric(&self, name: &str) -> f64 {
        let mut stream = TcpStream::connect(&self.metrics).unwrap();
        stream.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        let line = text.lines().find_map(|line| line.strip_prefix(name));
        line.unwrap_or_else(|| panic!("no {name} in {text}"))
            .trim()
            .parse()
            .unwrap()
    }
}

struct Bolt(TcpStream);
impl Bolt {
    fn connect(address: &str) -> std::io::Result<Self> {
        let mut stream = TcpStream::connect(address)?;
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        let mut greeting = [0u8; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        stream.write_all(&greeting)?;
        stream.read_exact(&mut [0u8; 4])?;
        let mut bolt = Self(stream);
        for tag in [0x01, 0x6a] {
            bolt.ask(tag, vec![PackValue::Map(vec![])])?.unwrap();
        }
        Ok(bolt)
    }

    /// One request and its last answer: the failure's code and message if it is one.
    fn ask(&mut self, tag: u8, fields: Vec<PackValue>) -> std::io::Result<Result<(), String>> {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        self.0.write_all(&encode_message(&payload))?;
        loop {
            let mut body = Vec::new();
            loop {
                let mut size = [0u8; 2];
                self.0.read_exact(&mut size)?;
                let size = usize::from(u16::from_be_bytes(size));
                if size == 0 && !body.is_empty() {
                    break;
                }
                let start = body.len();
                body.resize(start + size, 0);
                self.0.read_exact(&mut body[start..])?;
            }
            match unpack(&mut body.as_slice()).unwrap() {
                PackValue::Struct { tag: 0x71, .. } => {}
                PackValue::Struct { tag: 0x70, .. } => return Ok(Ok(())),
                PackValue::Struct { fields, .. } => return Ok(Err(format!("{fields:?}"))),
                other => panic!("{other:?}"),
            }
        }
    }

    fn run(&mut self, query: &str) -> std::io::Result<Result<(), String>> {
        let run = vec![
            PackValue::String(query.into()),
            PackValue::Map(vec![]),
            PackValue::Map(vec![]),
        ];
        match self.ask(0x10, run)? {
            Ok(()) => self.ask(0x3f, vec![PackValue::Map(vec![])]),
            failed => Ok(failed),
        }
    }
}

fn same(a: &Path, b: &Path) {
    let open = |path: &Path| {
        let names = DB::list_cf(&Options::default(), path).unwrap();
        // As the store has it: without this RocksDB crashes on a manifest that names log files.
        let mut options = Options::default();
        options.set_track_and_verify_wals_in_manifest(true);
        let db = DB::open_cf_for_read_only(&options, path, &names, false).unwrap();
        (names.into_iter().collect::<BTreeSet<_>>(), db)
    };
    let ((names, a), (others, b)) = (open(a), open(b));
    assert_eq!(names, others);
    let mut rows = 0;
    for name in names {
        let read = |db: &DB| {
            let all = db.iterator_cf(&db.cf_handle(&name).unwrap(), IteratorMode::Start);
            all.collect::<Result<Vec<_>, _>>().unwrap()
        };
        let all = read(&a);
        assert!(all == read(&b), "{name} differs");
        rows += all.len();
    }
    assert!(rows > 100);
    assert_eq!(a.latest_sequence_number(), b.latest_sequence_number());
}

#[test]
fn either_server_is_killed_at_any_moment_and_both_hold_the_same_in_the_end() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    certs::certificates(dir);
    std::fs::write(dir.join("token"), TOKEN).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.join("token"), std::fs::Permissions::from_mode(0o600)).unwrap();
    let link = free();
    let (primary, standby) = (Side::new("primary"), Side::new("standby"));
    let port = link.rsplit(':').next().unwrap();
    let configure = |side: &Side, more: &str, stem: &str| {
        let text = format!(
            "role = \"{}\"\ncluster_id = \"one\"\npeer = \"localhost:{port}\"\ntoken_file = \
             \"token\"\nmin_free = \"1MiB\"\ncheck_mib_per_sec = 256\n{more}\n[tls]\ncert = \
             \"{stem}.crt\"\nkey = \"{stem}.key\"\nca = \"ca.crt\"\n",
            side.role
        );
        std::fs::write(dir.join(format!("{}.toml", side.role)), text).unwrap();
    };
    configure(&primary, &format!("listen = \"{link}\""), "leaf");
    let mapping = r#"{"version":"1","nodes":[{"label":"Note","properties":["i","t"]}],"edges":[]}"#;
    let mapping: brainwire_core::schema::GraphMapping = serde_json::from_str(mapping).unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    std::fs::create_dir(dir.join("primary")).unwrap();
    let graph = Database::open(&dir.join("primary/default"), &resources).unwrap();
    graph.apply_ontology(&mapping).unwrap();
    drop(graph);
    // Certificates that the authority signed, for another machine and long ago.
    let mut first = primary.start(dir);
    for (stem, why) in [
        ("wrong", "does not name the configured peer"),
        ("expired", "peer"),
    ] {
        configure(&standby, "", stem);
        let mut second = standby.start(dir);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let (ok, text) = standby.status(dir, &[]);
            assert!(!ok);
            if text.contains(why) {
                break;
            }
            assert!(Instant::now() < deadline, "{stem}: {text}");
            std::thread::sleep(Duration::from_millis(200));
        }
        second.kill();
        assert!(!dir.join("standby").join("default").exists());
    }
    configure(&standby, "", "leaf");
    let mut second = standby.start(dir);
    // A standby lets a health probe log in and answers nothing.
    let refused = Bolt::connect(&standby.bolt).unwrap().run("RETURN 1");
    let refused = refused.unwrap().unwrap_err();
    assert!(refused.contains("DatabaseUnavailable") && refused.contains("use the primary"));

    let (stop, written) = (AtomicBool::new(false), AtomicU64::new(0));
    std::thread::scope(|scope| {
        for writer in 0..3 {
            let (stop, written, address) = (&stop, &written, &primary.bolt);
            scope.spawn(move || {
                let mut i = 0u64;
                while !stop.load(Relaxed) {
                    let Ok(mut bolt) = Bolt::connect(address) else {
                        std::thread::sleep(Duration::from_millis(20));
                        continue;
                    };
                    loop {
                        i += 1;
                        let key = i % 300;
                        let query = format!(
                            "MERGE (n:Note {{entity_id: '{writer}-{key}'}}) SET n.i = {i}, n.t = '{}'",
                            "z".repeat(500)
                        );
                        match bolt.run(&query) {
                            Ok(done) => done.unwrap(),
                            Err(_) => break,
                        }
                        written.fetch_add(1, Relaxed);
                        if stop.load(Relaxed) {
                            return;
                        }
                    }
                }
            });
        }
        let mut random = 11u64;
        for round in 0..16 {
            random = random
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            std::thread::sleep(Duration::from_millis(200 + (random >> 40) % 1500));
            if round % 2 == 0 {
                first.kill();
                first = primary.start(dir);
            } else {
                second.kill();
                second = standby.start(dir);
            }
        }
        stop.store(true, Relaxed);
    });
    assert!(written.load(Relaxed) > 200);

    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (ok, text) = standby.status(dir, &["--json"]);
        let settled = ok && {
            let status: serde_json::Value =
                serde_json::from_str(text.lines().next().unwrap()).unwrap();
            let graph = &status["graphs"]["default"];
            assert_eq!(status["mismatches"], 0);
            graph["state"] == "following"
                && graph["sequence"] == graph["latest"]
                && status["checked_bytes"].as_u64() > Some(100_000)
        };
        if settled {
            break;
        }
        assert!(Instant::now() < deadline, "{text}");
        std::thread::sleep(Duration::from_millis(500));
    }
    let (ok, text) = primary.status(dir, &[]);
    assert!(ok && text.starts_with("primary"), "{text}");
    for side in [&primary, &standby] {
        assert_eq!(side.metric("brainwire_standby_connected"), 1.0);
    }
    let following = "brainwire_standby_graphs{state=\"following\"}";
    assert_eq!(standby.metric(following), 1.0);
    assert_eq!(standby.metric("brainwire_standby_differences_total"), 0.0);
    assert!(standby.metric("brainwire_standby_lag_seconds") < 5.0);

    second.stop();
    first.stop();
    same(&dir.join("primary/default"), &dir.join("standby/default"));
    // Nothing is left of the copies that a kill interrupted.
    let left = std::fs::read_dir(dir.join("primary/.standby-seeds"));
    assert_eq!(left.map_or(0, Iterator::count), 0);
    let (ok, text) = {
        std::thread::sleep(Duration::from_secs(11));
        standby.status(dir, &[])
    };
    assert!(!ok && text.contains("not running"), "{text}");
    // Neither the token nor a key is in what an operator reads.
    let key = std::fs::read_to_string(dir.join("leaf.key")).unwrap();
    let key = key.lines().nth(1).unwrap();
    for file in [
        "primary.log",
        "standby.log",
        "primary/.standby-status.json",
        "standby/.standby-status.json",
    ] {
        let text = std::fs::read_to_string(dir.join(file)).unwrap();
        assert!(!text.contains(TOKEN) && !text.contains(key), "{file}");
    }
}
