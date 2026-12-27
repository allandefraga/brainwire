use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use brainwire_core::{schema::GraphMapping, value::Value};
use brainwire_replication::link::{Connection, LinkError};
use brainwire_store::db::Database;
use rocksdb::{IteratorMode, Options, DB};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;

use super::*;
use crate::databases::Databases;
use crate::standby::primary::prepare_within;

fn runtime() -> Runtime {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2).enable_all().build().unwrap()
}

fn listen(on: &Runtime) -> (TcpListener, SocketAddr) {
    let listener = on.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

fn configuration(dir: &Path, role: Role, peer: SocketAddr) -> StandbyConfig {
    let token_file = dir.join("token");
    if !token_file.exists() {
        std::fs::write(&token_file, "0123456789abcdef0123456789abcdef").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&token_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    StandbyConfig {
        role,
        cluster_id: "one".into(),
        listen: None,
        peer: peer.to_string(),
        token_file,
        tls: None,
        retention_secs: 3600,
        min_free: ByteSize(1),
        check_mib_per_sec: 0,
    }
}

const PASS: u8 = 0;
const REFUSE: u8 = 1;
const HANG: u8 = 2;

/// Between the two sides: passes bytes on, cuts, or goes silent.
#[derive(Clone)]
struct Wire {
    to: Arc<Mutex<SocketAddr>>,
    mode: Arc<AtomicU8>,
    /// Bytes left until every connection is cut.
    left: Arc<AtomicU64>,
    cut: Arc<tokio::sync::Notify>,
}

impl Wire {
    fn start(on: &Runtime, to: SocketAddr) -> (Wire, SocketAddr) {
        let (listener, address) = listen(on);
        let wire = Wire {
            to: Arc::new(Mutex::new(to)),
            mode: Arc::default(),
            left: Arc::new(AtomicU64::new(u64::MAX)),
            cut: Arc::default(),
        };
        let this = wire.clone();
        on.spawn(async move {
            while let Ok((from, _)) = listener.accept().await {
                if this.mode.load(Relaxed) != REFUSE {
                    let this = this.clone();
                    tokio::spawn(async move {
                        let cut = this.cut.notified();
                        tokio::select! {
                            _ = this.pass(from) => {}
                            () = cut => {}
                        }
                    });
                }
            }
        });
        (wire, address)
    }

    async fn pass(&self, from: TcpStream) -> std::io::Result<()> {
        let to = *self.to.lock().unwrap();
        let to = TcpStream::connect(to).await?;
        let ((mut a, mut b), (mut c, mut d)) = (from.into_split(), to.into_split());
        tokio::select! {
            done = self.copy(&mut a, &mut d) => done,
            done = self.copy(&mut c, &mut b) => done,
        }
    }

    async fn copy(
        &self,
        from: &mut (impl AsyncReadExt + Unpin),
        to: &mut (impl AsyncWriteExt + Unpin),
    ) -> std::io::Result<()> {
        let mut buffer = vec![0; 16 << 10];
        loop {
            let read = from.read(&mut buffer).await?;
            if read == 0 {
                return Ok(());
            }
            if self.mode.load(Relaxed) == HANG {
                std::future::pending::<()>().await;
            }
            let left = self.left.load(Relaxed);
            if left != u64::MAX {
                let after = left.saturating_sub(read as u64);
                self.left
                    .store(if after == 0 { u64::MAX } else { after }, Relaxed);
                if after == 0 {
                    self.cut.notify_waiters();
                    return Ok(());
                }
            }
            to.write_all(&buffer[..read]).await?;
        }
    }

    fn set(&self, mode: u8) {
        self.mode.store(mode, Relaxed);
        self.cut.notify_waiters();
    }
}

/// The primary, on a runtime of its own so that it can stop as a process does.
struct Main {
    runtime: Runtime,
    databases: Arc<Databases>,
    primary: Arc<Primary>,
}

/// Where nobody listens.
const NOBODY: ([u8; 4], u16) = ([127, 0, 0, 1], 1);

impl Main {
    fn start(dir: &Path) -> (Main, SocketAddr) {
        Main::start_on(dir, "primary", NOBODY.into()).unwrap()
    }

    /// The primary on the directory `name`, whose other server is at `peer`.
    fn start_on(dir: &Path, name: &str, peer: SocketAddr) -> Result<(Main, SocketAddr), String> {
        let runtime = runtime();
        let (listener, address) = listen(&runtime);
        let config = configuration(dir, Role::Primary, peer);
        let server = server(&dir.join(name));
        let pair = runtime.block_on(prepare(&server.server.data_dir, &config))?;
        let kept = Some((config.retention_secs, config.min_free.0));
        let databases = Arc::new(Databases::open_for_standby(&server, kept).unwrap());
        databases.start_index_workers();
        let place = (&*server.server.data_dir, server.server.auth_file.clone());
        let _in = runtime.enter();
        let primary = Primary::start(&config, listener, &databases, place, pair).unwrap();
        drop(_in);
        let main = Main {
            runtime,
            databases,
            primary,
        };
        Ok((main, address))
    }

    fn stop(self) {
        self.runtime.shutdown_timeout(Duration::from_secs(5));
        let mut databases = self.databases;
        let until = Instant::now() + Duration::from_secs(10);
        while let Err(back) = Arc::try_unwrap(databases) {
            databases = back;
            assert!(Instant::now() < until, "still in use");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn server(data_dir: &Path) -> crate::config::Config {
    let mut config = crate::config::Config::default();
    config.server.data_dir = data_dir.to_owned();
    config.memory.cache = ByteSize(32 << 20);
    config.memory.memtables = ByteSize(16 << 20);
    config
}

struct Pair {
    dir: tempfile::TempDir,
    main: Option<Main>,
    standby: Option<(Runtime, Standby)>,
    wire: Wire,
    peer: SocketAddr,
    wires: Runtime,
    checks: u32,
    /// Of the standby; no copy arrives while it is out of reach.
    min_free: ByteSize,
}

impl Pair {
    fn new() -> Pair {
        let dir = tempfile::tempdir().unwrap();
        let (main, address) = Main::start(dir.path());
        let wires = runtime();
        let (wire, peer) = Wire::start(&wires, address);
        Pair {
            dir,
            main: Some(main),
            standby: None,
            wire,
            peer,
            wires,
            checks: 0,
            min_free: ByteSize(1),
        }
    }

    fn start(&mut self) {
        let runtime = runtime();
        let config = StandbyConfig {
            check_mib_per_sec: self.checks,
            min_free: self.min_free,
            ..configuration(self.dir.path(), Role::Standby, self.peer)
        };
        let resources = crate::databases::resources(&server(&self.copies())).unwrap();
        let _in = runtime.enter();
        let standby = Standby::start(&config, &self.copies(), resources).unwrap();
        drop(_in);
        self.standby = Some((runtime, standby));
    }

    fn stop(&mut self) {
        if let Some((runtime, standby)) = self.standby.take() {
            assert!(runtime.block_on(standby.stop()));
            runtime.shutdown_timeout(Duration::from_secs(5));
        }
    }

    fn restart_primary(&mut self) {
        self.main.take().unwrap().stop();
        let (main, address) = Main::start(self.dir.path());
        self.main = Some(main);
        *self.wire.to.lock().unwrap() = address;
        self.wire.cut.notify_waiters();
    }

    fn copies(&self) -> PathBuf {
        self.dir.path().join("standby")
    }

    fn databases(&self) -> &Arc<Databases> {
        &self.main.as_ref().unwrap().databases
    }

    fn create(&self, name: &str) {
        let mapping = r#"{"version":"1","nodes":[{"label":"P","properties":["v","t"]},{"label":"L0"},{"label":"L1"},{"label":"L2"},{"label":"L3"},{"label":"L4"}],"edges":[]}"#;
        let mapping: GraphMapping = serde_json::from_str(mapping).unwrap();
        let database = self.databases().create(name).unwrap();
        database.apply_ontology(&mapping).unwrap();
    }

    fn status(&self) -> Status {
        self.standby.as_ref().unwrap().1.shared.status()
    }

    /// Until the condition holds for the status.
    fn wait(&self, what: &str, holds: impl Fn(&Status) -> bool) {
        let until = Instant::now() + Duration::from_secs(90);
        while !holds(&self.status()) {
            let shown = describe(&self.status(), now_ms());
            assert!(
                Instant::now() < until,
                "{what}: {:?} {shown}",
                self.status().error
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn caught_up(&self) {
        let databases = self.databases();
        self.wait("caught up", |status| {
            let names = databases.names();
            status.graphs.len() == names.len()
                && names.iter().all(|name| {
                    let latest = databases.get(name).unwrap().latest_sequence();
                    let graph = status.graphs.get(name);
                    graph.is_some_and(|g| g.sequence == latest && g.state == "following")
                })
        });
    }

    /// Stop both and compare every row of every graph.
    fn compare(mut self) {
        self.caught_up();
        let names = self.databases().names();
        self.stop();
        self.main.take().unwrap().stop();
        assert_eq!(names.len(), stored(&self.copies()).unwrap().len());
        let mut rows = 0;
        for name in names {
            rows += same(
                &self.dir.path().join("primary").join(&name),
                &self.copies().join(&name),
            );
        }
        assert!(rows > 0);
        self.wires.shutdown_background();
    }
}

fn write(database: &Database, key: &str, value: i64, bytes: usize) {
    let catalog = database.catalog().unwrap().unwrap();
    let mut txn = database.begin();
    let row = BTreeMap::from([
        ("v".into(), Value::Int(value)),
        ("t".into(), Value::Str("x".repeat(bytes))),
    ]);
    brainwire_store::graph::merge_node(&mut txn, &catalog, "P", key, &row).unwrap();
    txn.commit().unwrap();
}

fn same(a: &Path, b: &Path) -> usize {
    let open = |path: &Path| {
        let names = DB::list_cf(&Options::default(), path).unwrap();
        // As the store has it: without this RocksDB crashes on a manifest that names log files.
        let mut options = Options::default();
        options.set_track_and_verify_wals_in_manifest(true);
        let db = DB::open_cf_for_read_only(&options, path, &names, false).unwrap();
        (names, db)
    };
    let ((names, a), (others, b)) = (open(a), open(b));
    let sorted = |names: &[String]| {
        names
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(sorted(&names), sorted(&others));
    let mut rows = 0;
    for name in names {
        let read = |db: &DB| {
            let cf = db.cf_handle(&name).unwrap();
            let all = db.iterator_cf(&cf, IteratorMode::Start);
            all.collect::<Result<Vec<_>, _>>().unwrap()
        };
        let all = read(&a);
        assert!(all == read(&b), "{name} differs");
        rows += all.len();
    }
    assert_eq!(a.latest_sequence_number(), b.latest_sequence_number());
    rows
}

#[test]
fn graphs_come_and_go_and_each_copy_holds_what_its_graph_holds() {
    let mut pair = Pair::new();
    for name in ["a", "b"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    // One more, one gone, one gone and created again with other content.
    pair.create("c");
    assert!(pair.databases().drop_online("a").unwrap());
    assert!(pair.databases().drop_online("b").unwrap());
    pair.create("b");
    write(&pair.databases().get("b").unwrap(), "other", 2, 100);
    pair.caught_up();
    assert!(!pair.copies().join("a").exists());
    // The same while the standby is away, and a restart of the primary.
    pair.stop();
    assert!(pair.databases().drop_online("c").unwrap());
    assert!(pair.databases().drop_online("b").unwrap());
    pair.create("b");
    write(&pair.databases().get("b").unwrap(), "third", 3, 100);
    pair.restart_primary();
    pair.start();
    pair.caught_up();
    assert!(!pair.copies().join("c").exists());
    let seeds = pair.status().seeds;
    // Neither a restart nor silence is a reason to copy again.
    for _ in 0..3 {
        pair.restart_primary();
        write(&pair.databases().get("b").unwrap(), "more", 4, 100);
        pair.caught_up();
    }
    assert_eq!(pair.status().seeds, seeds);
    let lag = |pair: &Pair| pair.status().graphs["b"].lag_seconds(now_ms()).unwrap();
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        lag(&pair) < 3.0,
        "an idle graph is not behind: {}",
        lag(&pair)
    );
    pair.wire.set(REFUSE);
    std::thread::sleep(Duration::from_secs(3));
    // Nobody can know of a commit it lacks: the age says so, also after a restart.
    assert!(lag(&pair) > 2.9 && !pair.status().connected);
    let before = lag(&pair);
    std::thread::sleep(STATUS_EVERY);
    pair.stop();
    pair.start();
    assert!(lag(&pair) >= before);
    pair.wire.set(PASS);
    pair.caught_up();
    pair.compare();
}

/// Writers run until this is dropped.
struct Writers(Arc<AtomicBool>, Vec<std::thread::JoinHandle<Duration>>);

impl Writers {
    fn start(databases: &Databases, names: &[&str], bytes: usize) -> Writers {
        let stop = Arc::<AtomicBool>::default();
        let write_to = |name: &&str| {
            let (database, stop) = (databases.get(name).unwrap(), stop.clone());
            std::thread::spawn(move || {
                let mut slowest = Duration::ZERO;
                for i in 0.. {
                    if stop.load(Relaxed) {
                        return slowest;
                    }
                    let started = Instant::now();
                    write(&database, &format!("w{}", i % 500), i, bytes);
                    slowest = slowest.max(started.elapsed());
                    std::thread::sleep(Duration::from_millis(1));
                }
                unreachable!()
            })
        };
        Writers(stop.clone(), names.iter().map(write_to).collect())
    }

    /// The slowest commit.
    fn stop(self) -> Duration {
        self.0.store(true, Relaxed);
        self.1.into_iter().map(|w| w.join().unwrap()).max().unwrap()
    }
}

#[test]
fn a_link_cut_at_any_byte_of_a_copy_or_a_page_changes_nothing_in_the_end() {
    let mut pair = Pair::new();
    for name in ["a", "b"] {
        pair.create(name);
        for i in 0..200 {
            write(
                &pair.databases().get(name).unwrap(),
                &format!("n{i}"),
                i,
                5000,
            );
        }
    }
    let writers = Writers::start(pair.databases(), &["a", "b"], 2000);
    pair.start();
    let mut random = 7u64;
    // Cuts shorter than a copy, so that none ends however fast the machine is; then pages.
    for round in 0..60 {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let most = if round < 10 { 1 << 16 } else { 1 << 20 };
        if round == 10 {
            assert!(pair.status().seeds < 3, "no copy was cut");
            pair.wire.left.store(u64::MAX, Relaxed);
            pair.wait("copied", |s| s.seeds >= 3);
        }
        pair.wire.left.store(1 + (random >> 40) % most, Relaxed);
        std::thread::sleep(Duration::from_millis(100));
    }
    pair.wire.left.store(u64::MAX, Relaxed);
    let slowest = writers.stop();
    assert!(slowest < Duration::from_secs(5), "{slowest:?}");
    pair.compare();
}

#[test]
fn a_graph_in_trouble_or_loading_holds_up_no_other() {
    let mut pair = Pair::new();
    for name in ["busy", "broken", "loaded"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    pair.stop();
    // Someone opened one copy as a database: it is theirs now.
    let resources = crate::databases::resources(&server(&pair.copies())).unwrap();
    let mine = Database::open(&pair.copies().join("broken"), &resources).unwrap();
    write(&mine, "mine", 1, 10);
    drop(mine);
    pair.start();
    let writers = Writers::start(pair.databases(), &["busy", "broken"], 200);
    pair.wait("busy follows", |s| s.graphs["busy"].state == "following");
    let mut worst = 0.0f64;
    for round in 0..5 {
        let databases = pair.databases();
        let mut database = databases.take_for_bulk("loaded").unwrap();
        let mut taken = loop {
            match Arc::try_unwrap(database) {
                Ok(taken) => break taken,
                Err(back) => database = back,
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        let catalog = taken.catalog().unwrap().unwrap();
        let label = format!("L{round}");
        let mut load = taken
            .bulk_loader(&catalog, &[&label], &[], 1 << 20)
            .unwrap();
        for i in 0..20_000 {
            let nothing = BTreeMap::new();
            load.node(&label, &format!("{round}-{i}"), &nothing, None, false)
                .unwrap();
        }
        taken.publish_bulk(load.finish().unwrap()).unwrap();
        databases.restore_after_bulk("loaded", Arc::new(taken), true);
        for _ in 0..50 {
            worst = worst.max(pair.status().graphs["busy"].lag_seconds(now_ms()).unwrap());
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let status = pair.status();
    assert!(worst < 3.0, "busy fell {worst} s behind");
    let broken = &status.graphs["broken"];
    assert_eq!(broken.state, "failing");
    assert!(
        broken.error.as_ref().unwrap().contains("not replaced"),
        "{:?}",
        broken.error
    );
    writers.stop();
    // Their copy is as they left it.
    pair.wait("loaded", |s| {
        let latest = pair.databases().get("loaded").unwrap().latest_sequence();
        s.graphs["loaded"].sequence == latest
    });
    assert!(status.seeds >= 1);
    pair.stop();
    assert!(!pair
        .copies()
        .join("broken")
        .join("standby.following")
        .exists());
    let mine = Database::open(&pair.copies().join("broken"), &resources).unwrap();
    assert!(mine.latest_sequence() < pair.databases().get("broken").unwrap().latest_sequence());
    drop(mine);
    std::fs::remove_dir_all(pair.copies().join("broken")).unwrap();
    pair.start();
    pair.compare();
}

#[test]
fn an_empty_or_damaged_primary_takes_no_copy_away() {
    let mut pair = Pair::new();
    for name in ["a", "b"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    // One graph is damaged: it is not served, and not gone.
    pair.main.take().unwrap().stop();
    let data = pair.dir.path().join("primary");
    let current = data.join("a").join("CURRENT");
    let good = std::fs::read(&current).unwrap();
    std::fs::write(&current, "MANIFEST-999999\n").unwrap();
    let start = |pair: &mut Pair| {
        let (main, address) = Main::start(pair.dir.path());
        pair.main = Some(main);
        *pair.wire.to.lock().unwrap() = address;
        pair.wire.cut.notify_waiters();
    };
    start(&mut pair);
    write(&pair.databases().get("b").unwrap(), "y", 1, 100);
    pair.wait("a waits", |s| {
        s.connected && s.graphs["a"].state == "waiting"
    });
    pair.wait("b goes on", |s| {
        s.graphs["b"].sequence == pair.databases().get("b").unwrap().latest_sequence()
    });
    assert!(pair.copies().join("a").join("CURRENT").exists());
    std::fs::write(&current, good).unwrap();
    pair.restart_primary();
    pair.caught_up();
    // Another, empty disk under the primary's name.
    pair.main.take().unwrap().stop();
    std::fs::rename(&data, pair.dir.path().join("lost")).unwrap();
    start(&mut pair);
    pair.wait("refused", |s| {
        s.error.as_ref().is_some_and(|e| e.contains("not the one"))
    });
    std::thread::sleep(Duration::from_secs(1));
    for restart in [true, false] {
        for name in ["a", "b", "default"] {
            assert!(pair.copies().join(name).join("CURRENT").exists());
        }
        assert!(!pair.status().connected);
        if restart {
            pair.stop();
            pair.start();
            std::thread::sleep(Duration::from_secs(1));
        }
    }
    // The disk is back.
    pair.main.take().unwrap().stop();
    std::fs::remove_dir_all(&data).unwrap();
    std::fs::rename(pair.dir.path().join("lost"), &data).unwrap();
    start(&mut pair);
    pair.compare();
}

#[test]
fn a_standby_that_goes_silent_or_floods_costs_the_primary_no_commit() {
    let mut pair = Pair::new();
    for name in ["a", "b"] {
        pair.create(name);
        for i in 0..100 {
            write(
                &pair.databases().get(name).unwrap(),
                &format!("n{i}"),
                i,
                50_000,
            );
        }
    }
    let writers = Writers::start(pair.databases(), &["a"], 200);
    pair.start();
    // In the middle of a copy.
    pair.wait("copying", |s| {
        s.graphs.values().any(|g| g.state == "copying")
    });
    pair.wire.set(HANG);
    // The graph of a hung copy can be dropped.
    let started = Instant::now();
    assert!(pair.databases().drop_online("b").unwrap());
    assert!(started.elapsed() < Duration::from_secs(5));
    // Someone with the token asks for everything, all the time, and reads no answer.
    let flood = runtime();
    let config = configuration(
        pair.dir.path(),
        Role::Standby,
        *pair.wire.to.lock().unwrap(),
    );
    for _ in 0..40 {
        let link = config.link(FIRST_EPOCH).unwrap();
        flood.spawn(async move {
            loop {
                if let Ok(mut connection) = link.call(RELEASE).await {
                    let graph = "a".to_owned();
                    let ask = Ask::Seed { graph };
                    while connection.say(&ask).await.is_ok() {}
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
    }
    std::thread::sleep(Duration::from_secs(4));
    let slowest = writers.stop();
    assert!(slowest < Duration::from_secs(3), "{slowest:?}");
    flood.shutdown_timeout(Duration::from_secs(1));
    pair.wire.set(PASS);
    pair.compare();
}

#[test]
fn a_difference_in_content_is_found_reported_and_copied_over() {
    let mut pair = Pair::new();
    pair.checks = 1024;
    pair.create("a");
    for i in 0..300 {
        write(
            &pair.databases().get("a").unwrap(),
            &format!("n{i}"),
            i,
            50_000,
        );
    }
    pair.start();
    pair.caught_up();
    // More than one stretch, while commits come in.
    let writers = Writers::start(pair.databases(), &["a"], 100);
    pair.wait("compared", |s| s.checked_bytes > 60 << 20);
    writers.stop();
    pair.caught_up();
    assert_eq!((pair.status().mismatches, pair.status().seeds), (0, 2));
    // Then it rests until something changes.
    let until = Instant::now() + Duration::from_secs(60);
    let mut compared = 0;
    while pair.status().checked_bytes != compared {
        assert!(Instant::now() < until);
        compared = pair.status().checked_bytes;
        std::thread::sleep(Duration::from_secs(1));
    }
    // As many operations as the primary made, but not the same ones.
    pair.stop();
    let database = pair.databases().get("a").unwrap();
    let before = database.latest_sequence();
    write(&database, "n1", 77, 100);
    let count = database.latest_sequence() - before;
    drop(database);
    {
        let path = pair.copies().join("a");
        let names = DB::list_cf(&Options::default(), &path).unwrap();
        let db = DB::open_cf(&Options::default(), &path, names).unwrap();
        for i in 0..count {
            db.put(format!("stray{i}"), b"").unwrap();
        }
    }
    pair.start();
    pair.wait("found", |s| s.mismatches == 1);
    let status = pair.status();
    assert!(describe(&status, now_ms()).contains("differences found 1"));
    pair.wait("copied", |s| s.seeds == 1);
    pair.caught_up();
    pair.wait("equal", |s| s.checked_bytes > 14 << 20);
    assert_eq!(pair.status().mismatches, 1);
    pair.compare();
}

/// A primary made up for the test, that answers with whatever `answer` does.
fn pretend<F: std::future::Future<Output = ()> + Send>(
    release: &'static str,
    answer: impl Fn(Ask, Connection) -> F + Clone + Send + Sync + 'static,
) -> (tempfile::TempDir, Runtime, Runtime, Standby) {
    let dir = tempfile::tempdir().unwrap();
    let (theirs, ours) = (runtime(), runtime());
    let (listener, address) = listen(&theirs);
    let config = configuration(dir.path(), Role::Standby, address);
    let link = Arc::new(config.link(FIRST_EPOCH).unwrap());
    let handle = move |mut connection: Connection| {
        let answer = answer.clone();
        async move {
            while let Ok(ask) = connection.hear::<Ask>(MAX_ASK).await {
                if let Ask::Watch = ask {
                    let place = Some(("identity".to_owned(), 5));
                    let graphs = Answer::Graphs {
                        instance: "x".into(),
                        complete: true,
                        changed: BTreeMap::from([("a".to_owned(), place)]),
                        gone: Vec::new(),
                    };
                    connection.say(&graphs).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                } else if let Ask::Definitions { have: digest } = ask {
                    let same = definitions::Definitions {
                        digest,
                        ..Default::default()
                    };
                    connection.say(&Answer::Definitions(same)).await.unwrap();
                } else {
                    return answer(ask, connection).await;
                }
            }
        }
    };
    theirs.spawn(link.serve(listener, release, handle, |_: LinkError| {}));
    let data_dir = dir.path().join("standby");
    let resources = crate::databases::resources(&server(&data_dir)).unwrap();
    let _in = ours.enter();
    let standby = Standby::start(&config, &data_dir, resources).unwrap();
    drop(_in);
    (dir, theirs, ours, standby)
}

fn hears(standby: &Standby, what: &str) {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let status = standby.shared.status();
        let shown = format!("{:?} {}", status.error, describe(&status, now_ms()));
        if shown.contains(what) {
            return;
        }
        assert!(Instant::now() < until, "{what:?} not in {shown}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_newer_primary_is_not_followed_and_an_older_one_is() {
    let nothing = |_: Ask, _: Connection| async {};
    let (_dir, theirs, ours, standby) = pretend("99.0.0", nothing);
    hears(&standby, "upgrade the standby first");
    assert!(standby.shared.status().graphs.is_empty());
    assert!(ours.block_on(standby.stop()));
    drop((theirs, ours));
    let (_dir, _theirs, ours, standby) = pretend("0.1.0", nothing);
    hears(&standby, "0.1.0");
    let until = Instant::now() + Duration::from_secs(10);
    while standby.shared.status().graphs.is_empty() {
        assert!(Instant::now() < until);
    }
    assert!(ours.block_on(standby.stop()));
}

#[test]
fn what_a_primary_sends_cannot_leave_the_directory_nor_be_installed_unchecked() {
    let cases: [(&str, &'static str, bool); 5] = [
        ("../token", "invalid peer RPC protocol", true),
        ("/tmp/x", "invalid peer RPC protocol", true),
        ("standby.following", "invalid peer RPC protocol", true),
        ("CURRENT", "missing, damaged", true),
        ("CURRENT", "invalid peer RPC protocol", false),
    ];
    for (file, what, digests) in cases {
        let name = file.to_owned();
        let answer = move |ask: Ask, mut connection: Connection| {
            let name = name.clone();
            async move {
                assert!(matches!(ask, Ask::Seed { .. }));
                let head = Answer::Seed {
                    identity: "identity".into(),
                    files: vec![(name.clone(), 3)],
                };
                let _ = connection.say(&head).await;
                let _ = connection.give(b"abc").await;
                let digest = digests.then(|| (name, "0".repeat(64)));
                let _ = connection
                    .say(&Answer::Digests(digest.into_iter().collect()))
                    .await;
                let _ = connection.hear::<Ask>(MAX_ASK).await;
            }
        };
        let (dir, _theirs, ours, standby) = pretend(RELEASE, answer);
        let token = std::fs::read(dir.path().join("token")).unwrap();
        hears(&standby, what);
        assert!(ours.block_on(standby.stop()));
        assert_eq!(std::fs::read(dir.path().join("token")).unwrap(), token);
        assert!(!dir.path().join("standby").join("a").exists());
    }
}

#[test]
fn no_copy_is_made_or_received_on_a_nearly_full_disk() {
    for role in [Role::Primary, Role::Standby] {
        let (dir, main, ours) = (tempfile::tempdir().unwrap(), runtime(), runtime());
        let (listener, address) = listen(&main);
        let config = |of: Role| StandbyConfig {
            min_free: ByteSize(if of == role { 1 << 60 } else { 1 }),
            ..configuration(dir.path(), of, address)
        };
        let theirs = dir.path().join("primary");
        let nobody = StandbyConfig {
            peer: SocketAddr::from(NOBODY).to_string(),
            ..config(Role::Primary)
        };
        let pair = main.block_on(prepare(&theirs, &nobody)).unwrap();
        let databases = Arc::new(Databases::open_all(&server(&theirs)).unwrap());
        let _in = main.enter();
        Primary::start(
            &config(Role::Primary),
            listener,
            &databases,
            (&*theirs, None),
            pair,
        )
        .unwrap();
        drop(_in);
        let copies = dir.path().join("standby");
        let resources = crate::databases::resources(&server(&copies)).unwrap();
        let _in = ours.enter();
        let standby = Standby::start(&config(Role::Standby), &copies, resources).unwrap();
        drop(_in);
        hears(
            &standby,
            match role {
                Role::Primary => "disk is nearly full",
                Role::Standby => "left free",
            },
        );
        assert!(ours.block_on(standby.stop()));
        assert!(stored(&copies).unwrap().is_empty());
        main.shutdown_timeout(Duration::from_secs(5));
    }
}

#[test]
fn a_directory_keeps_its_role() {
    let mut pair = Pair::new();
    pair.start();
    pair.caught_up();
    pair.stop();
    // The copies do not open as databases by accident.
    let standalone = server(&pair.copies());
    for refused in [
        Databases::open_all(&standalone).err(),
        Databases::open_existing(&standalone, "default").err(),
        pair.wires
            .block_on(prepare(
                &pair.copies(),
                &configuration(pair.dir.path(), Role::Primary, pair.peer),
            ))
            .err(),
    ] {
        let why = refused.unwrap();
        assert!(why.contains("tandby"), "{why}");
    }
    assert!(pair
        .copies()
        .join("default")
        .join("standby.following")
        .exists());
    // Nor is a server's data replaced by copies.
    let start = |data_dir: &Path| {
        let runtime = runtime();
        let _in = runtime.enter();
        let config = configuration(pair.dir.path(), Role::Standby, pair.peer);
        let resources = crate::databases::resources(&server(data_dir)).unwrap();
        Standby::start(&config, data_dir, resources).err().unwrap()
    };
    assert!(start(&pair.dir.path().join("primary")).contains("in use"));
    pair.main.take().unwrap().stop();
    assert!(start(&pair.dir.path().join("primary")).contains("Primary"));
    let own = pair.dir.path().join("own");
    drop(Databases::open_all(&server(&own)).unwrap());
    assert!(start(&own).contains("graphs of its own"));
    assert!(!own.join(MARKER).exists());
    // Without the file the primary goes on alone.
    drop(Databases::open_all(&server(&pair.dir.path().join("primary"))).unwrap());
}

impl Pair {
    /// `brainwire standby promote` on the copies.
    fn promote(&self, force: bool) -> Result<(), String> {
        let peer = *self.wire.to.lock().unwrap();
        let pair = configuration(self.dir.path(), Role::Standby, peer);
        promote(&server(&self.copies()), &pair, force)
    }

    fn marker(&self, side: &str) -> Marker {
        read_marker(&self.dir.path().join(side)).unwrap().unwrap()
    }

    /// The primary is gone; the names of its graphs.
    fn lose_primary(&mut self) -> Vec<String> {
        let names = self.databases().names();
        self.main.take().unwrap().stop();
        names
    }
}

fn value(databases: &Databases, name: &str, key: &str) -> Option<Value> {
    use brainwire_store::graph::{get_node, nodes_of_type};
    let database = databases.get(name).unwrap();
    let ty = database
        .catalog()
        .unwrap()
        .unwrap()
        .node_type("P")
        .unwrap()
        .id;
    let txn = database.begin();
    let nodes = nodes_of_type(&txn, ty).unwrap();
    let mut nodes = nodes
        .into_iter()
        .map(|id| get_node(&txn, id).unwrap().unwrap());
    let row = nodes.find(|node| node.entity_id == key)?.row;
    let numbers = row
        .columns
        .into_values()
        .filter(|v| matches!(v, Value::Int(_)));
    numbers.into_iter().next()
}

#[test]
fn a_promoted_copy_takes_over_and_the_old_primary_stays_closed() {
    let mut pair = Pair::new();
    for name in ["a", "b"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    let refused = |pair: &Pair, force: bool, why: &str| {
        let said = pair.promote(force).unwrap_err();
        assert!(said.contains(why), "{said}");
        let marker = pair.marker("standby");
        assert!(marker.role == Role::Standby && marker.epoch == 1);
    };
    // Not under a server that runs, whatever is asked for.
    refused(&pair, true, "in use");
    pair.stop();
    // Not beside a primary that runs. Nothing changed: it follows on.
    refused(&pair, false, "nothing was changed");
    write(&pair.databases().get("a").unwrap(), "y", 2, 100);
    pair.start();
    pair.caught_up();
    let seeds = pair.status().seeds;
    assert_eq!(seeds, 0);
    pair.stop();
    let names = pair.lose_primary();
    pair.promote(false).unwrap();
    pair.promote(false).unwrap();
    let marker = pair.marker("standby");
    assert!(marker.role == Role::Primary && marker.epoch == 2);
    assert_ne!(marker.instance, pair.marker("primary").instance);

    // The promoted server, and a call from it that nobody answers.
    let (main, address) = Main::start_on(pair.dir.path(), "standby", NOBODY.into()).unwrap();
    assert_eq!(main.databases.names(), names);
    assert_eq!(value(&main.databases, "a", "y"), Some(Value::Int(2)));
    write(&main.databases.get("a").unwrap(), "z", 3, 100);
    assert!(!pair.copies().join("a").join("standby.following").exists());
    // The old primary comes back: it learns of it before it opens a graph, and for good.
    for peer in [address, NOBODY.into()] {
        let why = Main::start_on(pair.dir.path(), "primary", peer)
            .err()
            .unwrap();
        assert!(why.contains("was promoted (epoch 2"), "{why}");
    }
    let old = pair.dir.path().join("primary");
    let why = Databases::open_all(&server(&old)).err().unwrap();
    assert!(why.contains("was replaced"), "{why}");
    // Its copy of the old history is not followed on, an empty directory is.
    std::fs::rename(&old, pair.dir.path().join("kept")).unwrap();
    let follower = StandbyConfig {
        check_mib_per_sec: 1024,
        ..configuration(pair.dir.path(), Role::Standby, address)
    };
    let ours = runtime();
    let follow = |data_dir: &Path| {
        let resources = crate::databases::resources(&server(data_dir)).unwrap();
        let _in = ours.enter();
        Standby::start(&follower, data_dir, resources).unwrap()
    };
    let standby = follow(&old);
    let until = Instant::now() + Duration::from_secs(60);
    let level = |status: Status| {
        status.epoch == 2
            && status.checked_bytes > 0
            && names.iter().all(|name| {
                let latest = main.databases.get(name).unwrap().latest_sequence();
                let graph = status.graphs.get(name);
                graph.is_some_and(|g| g.sequence == latest && g.state == "following")
            })
    };
    while !level(standby.shared.status()) {
        let shown = describe(&standby.shared.status(), now_ms());
        assert!(Instant::now() < until, "{shown}");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(ours.block_on(standby.stop()));
    main.stop();
    for name in names {
        same(&pair.copies().join(&name), &old.join(&name));
    }
}

#[test]
fn a_copy_of_the_old_history_does_not_follow_the_promoted_server() {
    let mut pair = Pair::new();
    pair.start();
    pair.caught_up();
    pair.stop();
    // The primary was itself promoted meanwhile, as far as this copy can tell.
    pair.main.take().unwrap().stop();
    let data = pair.dir.path().join("primary");
    let marker = Marker {
        epoch: 5,
        ..pair.marker("primary")
    };
    write_marker(&data, &marker).unwrap();
    let (main, address) = Main::start(pair.dir.path());
    pair.main = Some(main);
    *pair.wire.to.lock().unwrap() = address;
    pair.start();
    pair.wait("refused", |s| {
        s.error
            .as_ref()
            .is_some_and(|e| e.contains("empty directory"))
    });
    assert_eq!(pair.marker("standby").epoch, 1);
}

#[test]
fn a_running_primary_takes_no_commit_once_its_standby_was_promoted() {
    let mut pair = Pair::new();
    let (fence, peer) = Wire::start(&pair.wires, NOBODY.into());
    pair.main.take().unwrap().stop();
    let start = |pair: &Pair| Main::start_on(pair.dir.path(), "primary", peer).unwrap();
    let (main, address) = start(&pair);
    pair.main = Some(main);
    *pair.wire.to.lock().unwrap() = address;
    pair.create("a");
    pair.start();
    pair.caught_up();
    pair.stop();
    // Somebody insists, while the old primary runs.
    assert!(pair.promote(false).is_err());
    pair.promote(true).unwrap();
    let (promoted, address) = Main::start_on(pair.dir.path(), "standby", address).unwrap();
    // As long as they do not reach each other, both take commits.
    write(&pair.databases().get("a").unwrap(), "lost", 1, 10);
    write(&promoted.databases.get("a").unwrap(), "kept", 1, 10);
    *fence.to.lock().unwrap() = address;
    let main = pair.main.as_ref().unwrap();
    let stopped = async {
        let wait = stop_or_replaced(std::future::pending(), Some(main.primary.clone()));
        tokio::time::timeout(Duration::from_secs(30), wait).await
    };
    pair.wires.block_on(stopped).expect("it stops");
    let database = main.databases.get("a").unwrap();
    let before = database.latest_sequence();
    let mut txn = database.begin();
    let catalog = database.catalog().unwrap().unwrap();
    brainwire_store::graph::merge_node(&mut txn, &catalog, "P", "late", &BTreeMap::new()).unwrap();
    let why = txn.commit().unwrap_err().to_string();
    assert!(why.contains("was promoted"), "{why}");
    assert_eq!(database.latest_sequence(), before);
    drop(database);
    assert_eq!(pair.marker("primary").fenced, Some(2));
    // The new one goes on.
    write(&promoted.databases.get("a").unwrap(), "more", 2, 10);
    assert!(pair.marker("standby").fenced.is_none());

    // The promotion was a mistake: the old primary can be taken back, by the same rules.
    pair.main.take().unwrap().stop();
    let old = server(&pair.dir.path().join("primary"));
    let config = |peer| configuration(pair.dir.path(), Role::Primary, peer);
    assert!(promote(&old, &config(address), false).is_err());
    promoted.stop();
    promote(&old, &config(address), false).unwrap();
    assert!(pair.marker("primary").fenced.is_none() && pair.marker("primary").epoch == 3);
    let (main, address) = start(&pair);
    assert_eq!(value(&main.databases, "a", "lost"), Some(Value::Int(1)));
    let why = Main::start_on(pair.dir.path(), "standby", address)
        .err()
        .unwrap();
    assert!(why.contains("epoch 3"), "{why}");
    main.stop();
}

#[test]
fn a_later_epoch_of_another_pair_stops_nobody() {
    let dir = tempfile::tempdir().unwrap();
    let theirs = runtime();
    let (listener, address) = listen(&theirs);
    let stranger = StandbyConfig {
        cluster_id: "two".into(),
        ..configuration(dir.path(), Role::Primary, NOBODY.into())
    };
    let link = Arc::new(stranger.link(9).unwrap());
    let nothing = |_: Connection| async {};
    theirs.spawn(link.serve(listener, RELEASE, nothing, |_: LinkError| {}));
    let (main, _) = Main::start_on(dir.path(), "primary", address).unwrap();
    let link = configuration(dir.path(), Role::Primary, address).link(FIRST_EPOCH);
    let asked = primary::promoted(link.as_ref().unwrap());
    let why = main.runtime.block_on(asked).unwrap_err();
    assert!(why.unwrap().contains("not proven"));
    // Nor does an empty standby join it.
    let config = configuration(dir.path(), Role::Standby, address);
    let copies = dir.path().join("standby");
    let resources = crate::databases::resources(&server(&copies)).unwrap();
    let _in = theirs.enter();
    let standby = Standby::start(&config, &copies, resources).unwrap();
    drop(_in);
    hears(&standby, "wrong token or cluster ID");
    assert_eq!(read_marker(&copies).unwrap().unwrap().epoch, FIRST_EPOCH);
    assert!(theirs.block_on(standby.stop()));
    main.stop();
}

#[test]
fn a_copy_that_is_not_whole_is_never_served() {
    let mut pair = Pair::new();
    pair.checks = 1024;
    for name in ["differs", "missing", "stale", "torn", "whole"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    pair.stop();
    {
        // One sequence further, by another row than the primary's.
        let database = pair.databases().get("differs").unwrap();
        let before = database.latest_sequence();
        write(&database, "x", 2, 100);
        let path = pair.copies().join("differs");
        let names = DB::list_cf(&Options::default(), &path).unwrap();
        let db = DB::open_cf(&Options::default(), &path, names).unwrap();
        for i in before..database.latest_sequence() {
            db.put(format!("stray{i}"), b"").unwrap();
        }
    }
    // As after a change that the log cannot carry.
    let identity = pair.dir.path().join("primary/stale/standby.identity");
    std::fs::remove_file(identity).unwrap();
    pair.restart_primary();
    std::fs::remove_dir_all(pair.copies().join("missing")).unwrap();
    // No new copy arrives any more, so each trouble stays.
    pair.min_free = ByteSize(1 << 60);
    pair.start();
    pair.wait("found", |s| {
        s.mismatches == 1
            && s.graphs["stale"].stale.is_some()
            && s.graphs["differs"].stale.is_some()
            && s.graphs["whole"].state == "following"
            && s.graphs["missing"].state != "following"
    });
    // A copy of another history is never shown as fresh, whatever the primary says meanwhile.
    let held = |s: &Status| ["stale", "differs"].map(|g| s.graphs[g].holds_until_ms);
    let before = held(&pair.status());
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(held(&pair.status()), before);
    std::thread::sleep(STATUS_EVERY * 2);
    pair.stop();
    pair.lose_primary();
    std::fs::create_dir(pair.copies().join(".arriving-missing")).unwrap();
    let current = pair.copies().join("torn").join("CURRENT");
    std::fs::write(current, "MANIFEST-999999\n").unwrap();
    // The text goes to the operator's terminal; what decides is in the list.
    let mut problems = Vec::new();
    promote::copies(&server(&pair.copies()), &mut problems).unwrap();
    let said = problems.join("\n");
    for name in ["differs", "torn"] {
        assert!(
            said.contains(&format!("graph {name} will not be served")),
            "{said}"
        );
    }
    assert!(
        said.contains("graph missing was never copied whole"),
        "{said}"
    );
    assert!(
        said.contains("graph stale stays at an old moment"),
        "{said}"
    );
    assert!(
        !said.contains("whole will") && !said.contains("graph whole"),
        "{said}"
    );
    assert!(pair.promote(false).is_err());
    assert!(pair.marker("standby").role == Role::Standby);
    pair.promote(true).unwrap();
    for _ in 0..2 {
        let (main, _) = Main::start_on(pair.dir.path(), "standby", NOBODY.into()).unwrap();
        assert_eq!(main.databases.names(), ["default", "stale", "whole"]);
        assert_eq!(value(&main.databases, "stale", "x"), Some(Value::Int(1)));
        assert!(!pair.copies().join(".arriving-missing").exists());
        main.stop();
    }
}

#[test]
fn a_copy_that_someone_opened_is_closed_by_a_forced_promotion() {
    let mut pair = Pair::new();
    for name in ["opened", "whole"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    pair.stop();
    pair.lose_primary();
    // As `brainwire cypher` did: the copy is a database now, and holds what the primary lacks.
    let resources = crate::databases::resources(&server(&pair.copies())).unwrap();
    let mine = Database::open(&pair.copies().join("opened"), &resources).unwrap();
    write(&mine, "stray", 9, 10);
    drop(mine);
    let mut problems = Vec::new();
    promote::copies(&server(&pair.copies()), &mut problems).unwrap();
    assert!(problems
        .join("\n")
        .contains("graph opened will not be served"));
    assert!(pair.promote(false).is_err());
    pair.promote(true).unwrap();
    let (main, _) = Main::start_on(pair.dir.path(), "standby", NOBODY.into()).unwrap();
    assert_eq!(main.databases.names(), ["default", "whole"]);
    main.stop();
}

#[test]
fn a_copy_that_cannot_be_opened_is_said_to_stop_the_server() {
    use std::os::unix::fs::PermissionsExt;
    let mut pair = Pair::new();
    for name in ["locked", "whole"] {
        pair.create(name);
        write(&pair.databases().get(name).unwrap(), "x", 1, 100);
    }
    pair.start();
    pair.caught_up();
    pair.stop();
    pair.lose_primary();
    let path = pair.copies().join("locked");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o0)).unwrap();
    if std::fs::read_dir(&path).is_ok() {
        return; // root opens it all the same
    }
    let mut problems = Vec::new();
    let result = promote::copies(&server(&pair.copies()), &mut problems);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    result.unwrap();
    let said = problems.join("\n");
    assert!(
        said.contains("graph locked")
            && said.contains("move this directory away")
            && !said.contains("graph locked will not be served"),
        "{said}"
    );
}

#[test]
fn definitions_of_virtual_graphs_are_copied_without_a_secret() {
    use brainwire_virtual::{catalog, hybrid};
    let mut pair = Pair::new();
    let (theirs, ours) = (pair.dir.path().join("primary"), pair.copies());
    let define = |name: &str, path: &str| {
        let text = format!(
            r#"{{"version":"1","source":{{"kind":"files","tables":{{"t":{{"path":"{path}","format":"parquet"}}}}}},
               "nodes":[{{"label":"A","table":"t","key":["id"]}}]}}"#
        );
        let mapping = brainwire_virtual::mapping::VirtualMapping::from_json(&text).unwrap();
        catalog::replace(&theirs, name, &mapping).unwrap();
    };
    define("kept", "/data/one.parquet");
    define("changed", "/data/one.parquet");
    define("dropped", "/data/one.parquet");
    define("leaks", "/data/password=HUSH.parquet");
    let link_text = r#"{"version":"1","attach":["kept"],"links":[{"type":"R","virtual":"kept","table":"t","key":["id"],
        "source":{"label":"A","columns":["id"]},"target":{"label":"P","columns":["p"]}}]}"#;
    let link = hybrid::HybridDefinition::from_json(link_text).unwrap();
    hybrid::save(&theirs, "default", &link).unwrap();
    // It loads, and the credential is in the name of a key, not in a text.
    let leaky = link_text.replace(
        r#""links":[{"#,
        r#""links":[{"constants":{"api_key":"HUSH"},"#,
    );
    let leaky = hybrid::HybridDefinition::from_json(&leaky).unwrap();
    hybrid::save(&theirs, "other", &leaky).unwrap();
    let broken = catalog::definitions_dir(&theirs).join("broken.json");
    std::fs::write(&broken, r#"{"password": "HUSH"}"#).unwrap();
    pair.start();
    pair.caught_up();
    let copied = |pair: &Pair, name: &str| {
        let theirs = catalog::read_raw(&pair.dir.path().join("primary"), name).ok();
        let ours = catalog::read_raw(&pair.copies(), name).ok();
        theirs.is_some() && ours == theirs
    };
    pair.wait("left out", |s| s.left_out.len() == 3);
    for name in ["kept", "changed", "dropped"] {
        assert!(copied(&pair, name), "{name}");
    }
    assert_eq!(hybrid::load(&ours, "default").unwrap(), Some(link));
    let shown = describe(&pair.status(), now_ms());
    assert!(
        shown.contains("leaks is not copied: it seems to hold a credential"),
        "{shown}"
    );
    assert!(
        shown.contains("broken is not copied: it does not load"),
        "{shown}"
    );
    assert!(
        shown.contains("other is not copied: it seems to hold a credential"),
        "{shown}"
    );
    // They follow, and the same after a restart; only what changed is written.
    define("changed", "/data/two.parquet");
    catalog::remove(&theirs, "dropped").unwrap();
    hybrid::remove(&theirs, "default").unwrap();
    std::fs::remove_file(&broken).unwrap();
    pair.wait("followed", |s| {
        s.left_out.len() == 2
            && copied(&pair, "changed")
            && !catalog::definitions_dir(&ours)
                .join("dropped.json")
                .exists()
            && hybrid::load(&ours, "default").unwrap().is_none()
    });
    pair.stop();
    let kept = catalog::definitions_dir(&ours).join("kept.json");
    let written = std::fs::metadata(&kept).unwrap().modified().unwrap();
    pair.start();
    pair.wait("again", |s| s.connected && s.left_out.len() == 2);
    std::thread::sleep(STATUS_EVERY * 2);
    pair.stop();
    assert_eq!(
        std::fs::metadata(&kept).unwrap().modified().unwrap(),
        written
    );
    // Nowhere on this side.
    let mut left = vec![ours.clone()];
    while let Some(dir) = left.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                left.push(path);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                assert!(!bytes.windows(4).any(|w| w == b"HUSH"), "{path:?}");
            }
        }
    }
    // Definitions are graphs of a server's own: no standby begins on them.
    pair.lose_primary();
    assert!(definitions::any(&ours).unwrap());
    pair.promote(false).unwrap();
}

#[test]
fn a_definition_that_could_not_be_written_is_tried_again() {
    use brainwire_virtual::catalog;
    let mut pair = Pair::new();
    let (theirs, ours) = (pair.dir.path().join("primary"), pair.copies());
    let text = r#"{"version":"1","source":{"kind":"files","tables":{"t":{"path":"/data/one.parquet","format":"parquet"}}},
        "nodes":[{"label":"A","table":"t","key":["id"]}]}"#;
    let mapping = brainwire_virtual::mapping::VirtualMapping::from_json(text).unwrap();
    catalog::replace(&theirs, "late", &mapping).unwrap();
    // Nothing can be written under that name yet: a directory sits where its temporary file goes.
    let in_the_way = catalog::definitions_dir(&ours).join(".late.tmp");
    std::fs::create_dir_all(&in_the_way).unwrap();
    pair.start();
    pair.wait("left out", |s| s.left_out.contains_key("late"));
    std::fs::remove_dir(&in_the_way).unwrap();
    pair.wait("written", |s| {
        s.left_out.is_empty() && catalog::read_raw(&ours, "late").is_ok()
    });
}

#[test]
fn what_looks_like_a_credential_is_one() {
    for text in [
        "postgres:host=db password=x",
        "postgres:host=db PASSWORD = 'x'",
        "postgres://user:x@db/lake",
        "s3://bucket/t?X-Amz-Signature=x",
        "s3://bucket/t?X-Amz-Security-Token=x",
        "https://account.blob.example/t?sv=1&sig=x",
        "https://account.blob.example/t?sv=1&s%69g%3Dx",
        "https://host/t?access_token=x",
        "AccountKey=x;",
        "AKIAABCDEFGHIJKLMNOP",
        "secret: x",
        "SECRET 'x'",
        "https://ghp_x@host/repo",
    ] {
        assert!(definitions::secret(text), "{text}");
    }
    for text in [
        "/data/tokens.parquet",
        "password_hash",
        "postgres:host=db dbname=lake user=reader",
        "abfss://container@account.dfs.example/t",
        "s3://bucket/passwords/2024/*.parquet",
        "https://host/t.parquet",
        "SECRETS are not here",
    ] {
        assert!(!definitions::secret(text), "{text}");
    }
}

#[test]
fn another_access_policy_is_no_reason_to_serve() {
    let mut pair = Pair::new();
    pair.start();
    pair.caught_up();
    pair.wait("policy", |s| s.policy.as_deref() == Some(""));
    std::thread::sleep(STATUS_EVERY * 2);
    pair.stop();
    pair.lose_primary();
    let policy = pair.dir.path().join("policy.json");
    let mut config = server(&pair.copies());
    let hash = "0".repeat(64);
    let text = format!(
        r#"{{"principals":[{{"id":"a","token_sha256":"{hash}","graphs":{{"default":"read"}},"instance_admin":false}}]}}"#
    );
    std::fs::write(&policy, text).unwrap();
    config.server.auth_file = Some(policy.clone());
    let mut problems = Vec::new();
    promote::copies(&config, &mut problems).unwrap();
    assert!(
        problems.len() == 1 && problems[0].contains("access policy"),
        "{problems:?}"
    );
    // One that does not load is no policy at all.
    std::fs::write(&policy, "{").unwrap();
    let to = configuration(pair.dir.path(), Role::Standby, NOBODY.into());
    assert!(promote(&config, &to, true).is_err());
    assert!(pair.marker("standby").role == Role::Standby);
}

#[test]
fn a_returning_primary_waits_for_a_peer_that_is_open_but_silent() {
    let dir = tempfile::tempdir().unwrap();
    let on = runtime();
    let (silent, address) = listen(&on);
    // Accepts and never answers: a promoted server that is still opening its graphs.
    let keep = on.spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
        }
    });
    let config = configuration(dir.path(), Role::Primary, address);
    let started = Instant::now();
    let why = on
        .block_on(prepare_within(dir.path(), &config, Duration::from_secs(8)))
        .err()
        .expect("it must not start");
    assert!(
        why.contains("does not answer") && started.elapsed() >= Duration::from_secs(8),
        "{why}"
    );
    keep.abort();
    // Nobody at the address: today's rule, it goes on.
    let nobody = {
        let (closed, address) = listen(&on);
        drop(closed);
        address
    };
    let config = configuration(dir.path(), Role::Primary, nobody);
    let started = Instant::now();
    assert!(on
        .block_on(prepare_within(dir.path(), &config, Duration::from_secs(8)))
        .is_ok());
    assert!(started.elapsed() < Duration::from_secs(5));
}
