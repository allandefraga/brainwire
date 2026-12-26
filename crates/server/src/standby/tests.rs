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
}

impl Main {
    fn start(dir: &Path) -> (Main, SocketAddr) {
        let runtime = runtime();
        let (listener, address) = listen(&runtime);
        let config = configuration(dir, Role::Primary, address);
        let server = server(&dir.join("primary"));
        let instance = prepare(&server.server.data_dir, &config).unwrap();
        let kept = Some((config.retention_secs, config.min_free.0));
        let databases = Arc::new(Databases::open_for_standby(&server, kept).unwrap());
        databases.start_index_workers();
        let data_dir = &server.server.data_dir;
        let _in = runtime.enter();
        Primary::start(&config, listener, &databases, data_dir, instance).unwrap();
        drop(_in);
        (Main { runtime, databases }, address)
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
        }
    }

    fn start(&mut self) {
        let runtime = runtime();
        let config = StandbyConfig {
            check_mib_per_sec: self.checks,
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
    let (mut early, mut late) = (0, 0);
    for _ in 0..60 {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        pair.wire
            .left
            .store(1 + (random >> 40) % (1 << 20), Relaxed);
        std::thread::sleep(Duration::from_millis(100));
        match pair.status().seeds {
            0..=2 => early += 1,
            _ => late += 1,
        }
    }
    assert!(early > 2 && late > 2, "cut {early} copies and {late} pages");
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
        let link = config.link().unwrap();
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
    let link = Arc::new(config.link().unwrap());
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
        let instance = prepare(&theirs, &config(Role::Primary)).unwrap();
        let databases = Arc::new(Databases::open_all(&server(&theirs)).unwrap());
        let _in = main.enter();
        Primary::start(
            &config(Role::Primary),
            listener,
            &databases,
            &theirs,
            instance,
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
        prepare(
            &pair.copies(),
            &configuration(pair.dir.path(), Role::Primary, pair.peer),
        )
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
    assert!(start(&pair.dir.path().join("primary")).contains("Primary"));
    let own = pair.dir.path().join("own");
    drop(Databases::open_all(&server(&own)).unwrap());
    assert!(start(&own).contains("graphs of its own"));
    assert!(!own.join(MARKER).exists());
    // Without the file the primary goes on alone.
    pair.main.take().unwrap().stop();
    drop(Databases::open_all(&server(&pair.dir.path().join("primary"))).unwrap());
}
