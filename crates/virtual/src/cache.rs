//! The local sorted cache of a virtual graph (docs §13): the mapped columns of every table in one
//! DuckDB file, node tables sorted by key and each edge table twice (by source, by target), in
//! 4,096-row groups whose min/max let DuckDB's join filters skip most of a table.
//!
//! A transaction reads a generation only when it was built from exactly the snapshot the
//! transaction reads (its `cache_token`); otherwise it reads the source and a rebuild for its
//! token is requested. One build runs per graph at a time; a request during a build is kept
//! (the latest only) and runs after it. Across graphs, builds take turns through one gate.
//!
//! Every instance of a graph in the process (two stored graphs that reopen the same attached
//! graph each open one) shares its directory, [`Store`]: one builder at a time under the gate
//! and an exclusive file lock, each build published as a snapshot directory renamed into place
//! whole, and an instance asking for a token another one published attaches that snapshot
//! instead of building it again. A snapshot is removed when no instance uses it.
use crate::duck::{open_build, quote, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::{AclColumns, VirtualMapping};
use crate::sql::quote_ident as ident;
use crate::translate::{cache_edge_table, cache_node_table};
use duckdb::Connection;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

/// After a failed build, how long the same token waits before it is built again.
const BACKOFF: Duration = Duration::from_secs(30);

/// One cache build at a time across the process: a build opens its own DuckDB with the graph's
/// memory, threads and spill, so concurrent builds of many graphs would multiply that.
// ponytail: one global gate; a semaphore of N if builds queue for too long.
static BUILD_GATE: Mutex<()> = Mutex::new(());

/// A published build: a directory holding `cache.duckdb`, renamed into place once complete, so a
/// reader never sees a partial file. Removed when the last instance attaching it lets it go.
struct Snapshot {
    dir: PathBuf,
}

impl Snapshot {
    fn file(&self) -> PathBuf {
        self.dir.join("cache.duckdb")
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A graph's cache directory, shared by its instances in the process.
struct Store {
    dir: PathBuf,
    /// The live snapshots, by token.
    published: Mutex<HashMap<String, Weak<Snapshot>>>,
    next: std::sync::atomic::AtomicU64,
}

/// The stores in use, by directory: the first instance empties the directory (derived data),
/// later ones share it.
static STORES: Mutex<Vec<(PathBuf, Weak<Store>)>> = Mutex::new(Vec::new());

impl Store {
    fn open(dir: PathBuf) -> std::io::Result<Arc<Self>> {
        let mut stores = STORES.lock().unwrap_or_else(|e| e.into_inner());
        stores.retain(|(_, s)| s.strong_count() > 0);
        if let Some(s) = stores
            .iter()
            .find(|(d, _)| *d == dir)
            .and_then(|(_, s)| s.upgrade())
        {
            return Ok(s);
        }
        crate::discovery::private_dir(&dir)?;
        let store = Arc::new(Self {
            dir: dir.clone(),
            published: Mutex::default(),
            next: Default::default(),
        });
        stores.push((dir, Arc::downgrade(&store)));
        Ok(store)
    }

    fn find(&self, token: &str) -> Option<Arc<Snapshot>> {
        let published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        published.get(token).and_then(Weak::upgrade)
    }

    fn publish(&self, token: &str, work: tempfile::TempDir) -> std::io::Result<Arc<Snapshot>> {
        let n = self.next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = self.dir.join(format!("snap-{n}"));
        std::fs::rename(work.keep(), &dir)?;
        let snap = Arc::new(Snapshot { dir });
        let mut published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        published.retain(|_, s| s.strong_count() > 0);
        published.insert(token.to_string(), Arc::downgrade(&snap));
        Ok(snap)
    }
}

/// Bytes of the files under `path` (a file or a directory tree).
pub(crate) fn tree_bytes(path: &Path) -> u64 {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| tree_bytes(&e.path()))
            .sum(),
        Ok(m) => m.len(),
        Err(_) => 0,
    }
}

/// Housekeeping of the cache root (docs/guides/housekeeping.md): removes what no instance in
/// this process uses — the directory of a graph no instance has open (dropped or replaced),
/// and in a graph's directory the snapshots no instance attaches and the work directories of
/// builds that are no longer running. A directory whose build lock is held (a build is
/// running, here or in another process) is left alone. Returns the entries and bytes removed.
pub fn sweep(root: &Path) -> (u64, u64) {
    // Held throughout: no instance opens (and empties) a graph's directory meanwhile.
    let stores = STORES.lock().unwrap_or_else(|e| e.into_inner());
    let (mut removed, mut bytes) = (0, 0);
    let mut remove = |path: &Path| {
        let size = tree_bytes(path);
        let gone = if path.is_dir() {
            std::fs::remove_dir_all(path)
        } else {
            std::fs::remove_file(path)
        };
        if gone.is_ok() {
            removed += 1;
            bytes += size;
        }
    };
    for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        // No builder can start here while this lock is held (`build` takes it first).
        let Ok(lock) = std::fs::File::create(dir.join(".lock")) else {
            continue;
        };
        if lock.try_lock().is_err() {
            continue;
        }
        let store = stores
            .iter()
            .find(|(d, _)| *d == dir)
            .and_then(|(_, s)| s.upgrade());
        let Some(store) = store else {
            drop(lock);
            remove(&dir);
            continue;
        };
        let live: Vec<PathBuf> = store
            .published
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter_map(Weak::upgrade)
            .map(|s| s.dir.clone())
            .collect();
        for item in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = item.path();
            let name = item.file_name().to_string_lossy().into_owned();
            let stale =
                (name.starts_with("snap-") && !live.contains(&path)) || name.starts_with("build-");
            if stale {
                remove(&path);
            }
        }
    }
    (removed, bytes)
}

/// The serving instance's side of the cache: the connection that attaches and detaches
/// generations, and the generations whose `DETACH` failed (retried on each swap and when the
/// last reference goes, at shutdown).
struct Attached {
    serving: Mutex<Connection>,
    stale: Mutex<Vec<(String, Arc<Snapshot>)>>,
    #[cfg(test)]
    fail_detach: std::sync::atomic::AtomicBool,
}

impl Attached {
    /// Detaches `alias`; `false` (logged) when DuckDB refuses. Its snapshot goes when the
    /// caller drops it, unless another instance still attaches it.
    fn detach(&self, alias: &str) -> bool {
        #[cfg(test)]
        if self.fail_detach.swap(false, Ordering::SeqCst) {
            return false;
        }
        let detached = match self.serving.lock() {
            Ok(c) => c
                .execute_batch(&format!("DETACH {alias}"))
                .map_err(|e| e.to_string()),
            Err(_) => Err("serving connection poisoned".into()),
        };
        match detached {
            Ok(()) => true,
            Err(e) => {
                eprintln!("virtual graph cache {alias}: detach failed, retried later: {e}");
                false
            }
        }
    }

    fn release(&self, alias: String, snapshot: Arc<Snapshot>) {
        if !self.detach(&alias) {
            if let Ok(mut stale) = self.stale.lock() {
                stale.push((alias, snapshot));
            }
        }
    }

    fn retry(&self) {
        let Ok(mut stale) = self.stale.lock() else {
            return;
        };
        stale.retain(|(alias, _)| !self.detach(alias));
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.retry();
    }
}

/// One built cache file, attached read-only to the serving instance as `alias`. Dropped when it
/// is neither current nor held by a transaction: then it is detached and its file deleted.
pub struct Generation {
    pub(crate) alias: String,
    token: String,
    snapshot: Option<Arc<Snapshot>>,
    attached: Arc<Attached>,
}

impl Drop for Generation {
    fn drop(&mut self) {
        if let Some(snapshot) = self.snapshot.take() {
            self.attached
                .release(std::mem::take(&mut self.alias), snapshot);
        }
    }
}

struct Request {
    token: String,
    snapshot: Option<u64>,
    pins: Vec<String>,
    /// A `unity` or `fabric` source's extension loads and secrets (credentials).
    vended: String,
}

#[derive(Default)]
struct State {
    current: Option<Arc<Generation>>,
    /// The token being built.
    building: Option<String>,
    /// The latest request made during a build.
    pending: Option<Request>,
    /// The last token whose build failed, and when.
    failed: Option<(String, Instant)>,
    generations: u64,
}

impl State {
    fn backing_off(&self, token: &str, backoff: Duration) -> bool {
        self.failed
            .as_ref()
            .is_some_and(|(t, at)| t == token && at.elapsed() < backoff)
    }
}

struct Shared {
    graph: String,
    store: Arc<Store>,
    mapping: VirtualMapping,
    /// What the mapping copies (tables, columns, order): part of every token, so an instance
    /// opened on a new mapping never attaches a snapshot built for the old one, which shares
    /// the directory and the source snapshot but lacks the new tables.
    fingerprint: String,
    options: DuckOptions,
    attached: Arc<Attached>,
    state: Mutex<State>,
    backoff: Duration,
    #[cfg(test)]
    panic_build: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    fail_build: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    builds: std::sync::atomic::AtomicU32,
    /// A test holds it to keep a build from starting.
    #[cfg(test)]
    hold: Mutex<()>,
    /// Each build's start and end, taken inside the gate.
    #[cfg(test)]
    spans: Mutex<Vec<(Instant, Instant)>>,
    #[cfg(test)]
    slow_build: std::sync::atomic::AtomicBool,
}

pub(crate) struct Cache(Arc<Shared>);

impl Cache {
    /// The cache of `graph` under `root/<graph>`, emptied first (the cache is derived data)
    /// unless another instance of the graph uses it.
    pub fn new(
        graph: &str,
        root: &Path,
        mapping: &VirtualMapping,
        options: &DuckOptions,
        source: &DuckSource,
    ) -> Result<Self, VirtualError> {
        Self::with_backoff(graph, root, mapping, options, source, BACKOFF)
    }

    fn with_backoff(
        graph: &str,
        root: &Path,
        mapping: &VirtualMapping,
        options: &DuckOptions,
        source: &DuckSource,
        backoff: Duration,
    ) -> Result<Self, VirtualError> {
        let dir = root.join(graph);
        let store = Store::open(dir.clone())
            .map_err(|e| VirtualError::Source(format!("cache {}: {e}", dir.display())))?;
        Ok(Self(Arc::new(Shared {
            graph: graph.into(),
            store,
            fingerprint: fingerprint(mapping),
            mapping: mapping.clone(),
            options: options.clone(),
            attached: Arc::new(Attached {
                serving: Mutex::new(source.connection()?),
                stale: Mutex::default(),
                #[cfg(test)]
                fail_detach: Default::default(),
            }),
            state: Mutex::default(),
            backoff,
            #[cfg(test)]
            panic_build: Default::default(),
            #[cfg(test)]
            fail_build: Default::default(),
            #[cfg(test)]
            builds: Default::default(),
            #[cfg(test)]
            hold: Mutex::default(),
            #[cfg(test)]
            spans: Mutex::default(),
            #[cfg(test)]
            slow_build: Default::default(),
        })))
    }

    /// What a generation built for `txn` is keyed by: what it reads, and what it copies.
    fn token(&self, txn: &SourceTxn) -> String {
        format!("{}|mapping:{}", txn.cache_token(), self.0.fingerprint)
    }

    /// The ready generation when it was built from exactly what `txn` reads; otherwise `None`
    /// (the transaction reads the source) and a build for `txn`'s snapshot is requested, unless
    /// that token failed less than the backoff ago.
    pub fn lookup(&self, txn: &SourceTxn) -> Option<Arc<Generation>> {
        let token = self.token(txn);
        let mut st = self.0.state.lock().ok()?;
        if let Some(g) = st.current.as_ref().filter(|g| g.token == token) {
            return Some(Arc::clone(g));
        }
        // Already building: a newer pending request stays.
        if st.building.as_ref() == Some(&token) || st.backing_off(&token, self.0.backoff) {
            return None;
        }
        let request = Request {
            token: token.clone(),
            snapshot: txn.snapshot(),
            pins: txn.pins().to_vec(),
            vended: txn.vended().to_string(),
        };
        if st.building.is_some() {
            st.pending = Some(request);
        } else {
            st.building = Some(token);
            let shared = Arc::clone(&self.0);
            let build = move || run(&shared, request);
            if brainwire_core::threads::spawn("bw-virtual-cache", build).is_err() {
                // Reads stay on the source; the next one asks again.
                st.building = None;
            }
        }
        None
    }
}

/// Builds `request`, then whatever was requested meanwhile, until nothing is pending. A failure
/// (an error or a panic) is logged with the graph name and leaves reads on the source; the same
/// token builds again only after the backoff, another token at once.
fn run(shared: &Shared, mut request: Request) {
    loop {
        let id = match shared.state.lock() {
            Ok(mut st) => {
                st.generations += 1;
                st.generations
            }
            Err(_) => return,
        };
        let built = {
            // Taken outside `catch_unwind`, so a panicking build never poisons it.
            let _gate = BUILD_GATE.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(test)]
            let start = Instant::now();
            let built = std::panic::catch_unwind(AssertUnwindSafe(|| build(shared, &request, id)))
                .unwrap_or_else(|_| Err(VirtualError::Source("the build panicked".into())));
            #[cfg(test)]
            shared.spans.lock().unwrap().push((start, Instant::now()));
            built
        };
        // A poisoned lock still holds consistent state: every update under it is one assignment.
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let old = match built {
            Ok(g) => {
                st.failed = None;
                st.current.replace(Arc::new(g))
            }
            Err(e) => {
                eprintln!(
                    "virtual graph '{}': cache build failed, reading the source: {e}",
                    shared.graph
                );
                st.failed = Some((request.token.clone(), Instant::now()));
                None
            }
        };
        drop(st);
        // Earlier refusals are retried on each swap; the old one is detached here unless a
        // transaction still holds it. Both before `building` clears, so an idle cache has
        // released what it will release.
        shared.attached.retry();
        drop(old);
        let mut st = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let next = st.pending.take().filter(|r| {
            st.current.as_ref().is_none_or(|g| g.token != r.token)
                && !st.backing_off(&r.token, shared.backoff)
        });
        st.building = next.as_ref().map(|r| r.token.clone());
        drop(st);
        match next {
            Some(r) => request = r,
            None => return,
        }
    }
}

/// `a.b.c` quoted per part, as a mapped table is named.
fn table(s: &str) -> String {
    s.split('.').map(ident).collect::<Vec<_>>().join(".")
}

/// A digest of what [`copies`] builds from `m` (in-process: tokens are never persisted).
fn fingerprint(m: &VirtualMapping) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    format!("{:?}", copies(m)).hash(&mut h);
    format!("{:016x}", h.finish())
}

/// Each cache table: its name, the mapped source table, the columns copied, the key (a row with a
/// NULL in it is not copied) and the sort order.
#[allow(clippy::type_complexity)]
pub(crate) fn copies(
    m: &VirtualMapping,
) -> Vec<(String, &str, Vec<&String>, &[String], &[String])> {
    fn distinct<'a>(cols: impl IntoIterator<Item = &'a String>) -> Vec<&'a String> {
        let mut out: Vec<&String> = vec![];
        for c in cols {
            if !out.contains(&c) {
                out.push(c);
            }
        }
        out
    }
    let mut out = vec![];
    for v in &m.nodes {
        let acl = v.acl.iter().flat_map(AclColumns::columns);
        let cols = distinct(v.key.iter().chain(v.properties.values()).chain(acl));
        out.push((
            cache_node_table(&v.table),
            v.table.as_str(),
            cols,
            &v.key[..],
            &v.key[..],
        ));
    }
    for e in &m.edges {
        let cols = distinct(
            e.key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .chain(e.properties.values()),
        );
        out.push((
            cache_edge_table(e, false),
            e.table.as_str(),
            cols.clone(),
            &e.key[..],
            &e.source.columns[..],
        ));
        out.push((
            cache_edge_table(e, true),
            e.table.as_str(),
            cols,
            &e.key[..],
            &e.target.columns[..],
        ));
    }
    out
}

const BUILD: &str = "bwcache_build";

/// One generation: a separate in-memory instance (the serving instance of a DuckDB file is
/// read-only) reads the source at the request's snapshot into a temp file, checkpoints and
/// closes it; the file is renamed into place and attached read-only to the serving instance.
fn build(shared: &Shared, request: &Request, id: u64) -> Result<Generation, VirtualError> {
    #[cfg(test)]
    {
        drop(shared.hold.lock());
        shared.builds.fetch_add(1, Ordering::SeqCst);
        if shared.slow_build.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(300));
        }
        if shared.panic_build.swap(false, Ordering::SeqCst) {
            panic!("test: build panics");
        }
        if shared.fail_build.swap(false, Ordering::SeqCst) {
            return Err(VirtualError::Source("test: build fails".into()));
        }
    }
    let io = |e: std::io::Error| VirtualError::Source(e.to_string());
    let alias = format!("bwcache_{id}");
    let store = &shared.store;
    // One builder per directory across processes too; readers never take it.
    let lock = std::fs::File::create(store.dir.join(".lock")).map_err(io)?;
    lock.lock().map_err(io)?;
    // Another instance built this token while this one waited: attach its snapshot.
    let snapshot = match store.find(&request.token) {
        Some(s) => s,
        None => build_snapshot(shared, request)?,
    };
    drop(lock);
    let attached = shared
        .attached
        .serving
        .lock()
        .map_err(|_| VirtualError::Source("serving connection poisoned".into()))?
        .execute_batch(&format!(
            "ATTACH {} AS {alias} (READ_ONLY);",
            quote(&snapshot.file().to_string_lossy())
        ));
    if let Err(e) = attached {
        return Err(VirtualError::Source(e.to_string()));
    }
    Ok(Generation {
        alias,
        token: request.token.clone(),
        snapshot: Some(snapshot),
        attached: Arc::clone(&shared.attached),
    })
}

/// Builds `request` in a private work directory and publishes it whole.
fn build_snapshot(shared: &Shared, request: &Request) -> Result<Arc<Snapshot>, VirtualError> {
    let io = |e: std::io::Error| VirtualError::Source(e.to_string());
    // A private (0700) directory for the file DuckDB writes and its WAL: no one else can read
    // the file while it is built, before it is 0600 and the directory is renamed into place.
    let work = tempfile::Builder::new()
        .prefix("build-")
        .tempdir_in(&shared.store.dir)
        .map_err(io)?;
    let tmp = work.path().join("cache.duckdb");
    let (conn, spill) = open_build(
        &shared.mapping.source,
        &shared.options,
        request.snapshot,
        &request.vended,
        shared.mapping.credentials.as_ref(),
    )?;
    // A `files` source reads the same Delta versions and Parquet files as the transaction.
    let mut sql = request.pins.concat();
    sql += &format!(
        "ATTACH {} AS {BUILD} (ROW_GROUP_SIZE 4096);",
        quote(&tmp.to_string_lossy())
    );
    for (name, source, cols, key, order) in copies(&shared.mapping) {
        let cols: Vec<String> = cols.iter().map(|c| ident(c)).collect();
        let keyed: Vec<String> = key
            .iter()
            .map(|c| format!("{} IS NOT NULL", ident(c)))
            .collect();
        let order: Vec<String> = order.iter().map(|c| ident(c)).collect();
        sql += &format!(
            "CREATE TABLE {BUILD}.main.{} AS SELECT {} FROM {} WHERE {} ORDER BY {};",
            ident(&name),
            cols.join(", "),
            table(source),
            keyed.join(" AND "),
            order.join(", ")
        );
    }
    sql += &format!("CHECKPOINT {BUILD}; DETACH {BUILD};");
    conn.execute_batch(&sql)
        .map_err(|e| VirtualError::Source(e.to_string()))?;
    drop(conn);
    drop(spill);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600)).map_err(io)?;
    }
    // Only the build's own files may be published.
    let wal = work.path().join("cache.duckdb.wal");
    let _ = std::fs::remove_file(wal);
    shared.store.publish(&request.token, work).map_err(io)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sweep_keeps_what_is_in_use_and_removes_the_rest() {
        let root = tempfile::tempdir().unwrap();
        // A graph no instance has open: removed whole.
        let gone = root.path().join("gone");
        std::fs::create_dir_all(gone.join("snap-0")).unwrap();
        std::fs::write(gone.join("snap-0").join("cache.duckdb"), [0u8; 100]).unwrap();
        // A graph in use: its attached snapshot stays, a leftover snapshot and work dir go.
        let store = Store::open(root.path().join("live")).unwrap();
        let work = tempfile::Builder::new()
            .prefix("build-")
            .tempdir_in(&store.dir)
            .unwrap();
        std::fs::write(work.path().join("cache.duckdb"), [0u8; 10]).unwrap();
        let snapshot = store.publish("t1", work).unwrap();
        std::fs::create_dir_all(store.dir.join("snap-9")).unwrap();
        std::fs::create_dir_all(store.dir.join("build-old")).unwrap();
        // A graph whose build is running (lock held): untouched.
        let busy = Store::open(root.path().join("busy")).unwrap();
        std::fs::create_dir_all(busy.dir.join("snap-5")).unwrap();
        let lock = std::fs::File::create(busy.dir.join(".lock")).unwrap();
        lock.lock().unwrap();

        let (removed, bytes) = sweep(root.path());
        assert_eq!(removed, 3);
        assert!(bytes >= 100);
        assert!(!gone.exists());
        assert!(snapshot.file().exists());
        assert!(!store.dir.join("snap-9").exists() && !store.dir.join("build-old").exists());
        assert!(busy.dir.join("snap-5").exists());
        drop(lock);
        // Once nothing attaches the snapshot it is removed by its owner, not the sweep.
        drop(snapshot);
        assert_eq!(
            sweep(root.path()).0,
            1,
            "busy's leftover goes once its lock is free"
        );
    }
    use crate::duck::DuckSource;

    /// A `files` source over a Parquet directory: each added file is a new token.
    struct Fixture {
        dir: tempfile::TempDir,
        source: DuckSource,
        cache: Cache,
        files: usize,
        mapping: VirtualMapping,
    }

    impl Fixture {
        fn new(backoff: Duration) -> Self {
            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir(dir.path().join("p")).unwrap();
            let json = format!(
                r#"{{"version":"1","source":{{"kind":"files","tables":{{"p":{{"format":"parquet","path":"{}/"}}}}}},
                "cache":true,"nodes":[{{"label":"P","table":"p","key":["id"]}}]}}"#,
                dir.path().join("p").display()
            );
            let mapping = VirtualMapping::from_json(&json).unwrap();
            let source = DuckSource::open(&mapping.source, &options()).unwrap();
            let cache = Cache::with_backoff(
                "g",
                &dir.path().join("cache"),
                &mapping,
                &options(),
                &source,
                backoff,
            )
            .unwrap();
            let mut f = Self {
                dir,
                source,
                cache,
                files: 0,
                mapping,
            };
            f.add();
            f
        }

        fn add(&mut self) {
            let c = Connection::open_in_memory().unwrap();
            c.execute_batch(&format!(
                "COPY (SELECT {} AS id) TO '{}' (FORMAT parquet);",
                self.files,
                self.dir
                    .path()
                    .join(format!("p/{}.parquet", self.files))
                    .display()
            ))
            .unwrap();
            self.files += 1;
        }

        /// Another instance of the same graph over the same cache directory, as a second
        /// stored graph reopening the attached graph opens.
        fn twin(&self) -> (DuckSource, Cache) {
            let source = DuckSource::open(&self.mapping.source, &options()).unwrap();
            let root = self.dir.path().join("cache");
            let cache = Cache::new("g", &root, &self.mapping, &options(), &source).unwrap();
            (source, cache)
        }

        fn txn(&self) -> SourceTxn {
            self.source.begin(None).unwrap()
        }

        fn shared(&self) -> &Shared {
            &self.cache.0
        }

        fn builds(&self) -> u32 {
            self.shared().builds.load(Ordering::SeqCst)
        }

        fn idle(&self) {
            let start = Instant::now();
            while self.shared().state.lock().unwrap().building.is_some() {
                assert!(
                    start.elapsed() < Duration::from_secs(30),
                    "build never ended"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }

        fn cache_files(&self) -> usize {
            snapshots(self.dir.path())
        }
    }

    /// The published snapshots (each a directory with its file) under `root/cache/g`.
    fn snapshots(root: &Path) -> usize {
        std::fs::read_dir(root.join("cache/g"))
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().join("cache.duckdb").exists())
            .count()
    }

    fn options() -> DuckOptions {
        DuckOptions {
            memory_limit_mib: 256,
            threads: 1,
            extension_dir: None,
            spill: None,
        }
    }

    #[test]
    fn a_panicking_build_clears_building_and_the_next_request_builds() {
        let f = Fixture::new(Duration::ZERO);
        f.shared().panic_build.store(true, Ordering::SeqCst);
        let t = f.txn();
        assert!(f.cache.lookup(&t).is_none());
        f.idle();
        assert!(f.shared().state.lock().unwrap().current.is_none());
        assert!(f.cache.lookup(&t).is_none());
        f.idle();
        assert!(f.cache.lookup(&t).is_some());
        assert_eq!(f.builds(), 2);
    }

    #[test]
    fn a_failed_token_waits_for_the_backoff_and_another_token_builds_at_once() {
        let mut f = Fixture::new(Duration::from_millis(300));
        f.shared().fail_build.store(true, Ordering::SeqCst);
        let a = f.txn();
        assert!(f.cache.lookup(&a).is_none());
        f.idle();
        // Inside the window: the source is read and nothing builds.
        assert!(f.cache.lookup(&a).is_none());
        assert!(f.shared().state.lock().unwrap().building.is_none());
        assert_eq!(f.builds(), 1);
        // A different token builds at once.
        f.add();
        let b = f.txn();
        assert!(f.cache.lookup(&b).is_none());
        f.idle();
        assert_eq!(f.builds(), 2);
        assert!(f.cache.lookup(&b).is_some());
        // After the window the failed token builds again.
        std::thread::sleep(Duration::from_millis(350));
        assert!(f.cache.lookup(&a).is_none());
        f.idle();
        assert_eq!(f.builds(), 3);
        assert!(f.cache.lookup(&a).is_some());
    }

    #[test]
    fn a_request_for_the_building_token_keeps_the_newer_pending_one() {
        let mut f = Fixture::new(Duration::ZERO);
        let a = f.txn();
        f.add();
        let b = f.txn();
        let (ta, tb) = (f.cache.token(&a), f.cache.token(&b));
        let hold = f.shared().hold.lock().unwrap();
        assert!(f.cache.lookup(&a).is_none());
        assert!(f.cache.lookup(&b).is_none());
        assert!(f.cache.lookup(&a).is_none());
        {
            let st = f.shared().state.lock().unwrap();
            assert_eq!(st.building.as_ref(), Some(&ta));
            assert_eq!(st.pending.as_ref().map(|r| &r.token), Some(&tb));
        }
        drop(hold);
        f.idle();
        assert!(f.cache.lookup(&b).is_some());
    }

    /// Two cached graphs asking at once: their builds take turns through the gate.
    #[test]
    fn builds_of_two_graphs_never_overlap() {
        let (a, b) = (Fixture::new(Duration::ZERO), Fixture::new(Duration::ZERO));
        for f in [&a, &b] {
            f.shared().slow_build.store(true, Ordering::SeqCst);
        }
        let (ta, tb) = (a.txn(), b.txn());
        assert!(a.cache.lookup(&ta).is_none());
        assert!(b.cache.lookup(&tb).is_none());
        a.idle();
        b.idle();
        let span = |f: &Fixture| f.shared().spans.lock().unwrap()[0];
        let (sa, sb) = (span(&a), span(&b));
        assert!(sa.1 <= sb.0 || sb.1 <= sa.0, "{sa:?} overlaps {sb:?}");
        assert!(a.cache.lookup(&ta).is_some() && b.cache.lookup(&tb).is_some());
    }

    /// Two instances of one graph (two stored graphs attaching it) share the directory: neither
    /// empties nor overwrites the other's snapshot, one build serves both, and a snapshot stays
    /// until the last instance using it lets it go.
    #[test]
    fn two_instances_share_one_cache_directory() {
        let f = Fixture::new(Duration::ZERO);
        let (source, twin) = f.twin();
        let wait = |c: &Cache, t: &SourceTxn| {
            let start = Instant::now();
            loop {
                if let Some(g) = c.lookup(t) {
                    return g;
                }
                assert!(start.elapsed() < Duration::from_secs(30), "never built");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let (ta, tb) = (f.txn(), source.begin(None).unwrap());
        assert_eq!(ta.cache_token(), tb.cache_token());
        let (ca, cb) = (&f.cache, &twin);
        let (ga, gb, tb) = std::thread::scope(|s| {
            let a = s.spawn(move || wait(ca, &ta));
            let b = s.spawn(move || (wait(cb, &tb), tb));
            let (gb, tb) = b.join().unwrap();
            (a.join().unwrap(), gb, tb)
        });
        assert_eq!(f.cache_files(), 1);
        let rows = |c: &Cache, g: &Generation| -> i64 {
            c.0.attached
                .serving
                .lock()
                .unwrap()
                .query_row(
                    &format!(
                        "SELECT count(*) FROM {}.main.{}",
                        g.alias,
                        ident(&copies(&f.mapping)[0].0)
                    ),
                    [],
                    |r| r.get(0),
                )
                .unwrap()
        };
        assert_eq!((rows(&f.cache, &ga), rows(&twin, &gb)), (1, 1));
        // The twin goes away: the first instance still reads the snapshot.
        drop(gb);
        drop(tb);
        drop(twin);
        assert_eq!(f.cache_files(), 1);
        assert_eq!(rows(&f.cache, &ga), 1);
    }

    #[test]
    fn a_remap_with_an_unchanged_snapshot_builds_its_own_cache() {
        let f = Fixture::new(Duration::ZERO);
        let json = format!(
            r#"{{"version":"1","source":{{"kind":"files","tables":{{"p":{{"format":"parquet","path":"{}/"}}}}}},
            "cache":true,"nodes":[{{"label":"P","table":"p","key":["id"]}}],
            "edges":[{{"type":"SELF","table":"p","key":["id"],
                       "source":{{"label":"P","columns":["id"]}},
                       "target":{{"label":"P","columns":["id"]}}}}]}}"#,
            f.dir.path().join("p").display()
        );
        let remapped = VirtualMapping::from_json(&json).unwrap();
        assert_ne!(copies(&remapped).len(), copies(&f.mapping).len());
        let source = DuckSource::open(&remapped.source, &options()).unwrap();
        let root = f.dir.path().join("cache");
        let other = Cache::new("g", &root, &remapped, &options(), &source).unwrap();
        let wait = |c: &Cache, t: &SourceTxn| {
            let start = Instant::now();
            loop {
                if let Some(g) = c.lookup(t) {
                    return g;
                }
                assert!(start.elapsed() < Duration::from_secs(30), "never built");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        let (ta, tb) = (f.txn(), source.begin(None).unwrap());
        assert_eq!(ta.cache_token(), tb.cache_token());
        let ga = wait(&f.cache, &ta);
        let gb = wait(&other, &tb);
        // Its own snapshot, holding the new copy too: not the one built for the old mapping.
        assert_eq!(f.cache_files(), 2);
        assert_ne!(ga.token, gb.token);
        let tables: i64 = other
            .0
            .attached
            .serving
            .lock()
            .unwrap()
            .query_row(
                &format!(
                    "SELECT count(*) FROM duckdb_tables() WHERE database_name = '{}'",
                    gb.alias
                ),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables as usize, copies(&remapped).len());
    }

    #[test]
    fn a_refused_detach_is_retried_on_the_next_swap_and_at_shutdown() {
        let mut f = Fixture::new(Duration::ZERO);
        let t = f.txn();
        f.cache.lookup(&t);
        f.idle();
        assert!(f.cache.lookup(&t).is_some());
        // The swap to the second generation fails to detach the first.
        f.shared()
            .attached
            .fail_detach
            .store(true, Ordering::SeqCst);
        f.add();
        let t = f.txn();
        f.cache.lookup(&t);
        f.idle();
        assert!(f.cache.lookup(&t).is_some());
        assert_eq!(f.shared().attached.stale.lock().unwrap().len(), 1);
        assert_eq!(f.cache_files(), 2);
        // The next swap retries it.
        f.add();
        let t = f.txn();
        f.cache.lookup(&t);
        f.idle();
        assert!(f.cache.lookup(&t).is_some());
        assert!(f.shared().attached.stale.lock().unwrap().is_empty());
        assert_eq!(f.cache_files(), 1);
        // Refused again at the last release: dropping the cache retries it.
        f.shared()
            .attached
            .fail_detach
            .store(true, Ordering::SeqCst);
        drop(t);
        let Fixture { cache, dir, .. } = f;
        drop(cache);
        assert_eq!(snapshots(dir.path()), 0);
    }
}
