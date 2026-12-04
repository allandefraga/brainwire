//! The local sorted cache of a virtual graph (docs §13): the mapped columns of every table in one
//! DuckDB file, node tables sorted by key and each edge table twice (by source, by target), in
//! 4,096-row groups whose min/max let DuckDB's join filters skip most of a table.
//!
//! A transaction reads a generation only when it was built from exactly the snapshot the
//! transaction reads (its `cache_token`); otherwise it reads the source and a rebuild for its
//! token is requested. One build runs per graph at a time; a request during a build is kept
//! (the latest only) and runs after it. Across graphs, builds take turns through one gate.
use crate::duck::{open_build, quote, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::VirtualMapping;
use crate::sql::quote_ident as ident;
use crate::translate::{cache_edge_table, cache_node_table};
use duckdb::Connection;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// After a failed build, how long the same token waits before it is built again.
const BACKOFF: Duration = Duration::from_secs(30);

/// One cache build at a time across the process: a build opens its own DuckDB with the graph's
/// memory, threads and spill, so concurrent builds of many graphs would multiply that.
// ponytail: one global gate; a semaphore of N if builds queue for too long.
static BUILD_GATE: Mutex<()> = Mutex::new(());

/// The serving instance's side of the cache: the connection that attaches and detaches
/// generations, and the generations whose `DETACH` failed (retried on each swap and when the
/// last reference goes, at shutdown).
struct Attached {
    serving: Mutex<Connection>,
    stale: Mutex<Vec<(String, PathBuf)>>,
    #[cfg(test)]
    fail_detach: std::sync::atomic::AtomicBool,
}

impl Attached {
    /// Detaches `alias` and deletes its file; `false` (logged) when DuckDB refuses.
    fn detach(&self, alias: &str, file: &Path) -> bool {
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
            Ok(()) => {
                let _ = std::fs::remove_file(file);
                true
            }
            Err(e) => {
                eprintln!("virtual graph cache {alias}: detach failed, retried later: {e}");
                false
            }
        }
    }

    fn release(&self, alias: String, file: PathBuf) {
        if !self.detach(&alias, &file) {
            if let Ok(mut stale) = self.stale.lock() {
                stale.push((alias, file));
            }
        }
    }

    fn retry(&self) {
        let Ok(mut stale) = self.stale.lock() else {
            return;
        };
        stale.retain(|(alias, file)| !self.detach(alias, file));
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
    file: PathBuf,
    attached: Arc<Attached>,
}

impl Drop for Generation {
    fn drop(&mut self) {
        self.attached.release(
            std::mem::take(&mut self.alias),
            std::mem::take(&mut self.file),
        );
    }
}

struct Request {
    token: String,
    snapshot: Option<u64>,
    pins: Vec<String>,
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
    dir: PathBuf,
    mapping: VirtualMapping,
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
    /// The cache of `graph` under `root/<graph>`, emptied first (the cache is derived data).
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
        crate::discovery::private_dir(&dir)
            .map_err(|e| VirtualError::Source(format!("cache {}: {e}", dir.display())))?;
        Ok(Self(Arc::new(Shared {
            graph: graph.into(),
            dir,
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

    /// The ready generation when it was built from exactly what `txn` reads; otherwise `None`
    /// (the transaction reads the source) and a build for `txn`'s snapshot is requested, unless
    /// that token failed less than the backoff ago.
    pub fn lookup(&self, txn: &SourceTxn) -> Option<Arc<Generation>> {
        let token = txn.cache_token();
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
        };
        if st.building.is_some() {
            st.pending = Some(request);
        } else {
            st.building = Some(token);
            let shared = Arc::clone(&self.0);
            std::thread::spawn(move || run(&shared, request));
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

/// Each cache table: its name, the mapped source table, the columns copied and the sort order.
pub(crate) fn copies(m: &VirtualMapping) -> Vec<(String, &str, Vec<&String>, &[String])> {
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
        let acl = v.acl.iter().flat_map(|a| {
            [
                Some(&a.allow),
                a.deny.as_ref(),
                a.connector_ids.as_ref(),
                a.source_table.as_ref(),
                a.sources.as_ref(),
                a.document_id.as_ref(),
            ]
            .into_iter()
            .flatten()
        });
        let cols = distinct(v.key.iter().chain(v.properties.values()).chain(acl));
        out.push((
            cache_node_table(&v.table),
            v.table.as_str(),
            cols,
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
            &e.source.columns[..],
        ));
        out.push((
            cache_edge_table(e, true),
            e.table.as_str(),
            cols,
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
    let file = shared.dir.join(format!("{alias}.duckdb"));
    // A private (0700) directory for the file DuckDB writes and its WAL, removed on return: no
    // one else can read the file while it is built, before it is 0600 and renamed into place.
    let work = tempfile::Builder::new()
        .prefix("build-")
        .tempdir_in(&shared.dir)
        .map_err(io)?;
    let tmp = work.path().join(format!("{alias}.duckdb"));
    let (conn, spill) = open_build(&shared.mapping.source, &shared.options, request.snapshot)?;
    // A `files` source reads the same Delta versions and Parquet files as the transaction.
    let mut sql = request.pins.concat();
    sql += &format!(
        "ATTACH {} AS {BUILD} (ROW_GROUP_SIZE 4096);",
        quote(&tmp.to_string_lossy())
    );
    for (name, source, cols, order) in copies(&shared.mapping) {
        let cols: Vec<String> = cols.iter().map(|c| ident(c)).collect();
        let order: Vec<String> = order.iter().map(|c| ident(c)).collect();
        sql += &format!(
            "CREATE TABLE {BUILD}.main.{} AS SELECT {} FROM {} ORDER BY {};",
            ident(&name),
            cols.join(", "),
            table(source),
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
    std::fs::rename(&tmp, &file).map_err(io)?;
    let attached = shared
        .attached
        .serving
        .lock()
        .map_err(|_| VirtualError::Source("serving connection poisoned".into()))?
        .execute_batch(&format!(
            "ATTACH {} AS {alias} (READ_ONLY);",
            quote(&file.to_string_lossy())
        ));
    if let Err(e) = attached {
        let _ = std::fs::remove_file(&file);
        return Err(VirtualError::Source(e.to_string()));
    }
    Ok(Generation {
        alias,
        token: request.token.clone(),
        file,
        attached: Arc::clone(&shared.attached),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::duck::DuckSource;

    /// A `files` source over a Parquet directory: each added file is a new token.
    struct Fixture {
        dir: tempfile::TempDir,
        source: DuckSource,
        cache: Cache,
        files: usize,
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
            std::fs::read_dir(self.dir.path().join("cache/g"))
                .unwrap()
                .filter(|e| {
                    let p = e.as_ref().unwrap().path();
                    p.extension().is_some_and(|x| x == "duckdb")
                })
                .count()
        }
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
        let (ta, tb) = (a.cache_token(), b.cache_token());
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
        let left = std::fs::read_dir(dir.path().join("cache/g"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "duckdb")
            })
            .count();
        assert_eq!(left, 0);
    }
}
