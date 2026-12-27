//! Named databases under one configured data directory.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "virtual-duckdb-engine")]
use std::sync::RwLock;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use brainwire_store::db::{Database, Resources, StoreConfig};

use crate::config::Config;

pub struct Databases {
    data_dir: PathBuf,
    databases: Mutex<BTreeMap<String, Arc<Database>>>,
    /// Databases on disk that are damaged and were not opened, so the others can serve.
    damaged: Mutex<std::collections::BTreeSet<String>>,
    // One cache and write-buffer budget is shared by every opened database.
    resources: Resources,
    query_limits: brainwire_cypher::ExecutionLimits,
    query_pool: Arc<brainwire_cypher::QueryMemoryPool>,
    checkpoint_dir: Option<PathBuf>,
    index_workers: AtomicBool,
    request_ledger: bool,
    standalone: bool,
    /// What the replicas of a group derive the key of the ids they show from
    /// ([`Databases::share_ids`]); unset, each store makes and keeps its own.
    id_secret: std::sync::OnceLock<[u8; 32]>,
    housekeeping: crate::housekeeping::Housekeeping,
    /// Online bulk load sessions (`db.bulk.*`) and the databases being published.
    bulk: Arc<crate::bulk_session::Sessions>,
    publishing: Mutex<std::collections::BTreeSet<String>>,
    default_name: String,
    /// Held by `CREATE DATABASE` and `DROP DATABASE`: one at a time.
    ddl: Mutex<()>,
    /// Replaced online (`dbms.vgraph.*`): a transaction keeps the `Arc` it began with.
    #[cfg(feature = "virtual-duckdb-engine")]
    virtuals: RwLock<BTreeMap<String, Arc<brainwire_virtual::graph::VirtualGraph>>>,
    /// Stored graphs with an attached virtual graph (`data_dir/.hybrid/<graph>.json`).
    #[cfg(feature = "virtual-duckdb-engine")]
    hybrids: RwLock<BTreeMap<String, Arc<brainwire_virtual::hybrid::Attached>>>,
    #[cfg(feature = "virtual-duckdb-engine")]
    online: online::Online,
}

#[cfg(feature = "virtual-duckdb-engine")]
mod online;

/// Runs online index builds and drops of one database in bounded batches.
/// The thread holds only a weak reference, so it ends when the store closes.
/// Begins the directory name of a graph dropped while the server ran.
pub(crate) const DROPPED: &str = ".dropped-";
/// How long DROP DATABASE waits for the work on the graph to end.
const DROP_WAIT: Duration = Duration::from_secs(30);

fn spawn_index_worker(name: &str, db: &Arc<Database>) {
    let weak = Arc::downgrade(db);
    let owned = name.to_owned();
    let spawned = std::thread::Builder::new()
        .name(format!("index-{name}"))
        .spawn(move || loop {
            let Some(db) = weak.upgrade() else { return };
            let pause = match db.index_step(brainwire_store::catalog::INDEX_BATCH) {
                Ok(true) => None,
                Ok(false) => {
                    // Idle: recount once if the store holds no exact counts (written by an
                    // older release, or after a bulk publish).
                    if !db.counts_tracked() {
                        if let Err(error) = db.rebuild_counts() {
                            eprintln!("database {owned}: count rebuild failed: {error}");
                        }
                    }
                    Some(Duration::from_millis(200))
                }
                Err(error) => {
                    eprintln!("database {owned}: index job failed: {error}");
                    Some(Duration::from_secs(5))
                }
            };
            drop(db);
            if let Some(pause) = pause {
                std::thread::sleep(pause);
            }
        });
    if let Err(error) = spawned {
        eprintln!("database {name}: cannot start index worker: {error}");
    }
}

pub(crate) fn resources(config: &Config) -> Result<Resources, String> {
    Ok(Resources::new(StoreConfig {
        cache_bytes: usize::try_from(config.memory.cache.0)
            .map_err(|_| "memory.cache exceeds platform address size")?,
        memtable_bytes: usize::try_from(config.memory.memtables.0)
            .map_err(|_| "memory.memtables exceeds platform address size")?,
        id_block: 1024,
        conflict_history_keys: 1_000_000,
        fulltext_build_threads: usize::from(config.server.fulltext_build_threads),
    })
    .with_info_log(
        usize::try_from(config.housekeeping.rocksdb_log_keep).unwrap_or(usize::MAX),
        usize::try_from(config.housekeeping.rocksdb_log_max_size.0).unwrap_or(usize::MAX),
    ))
}

/// The spill base of each process kind under `data_dir/.vgraphs/.spill/`: the server clears its
/// own at start, so a CLI command running beside it keeps its spill files.
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) const SERVE_SPILL: &str = "serve";
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) const CLI_SPILL: &str = "cli";

/// DuckDB options of a virtual graph source; `spill` is [`SERVE_SPILL`] or [`CLI_SPILL`]. Each
/// source still spills in its own temporary directory under that base.
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) fn duck_options(config: &Config, spill: &str) -> brainwire_virtual::duck::DuckOptions {
    brainwire_virtual::warehouse::set_max_rows(config.server.virtual_warehouse_max_rows);
    brainwire_virtual::warehouse::set_pool(
        config.server.virtual_warehouse_pool_idle_secs,
        config.server.virtual_warehouse_pool_size as usize,
    );
    brainwire_virtual::warehouse::set_max_scan_bytes(config.server.virtual_duckdb_memory_mib << 20);
    brainwire_virtual::duck::set_memory_total_mib(config.memory.virtual_graphs.0 >> 20);
    let threads = match config.server.virtual_duckdb_threads {
        0 => std::thread::available_parallelism().map_or(2, |n| (n.get() / 2).clamp(1, 8) as u16),
        n => n,
    };
    brainwire_virtual::duck::DuckOptions {
        memory_limit_mib: config.server.virtual_duckdb_memory_mib,
        threads,
        extension_dir: config.server.virtual_duckdb_extension_dir.clone(),
        spill: Some((
            brainwire_virtual::catalog::definitions_dir(&config.server.data_dir)
                .join(".spill")
                .join(spill),
            config.server.virtual_duckdb_spill_mib,
        )),
    }
}

/// Without the feature a definition cannot be served; say so once instead of failing silently.
#[cfg(not(feature = "virtual-duckdb-engine"))]
fn warn_virtuals_ignored(data_dir: &std::path::Path) {
    let defined = fs::read_dir(brainwire_virtual::catalog::definitions_dir(data_dir))
        .is_ok_and(|mut entries| entries.next().is_some());
    if defined {
        eprintln!(
            "warning: virtual graph definitions exist but this build has no virtual graph \
             support; they are not loaded"
        );
    }
}

/// A store's data without the file that names its manifest: damage, not some other directory.
fn lost_current(path: &std::path::Path) -> bool {
    !path.join("CURRENT").is_file()
        && fs::read_dir(path).is_ok_and(|mut files| {
            files.any(|file| {
                file.is_ok_and(|file| {
                    let name = file.file_name();
                    std::path::Path::new(&name)
                        .extension()
                        .is_some_and(|x| x == "sst" || x == "log")
                })
            })
        })
}

pub(crate) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

impl Databases {
    fn check_standalone_config(config: &Config) -> Result<(), String> {
        if config.server.request_ledger
            && (config.server.auth_file.is_none() || config.server.checkpoint_dir.is_some())
        {
            return Err("experimental request ledger requires authentication and disables online checkpoints".into());
        }
        if config
            .server
            .data_dir
            .join(".brainwire-cluster.json")
            .exists()
        {
            return Err(
                "cluster stores require availability.mode = quorum (serve --cluster-config); standalone access is refused"
                    .into(),
            );
        }
        crate::standby::refuse_standby_directory(&config.server.data_dir)
    }

    /// Restricted readers get the same ids from every replica, without a write of its own.
    pub(crate) fn share_ids(&self, secret: [u8; 32]) {
        let _ = self.id_secret.set(secret);
        let databases = self.databases.lock().unwrap_or_else(|p| p.into_inner());
        for (name, database) in databases.iter() {
            self.share_id_key(name, database);
        }
    }

    fn share_id_key(&self, name: &str, database: &Database) {
        use sha2::{Digest, Sha256};
        if let Some(secret) = self.id_secret.get() {
            let key = Sha256::digest([&secret[..], name.as_bytes()].concat());
            let key = key[..16].try_into().expect("half a digest");
            database.set_id_key(brainwire_core::ids::IdKey::new(key));
        }
    }

    pub fn open_all(config: &Config) -> Result<Self, String> {
        Self::open_for_standby(config, None)
    }

    /// [`Self::open_all`], keeping flushed log files for a standby: seconds, and the free bytes
    /// below which they go.
    pub(crate) fn open_for_standby(
        config: &Config,
        log_retention: Option<(u64, u64)>,
    ) -> Result<Self, String> {
        Self::check_standalone_config(config)?;
        Self::open(config, true, true, log_retention)
    }

    /// Every stored graph and its handle; without one while it is damaged or being replaced.
    pub(crate) fn stored(&self) -> Vec<(String, Option<Arc<Database>>)> {
        // In this order, as `take_for_bulk` holds them: a graph is always in one of the two.
        let databases = self.databases.lock().unwrap_or_else(|p| p.into_inner());
        let publishing = self.publishing.lock().unwrap_or_else(|p| p.into_inner());
        let absent = self
            .damaged()
            .clone()
            .into_iter()
            .chain(publishing.iter().cloned());
        let absent = absent.map(|name| (name, None));
        let present = databases
            .iter()
            .map(|(name, db)| (name.clone(), Some(db.clone())));
        absent.chain(present).collect()
    }

    /// The default graph and no other: enough to create one offline without opening the rest.
    /// A server that runs holds the default graph, so this still refuses beside one.
    pub fn open_default(config: &Config) -> Result<Self, String> {
        Self::check_standalone_config(config)?;
        let registry = Self::open(config, true, false, None)?;
        registry.create(&config.server.default_database)?;
        Ok(registry)
    }

    /// Exclusive offline access to one initialized graph, without discovery or format activation.
    pub(crate) fn open_existing(config: &Config, name: &str) -> Result<Database, String> {
        if !valid_name(name) {
            return Err(format!("invalid database name {name:?}"));
        }
        Self::check_standalone_config(config)?;
        let path = config.server.data_dir.join(name);
        let exists = fs::symlink_metadata(&path).map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => format!("database {name:?} does not exist"),
            _ => format!("cannot inspect {}: {error}", path.display()),
        })?;
        if !exists.is_dir() || !path.join("CURRENT").is_file() {
            return Err(format!("{} exists but is not a database", path.display()));
        }
        let resources = resources(config)?;
        if config.server.request_ledger {
            Database::open_with_request_ledger(&path, &resources).map_err(|error| {
                format!("cannot open experimental request-ledger database {name}: {error}")
            })
        } else {
            Database::open_existing(&path, &resources)
                .map_err(|error| format!("cannot open database {name}: {error}"))
        }
    }

    pub(crate) fn open_replica(config: &Config) -> Result<Self, String> {
        if config.server.relationship_indexes {
            return Err("relationship indexes require standalone storage".into());
        }
        if config.server.request_ledger {
            return Err("experimental request ledger cannot serve a replica".into());
        }
        if config.server.data_dir.exists() {
            for entry in fs::read_dir(&config.server.data_dir).map_err(|e| e.to_string())? {
                let entry = entry.map_err(|e| e.to_string())?;
                if valid_name(&entry.file_name().to_string_lossy())
                    && entry.file_type().map_err(|e| e.to_string())?.is_dir()
                    && Database::directory_has_typed_property_format(&entry.path())
                        .map_err(|e| format!("cannot inspect replica format: {e}"))?
                {
                    return Err("typed properties require standalone storage".into());
                }
            }
        }
        Self::open(config, false, false, None)
    }

    pub(crate) fn create_typed(
        config: &Config,
        name: &str,
        mapping: &brainwire_core::schema::GraphMapping,
    ) -> Result<(), String> {
        if !valid_name(name) {
            return Err(format!("invalid database name {name:?}"));
        }
        if config.server.request_ledger
            || config
                .server
                .data_dir
                .join(".brainwire-cluster.json")
                .exists()
        {
            return Err(
                "typed properties require standalone storage without request ledger".into(),
            );
        }
        Database::create_typed(
            &config.server.data_dir.join(name),
            &resources(config)?,
            mapping,
        )
        .map_err(|error| format!("cannot create typed database {name}: {error}"))
    }

    /// Creates a new graph with `mapping` applied, as `db create --ontology` does, without
    /// opening the registry; the caller then opens it with `open_existing`.
    #[cfg(feature = "virtual-duckdb-engine")]
    pub(crate) fn create_with_ontology(
        config: &Config,
        name: &str,
        mapping: &brainwire_core::schema::GraphMapping,
    ) -> Result<(), String> {
        if mapping.has_property_types() {
            return Self::create_typed(config, name, mapping);
        }
        if !valid_name(name) {
            return Err(format!("invalid database name {name:?}"));
        }
        Self::check_standalone_config(config)?;
        Database::open(&config.server.data_dir.join(name), &resources(config)?)
            .map_err(|error| format!("cannot create database {name}: {error}"))?
            .apply_ontology(mapping)
            .map_err(|error| format!("cannot apply ontology: {error}"))?;
        Ok(())
    }

    fn open(
        config: &Config,
        standalone: bool,
        discover: bool,
        log_retention: Option<(u64, u64)>,
    ) -> Result<Self, String> {
        let data_dir = config.server.data_dir.clone();
        fs::create_dir_all(&data_dir)
            .map_err(|e| format!("cannot create {}: {e}", data_dir.display()))?;
        let mut resources = resources(config)?;
        if let Some((seconds, floor)) = log_retention {
            resources = resources.with_log_retention(seconds, floor);
        }
        let registry = Self {
            data_dir,
            databases: Mutex::new(BTreeMap::new()),
            damaged: Mutex::default(),
            resources,
            query_limits: brainwire_cypher::ExecutionLimits {
                timeout: Some(std::time::Duration::from_millis(
                    config.server.query_timeout_ms,
                )),
                memory_bytes: usize::try_from(config.memory.query.0)
                    .map_err(|_| "memory.query exceeds platform address size")?,
            },
            query_pool: Arc::new(brainwire_cypher::QueryMemoryPool::new(
                usize::try_from(config.memory.query.0)
                    .map_err(|_| "memory.query exceeds platform address size")?,
            )),
            checkpoint_dir: config.server.checkpoint_dir.clone(),
            index_workers: AtomicBool::new(false),
            request_ledger: config.server.request_ledger,
            standalone,
            id_secret: Default::default(),
            housekeeping: crate::housekeeping::Housekeeping::new(config.housekeeping.clone()),
            bulk: Arc::new(crate::bulk_session::Sessions::new(
                Duration::from_secs(config.housekeeping.bulk_session_idle_secs),
                Duration::from_secs(config.housekeeping.bulk_publish_drain_timeout_secs),
            )),
            publishing: Mutex::default(),
            default_name: config.server.default_database.clone(),
            ddl: Mutex::default(),
            #[cfg(feature = "virtual-duckdb-engine")]
            virtuals: RwLock::default(),
            #[cfg(feature = "virtual-duckdb-engine")]
            hybrids: RwLock::default(),
            #[cfg(feature = "virtual-duckdb-engine")]
            online: online::Online::default(),
        };
        if !discover {
            return Ok(registry);
        }
        let mut found = Vec::new();
        for entry in fs::read_dir(&registry.data_dir)
            .map_err(|e| format!("cannot list {}: {e}", registry.data_dir.display()))?
        {
            let entry = entry.map_err(|e| format!("cannot list database entry: {e}"))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(DROPPED)
                || name.starts_with(crate::standby::ARRIVING)
                || name == crate::standby::SEEDS_DIR
            {
                // A stop between a DROP DATABASE and the end of its cleaning up, or in a copy.
                fs::remove_dir_all(entry.path())
                    .map_err(|e| format!("cannot remove dropped database {name}: {e}"))?;
                continue;
            }
            if valid_name(&name)
                && entry.file_type().map_err(|e| e.to_string())?.is_dir()
                && (entry.path().join("CURRENT").is_file() || lost_current(&entry.path()))
            {
                found.push(name);
            }
        }
        // Several at once: reading a graph's files is mostly waiting for the disk.
        // One damaged database does not take the others down. Any other failure (a
        // lock, a full disk, a newer format) still refuses the start, as does damage
        // to the default database: a server without it would look healthy and is not.
        let next = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let open = || loop {
                let Some(name) = found.get(next.fetch_add(1, Ordering::Relaxed)) else {
                    return Ok(());
                };
                if let Err(error) = registry.create(name) {
                    if *name == config.server.default_database || !registry.is_damaged(name) {
                        next.store(found.len(), Ordering::Relaxed);
                        return Err(error);
                    }
                    eprintln!("database {name}: DAMAGED, not served; the others are. {error}");
                }
            };
            let openers: Vec<_> = (0..found.len().min(16))
                .map(|_| scope.spawn(open))
                .collect();
            openers
                .into_iter()
                .try_for_each(|opener| opener.join().expect("opening a database panicked"))
        })?;
        registry.create(&config.server.default_database)?;
        #[cfg(feature = "virtual-duckdb-engine")]
        {
            let mut registry = registry;
            registry.load_virtuals(config)?;
            Ok(registry)
        }
        #[cfg(not(feature = "virtual-duckdb-engine"))]
        {
            warn_virtuals_ignored(&registry.data_dir);
            Ok(registry)
        }
    }

    /// Opens every defined virtual graph. A source that fails to open is skipped with a logged
    /// error, so one missing file never blocks the stored graphs or the other virtual graphs.
    #[cfg(feature = "virtual-duckdb-engine")]
    fn load_virtuals(&mut self, config: &Config) -> Result<(), String> {
        let options = duck_options(config, SERVE_SPILL);
        // Spill files of a previous server that did not close cleanly (not a CLI command's, which
        // may be running now), and every local cache (derived data, rebuilt below for each graph
        // that asks for one).
        let vgraphs = brainwire_virtual::catalog::definitions_dir(&self.data_dir);
        let _ = fs::remove_dir_all(vgraphs.join(".spill").join(SERVE_SPILL));
        let cache_root = vgraphs.join(".cache");
        let _ = fs::remove_dir_all(&cache_root);
        // The catalog-inspection store: private, in the dot-prefixed definitions directory that no
        // graph scan reads (it is wiped and recreated when the first inspection opens it).
        brainwire_virtual::discovery::configure(
            brainwire_virtual::catalog::definitions_dir(&self.data_dir).join(".catalog-host"),
        );
        let loaded = brainwire_virtual::catalog::load_catalog(&self.data_dir)
            .map_err(|error| format!("cannot load virtual graph definitions: {error}"))?;
        for (name, error) in &loaded.invalid {
            eprintln!(
                "virtual graph {name}: skipped, {error}; run `brainwire vgraph show {name}` for details"
            );
        }
        let mappings: BTreeMap<String, brainwire_virtual::mapping::VirtualMapping> =
            loaded.ok.iter().cloned().collect();
        let invalid: BTreeMap<String, String> = loaded.invalid.iter().cloned().collect();
        self.online.configure(options, cache_root);
        for (name, mapping) in loaded.ok {
            if self.get(&name).is_some() || self.is_damaged(&name) {
                return Err(format!(
                    "virtual graph {name:?} has the same name as a stored graph"
                ));
            }
            let cache = mapping.cache;
            match self.online.open(&name, mapping) {
                Ok(graph) => {
                    eprintln!("virtual graph {name}: loaded (cache {cache})");
                    self.virtuals
                        .get_mut()
                        .expect("registry")
                        .insert(name, Arc::new(graph));
                }
                Err(error) => {
                    eprintln!(
                        "virtual graph {name}: skipped, {error}; run `brainwire vgraph status {name}` for details"
                    );
                    self.online.fail(&name, error);
                }
            }
        }
        for (name, error) in &invalid {
            self.online.fail(name, error.clone());
        }
        // A graph that failed to open here is retried by the attachments that read it.
        let opener = self.online.opener(&self.data_dir);
        self.load_hybrids(&mappings, &invalid, opener);
        Ok(())
    }

    /// Wires each stored graph's attachments. An attached graph that failed to load (or a
    /// link table that cannot be described) leaves the stored graph serving stored-only
    /// queries and the other attached graphs; queries reading it fail with
    /// `DatabaseUnavailable`, and later queries retry opening it (`opener`).
    #[cfg(feature = "virtual-duckdb-engine")]
    fn load_hybrids(
        &mut self,
        mappings: &BTreeMap<String, brainwire_virtual::mapping::VirtualMapping>,
        invalid: &BTreeMap<String, String>,
        opener: brainwire_virtual::hybrid::Opener,
    ) {
        let names: Vec<String> = self
            .databases
            .lock()
            .expect("registry")
            .keys()
            .cloned()
            .collect();
        for name in names {
            if let Some(attached) = self.attachment(&name, mappings, invalid, &opener) {
                self.hybrids
                    .get_mut()
                    .expect("registry")
                    .insert(name, Arc::new(attached));
            }
        }
    }

    /// Stored graph `name`'s attachment as the server serves it (`None`: it has none), from its
    /// definition, the virtual graphs' `mappings` (or why they are `invalid`) and the graphs
    /// served now. Failures are logged and kept in the attachment.
    #[cfg(feature = "virtual-duckdb-engine")]
    fn attachment(
        &self,
        name: &str,
        mappings: &BTreeMap<String, brainwire_virtual::mapping::VirtualMapping>,
        invalid: &BTreeMap<String, String>,
        opener: &brainwire_virtual::hybrid::Opener,
    ) -> Option<brainwire_virtual::hybrid::Attached> {
        use brainwire_virtual::hybrid::{self, Attached};
        let name = name.to_string();
        {
            // Clients get no paths or parser details; the log has them.
            let fail = |attached: &str, why: String| {
                eprintln!("hybrid graph {name}: {why}; stored-only queries run");
                Some(Attached::unavailable(attached, why))
            };
            let def = match hybrid::load(&self.data_dir, &name) {
                Ok(Some(def)) => def,
                Ok(None) => return None,
                Err(error) => {
                    // Kept, failed: queries naming a label or type the stored catalog lacks
                    // fail with DatabaseUnavailable instead of matching nothing.
                    eprintln!("hybrid graph {name}: {error}");
                    let why = "the hybrid definition does not load (see the server log)";
                    return fail("(unreadable)", why.into());
                }
            };
            if def.attach.is_empty() {
                return fail(
                    "(none)",
                    "the hybrid definition attaches no virtual graph".into(),
                );
            }
            // Every attached graph's mapping: without one, its names are unknown.
            let mut attached_mappings = BTreeMap::new();
            let mut missing = None;
            for attached_name in &def.attach {
                match mappings.get(attached_name) {
                    Some(m) => {
                        attached_mappings.insert(attached_name.clone(), m.clone());
                    }
                    None => {
                        let why = match invalid.get(attached_name) {
                            Some(error) => {
                                eprintln!(
                                    "hybrid graph {name}: virtual graph {attached_name}: {error}"
                                );
                                format!("virtual graph {attached_name} has an invalid definition (see the server log)")
                            }
                            None => format!("virtual graph {attached_name} is not defined"),
                        };
                        missing = Some((attached_name.clone(), why));
                        break;
                    }
                }
            }
            if let Some((attached_name, why)) = missing {
                return fail(&attached_name, why);
            }
            // The definition against today's stored catalog: a label or type added after attach
            // (ontology apply) must not let either side win silently.
            let catalog = self.get(&name).and_then(|db| db.catalog().ok().flatten());
            let labels: std::collections::BTreeSet<String> = catalog
                .iter()
                .flat_map(|c| c.node_types.iter().map(|t| t.label.clone()))
                .collect();
            let types: std::collections::BTreeSet<String> = catalog
                .iter()
                .flat_map(|c| c.edge_types.iter().map(|t| t.name.clone()))
                .collect();
            let graphs = def
                .attach
                .iter()
                .map(|g| {
                    let graph = self.virtual_graph(g).map(|v| (*v).clone()).ok_or_else(|| {
                        // Waiting for its credentials: the queries reading it say so.
                        self.online
                            .failure(g)
                            .filter(|why| why.starts_with(brainwire_virtual::credentials::REQUIRED))
                            .unwrap_or_else(|| format!("virtual graph {g} failed to load"))
                    });
                    (g.clone(), graph)
                })
                .collect();
            let attached = match Attached::checked(
                &def,
                &attached_mappings,
                graphs,
                Some((&labels, &types)),
            ) {
                Ok(a) => {
                    eprintln!("hybrid graph {name}: attached {}", def.attach.join(", "));
                    a
                }
                Err((a, why)) => {
                    for s in a.states() {
                        match &s.state {
                            Ok(()) => eprintln!("hybrid graph {name}: attached {}", s.graph),
                            Err((short, retried)) => eprintln!(
                                "hybrid graph {name}: {} unavailable ({short}){}",
                                s.graph,
                                if *retried {
                                    "; retried on later queries"
                                } else {
                                    ""
                                }
                            ),
                        }
                    }
                    eprintln!("hybrid graph {name}: first failure: {why}");
                    a
                }
            };
            Some(attached.with_opener(opener.clone()))
        }
    }

    #[cfg(feature = "virtual-duckdb-engine")]
    pub fn hybrid(&self, name: &str) -> Option<Arc<brainwire_virtual::hybrid::Attached>> {
        self.hybrids.read().expect("registry").get(name).cloned()
    }

    #[cfg(feature = "virtual-duckdb-engine")]
    pub fn virtual_graph(&self, name: &str) -> Option<Arc<brainwire_virtual::graph::VirtualGraph>> {
        self.virtuals.read().expect("registry").get(name).cloned()
    }

    /// Start background index jobs for every open and later created database.
    /// Only a standalone server does this; offline commands leave jobs pending.
    pub fn start_index_workers(&self) {
        let databases = self
            .databases
            .lock()
            .expect("database registry lock poisoned");
        if !self.index_workers.swap(true, Ordering::SeqCst) {
            for (name, db) in databases.iter() {
                spawn_index_worker(name, db);
            }
        }
    }

    pub(crate) fn housekeeping(&self) -> &crate::housekeeping::Housekeeping {
        &self.housekeeping
    }

    /// Housekeeping may write (repair, drop declarations) only through ordinary commits of a
    /// standalone store: a replica's writes go through the log, and the request ledger
    /// fingerprints every commit.
    pub(crate) fn maintenance_writes(&self) -> bool {
        self.standalone && !self.request_ledger
    }

    /// The stored labels and relationship types graph `name`'s hybrid links use: housekeeping
    /// never drops them.
    pub(crate) fn hybrid_names(&self, name: &str) -> std::collections::BTreeSet<String> {
        brainwire_virtual::hybrid::load(&self.data_dir, name)
            .ok()
            .flatten()
            .into_iter()
            .flat_map(|def| def.links)
            .flat_map(|l| [l.rel_type, l.source.label, l.target.label])
            .collect()
    }

    /// Virtual-graph housekeeping: `(routine, (items, bytes, detail))` per routine.
    #[cfg(not(feature = "virtual-duckdb-engine"))]
    pub(crate) fn sweep_virtual(&self) -> Vec<(&'static str, (u64, u64, String))> {
        vec![]
    }

    pub(crate) fn request_ledger_enabled(&self) -> bool {
        self.request_ledger
    }

    pub fn query_limits(&self) -> brainwire_cypher::ExecutionLimits {
        self.query_limits
    }
    pub fn checkpoint_dir(&self) -> Option<&std::path::Path> {
        self.checkpoint_dir.as_deref()
    }
    pub fn query_pool(&self) -> Arc<brainwire_cypher::QueryMemoryPool> {
        Arc::clone(&self.query_pool)
    }

    /// The store resources (block cache, memtables) every graph shares.
    pub fn resources(&self) -> &Resources {
        &self.resources
    }

    pub fn memory_usage(&self) -> (usize, usize) {
        self.resources.memory_usage()
    }

    pub(crate) fn bulk(&self) -> &Arc<crate::bulk_session::Sessions> {
        &self.bulk
    }

    /// Is `name` out of the registry for a bulk publish? Its queries then fail, retryably.
    pub(crate) fn bulk_publishing(&self, name: &str) -> bool {
        self.publishing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(name)
    }

    /// Takes `name` out of service for a bulk publish: new work on it fails until
    /// [`Self::restore_after_bulk`] or [`Self::reopen_after_bulk`].
    pub(crate) fn take_for_bulk(&self, name: &str) -> Result<Arc<Database>, String> {
        let mut databases = self
            .databases
            .lock()
            .map_err(|_| "database registry lock poisoned")?;
        let mut publishing = self.publishing.lock().unwrap_or_else(|p| p.into_inner());
        if publishing.contains(name) {
            return Err(format!("a bulk publish is already running on {name}"));
        }
        let db = databases
            .remove(name)
            .ok_or_else(|| format!("database {name:?} not found"))?;
        publishing.insert(name.to_owned());
        Ok(db)
    }

    /// Puts a database taken by [`Self::take_for_bulk`] back in service.
    pub(crate) fn restore_after_bulk(&self, name: &str, db: Arc<Database>, respawn: bool) {
        let mut databases = self.databases.lock().unwrap_or_else(|p| p.into_inner());
        // The old index worker ended with the old handle; this one also recounts after a
        // bulk publish, once idle.
        // `respawn` is false when the same handle goes back (a publish that did not run): its
        // worker is still alive.
        if respawn && self.index_workers.load(Ordering::SeqCst) {
            spawn_index_worker(name, &db);
        }
        databases.insert(name.to_owned(), db);
        self.publishing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
    }

    /// After a publish that failed past the point of no return: opens `name` again from disk
    /// (which runs the load's recovery) and puts it back in service. The caller dropped the
    /// old handle. On failure the database stays out of the registry until a restart.
    pub(crate) fn reopen_after_bulk(&self, name: &str) -> Result<(), String> {
        let path = self.data_dir.join(name);
        let opened = Database::open(&path, &self.resources)
            .map_err(|e| format!("cannot reopen database {name}: {e}"));
        match opened {
            Ok(db) => {
                self.restore_after_bulk(name, Arc::new(db), true);
                Ok(())
            }
            Err(e) => {
                self.publishing
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(name);
                Err(e)
            }
        }
    }

    /// Like [`Self::get`], but `Err(true)` says the database is out for a bulk publish (retry),
    /// judged under the registry lock that take and restore hold, so it cannot be a stale answer.
    pub(crate) fn lookup(&self, name: &str) -> Result<Arc<Database>, bool> {
        let databases = self.databases.lock().unwrap_or_else(|p| p.into_inner());
        match databases.get(name) {
            Some(db) => Ok(Arc::clone(db)),
            None => Err(self.bulk_publishing(name)),
        }
    }

    pub fn get(&self, name: &str) -> Option<Arc<Database>> {
        self.databases.lock().ok()?.get(name).cloned()
    }

    pub(crate) fn default_name(&self) -> &str {
        &self.default_name
    }

    /// Every graph, stored or virtual, by name, and whether it can be used.
    pub(crate) fn statuses(&self) -> BTreeMap<String, &'static str> {
        let mut all: BTreeMap<String, &'static str> = BTreeMap::new();
        #[cfg(feature = "virtual-duckdb-engine")]
        all.extend(
            self.virtuals
                .read()
                .expect("registry")
                .keys()
                .map(|name| (name.clone(), "online")),
        );
        all.extend(self.names().into_iter().map(|name| (name, "online")));
        all.extend(self.damaged().iter().map(|name| (name.clone(), "damaged")));
        let publishing = self.publishing.lock().unwrap_or_else(|p| p.into_inner());
        all.extend(publishing.iter().map(|name| (name.clone(), "busy")));
        all
    }

    /// Creates `name` while the server runs; false when there is one already.
    pub(crate) fn create_online(&self, name: &str) -> Result<bool, String> {
        if !self.standalone || self.request_ledger {
            return Err("this server cannot create a database while it runs".into());
        }
        let _one = self.ddl.lock().unwrap_or_else(|p| p.into_inner());
        if self.statuses().contains_key(name) || self.data_dir.join(name).exists() {
            return Ok(false);
        }
        if brainwire_virtual::catalog::exists(&self.data_dir, name) {
            return Err(format!("{name:?} is already the name of a virtual graph"));
        }
        let created = self.create(name).map(|_| true);
        if created.is_err() {
            // Nothing was here before, and only one creation runs at a time: free the name.
            let _ = fs::remove_dir_all(self.data_dir.join(name));
        }
        created
    }

    /// Drops the stored graph `name` and its files while the server runs, once the work on it
    /// ended; false when there is none.
    pub(crate) fn drop_online(&self, name: &str) -> Result<bool, String> {
        if !self.standalone || self.request_ledger {
            return Err("this server cannot drop a database while it runs".into());
        }
        if name == self.default_name {
            return Err(format!("{name:?} is the default database"));
        }
        let _one = self.ddl.lock().unwrap_or_else(|p| p.into_inner());
        #[cfg(feature = "virtual-duckdb-engine")]
        if self.hybrid(name).is_some() {
            return Err(format!(
                "virtual graphs are attached to {name:?}: detach them first (db.hybrid.detach)"
            ));
        }
        if self.get(name).is_none() && !self.bulk_publishing(name) {
            return Ok(false);
        }
        let database = self.take_alone(name)?;
        // Its rows must not reach what takes the name next.
        if !self.bulk.end_of(name) {
            self.restore_after_bulk(name, Arc::new(database), true);
            return Err(format!(
                "a bulk publish is running on {name:?}: nothing was dropped, try again"
            ));
        }
        drop(database);
        // One rename takes the graph away for good; what a stop leaves of the files goes at
        // the next start.
        let gone = self.data_dir.join(format!("{DROPPED}{name}"));
        let moved = fs::remove_dir_all(&gone)
            .or_else(|e| match e.kind() {
                std::io::ErrorKind::NotFound => Ok(()),
                _ => Err(e),
            })
            .and_then(|()| fs::rename(self.data_dir.join(name), &gone))
            .and_then(|()| fs::File::open(&self.data_dir)?.sync_all());
        if let Err(error) = moved {
            self.reopen_after_bulk(name)?;
            return Err(format!("cannot drop database {name}: {error}"));
        }
        self.publishing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
        if let Err(error) = fs::remove_dir_all(&gone) {
            eprintln!("database {name}: dropped; its files go at the next start: {error}");
        }
        Ok(true)
    }

    /// Takes `name` out of service once the work on it ended.
    fn take_alone(&self, name: &str) -> Result<Database, String> {
        let mut handle = self.take_for_bulk(name)?;
        let deadline = std::time::Instant::now() + DROP_WAIT;
        loop {
            match Arc::try_unwrap(handle) {
                Ok(database) => return Ok(database),
                Err(back) if std::time::Instant::now() >= deadline => {
                    self.restore_after_bulk(name, back, false);
                    return Err(format!(
                        "queries or transactions still use {name:?} after {} s: nothing was \
                         dropped, try again",
                        DROP_WAIT.as_secs()
                    ));
                }
                Err(back) => handle = back,
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Closes a replica's graph so that its files can be replaced; [`Self::reopen`] ends that.
    pub(crate) fn close(&self, name: &str) -> Result<(), String> {
        self.take_alone(name).map(drop)
    }

    pub(crate) fn reopen(&self, name: &str) -> Result<Arc<Database>, String> {
        self.publishing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
        self.create(name)
    }

    pub(crate) fn damaged(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeSet<String>> {
        self.damaged.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether `name` is on disk and could not be opened because its files are damaged.
    pub(crate) fn is_damaged(&self, name: &str) -> bool {
        self.damaged().contains(name)
    }

    pub fn names(&self) -> Vec<String> {
        self.databases
            .lock()
            .expect("database registry lock poisoned")
            .keys()
            .cloned()
            .collect()
    }

    pub fn create(&self, name: &str) -> Result<Arc<Database>, String> {
        if !valid_name(name) {
            return Err(format!("invalid database name {name:?}"));
        }
        match self.lookup(name) {
            Ok(db) => return Ok(db),
            Err(true) => return Err(format!("bulk publish in progress on database {name:?}")),
            Err(false) => {}
        }
        // Opened without the registry lock, so the other graphs answer meanwhile. Two calls for
        // one name do not both open it: the store's own lock file refuses the second.
        let path = self.data_dir.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() && lost_current(&path) => {
                self.damaged().insert(name.to_owned());
                return Err(format!(
                    "{} has data but its file CURRENT is missing. Nothing was changed. Restore a \
                     checkpoint, or write the name of the newest MANIFEST-* file there and a line \
                     break into CURRENT",
                    path.display()
                ));
            }
            Ok(metadata) if !metadata.is_dir() || !path.join("CURRENT").is_file() => {
                return Err(format!("{} exists but is not a database", path.display()));
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("cannot inspect {}: {error}", path.display()));
            }
            _ => {}
        }
        if !self.standalone
            && Database::directory_has_typed_property_format(&path)
                .map_err(|error| format!("cannot inspect replica format: {error}"))?
        {
            return Err("typed properties require standalone storage".into());
        }
        let db = if self.request_ledger {
            let result = if path.exists() {
                Database::open_with_request_ledger(&path, &self.resources)
            } else {
                Database::create_with_request_ledger(
                    &path,
                    &self.resources,
                    brainwire_store::db::request_ledger::LedgerLimits {
                        max_entries: 100_000,
                        max_bytes: 16 << 20,
                    },
                )
            };
            result.map_err(|e| format!("cannot open experimental request-ledger database {name}; legacy activation/restore is unsupported: {e}"))?
        } else {
            Database::open(&path, &self.resources).map_err(|e| {
                if matches!(e, brainwire_store::db::StoreError::Corrupt(_)) {
                    self.damaged().insert(name.to_owned());
                }
                format!("cannot open database {name}: {e}")
            })?
        };
        self.damaged().remove(name);
        self.share_id_key(name, &db);
        if !self.standalone && db.has_relationship_index_format() {
            return Err("relationship indexes require standalone storage".into());
        }
        let db = Arc::new(db);
        if self.index_workers.load(Ordering::SeqCst) {
            spawn_index_worker(name, &db);
        }
        self.databases
            .lock()
            .map_err(|_| "database registry lock poisoned")?
            .insert(name.to_owned(), Arc::clone(&db));
        Ok(db)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(path: &std::path::Path) -> crate::config::Config {
        let mut config = crate::config::Config::default();
        config.server.data_dir = path.to_path_buf();
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config
    }

    #[test]
    fn targeted_open_preserves_explicit_request_ledger_guards() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir.path().join("data"));
        fs::create_dir(&config.server.data_dir).unwrap();
        let path = config.server.data_dir.join("ledger");
        drop(
            Database::create_with_request_ledger(
                &path,
                &resources(&config).unwrap(),
                brainwire_store::db::request_ledger::LedgerLimits {
                    max_entries: 100,
                    max_bytes: 1 << 20,
                },
            )
            .unwrap(),
        );
        let error = Databases::open_existing(&config, "ledger").err().unwrap();
        assert!(error.contains("request-ledger format"), "{error}");
        config.server.request_ledger = true;
        let error = Databases::open_existing(&config, "ledger").err().unwrap();
        assert!(error.contains("requires authentication"), "{error}");
        config.server.auth_file = Some(dir.path().join("operator-policy.json"));
        drop(Databases::open_existing(&config, "ledger").unwrap());
        config.server.checkpoint_dir = Some(dir.path().join("backups"));
        assert!(Databases::open_existing(&config, "ledger").is_err());
        assert!(!config.server.data_dir.join("default").exists());
    }

    #[cfg(feature = "virtual-duckdb-engine")]
    #[test]
    fn server_start_clears_only_its_own_spill_base() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        let spill =
            brainwire_virtual::catalog::definitions_dir(&config.server.data_dir).join(".spill");
        let (serve, cli) = (
            spill.join(SERVE_SPILL).join("spill-old"),
            spill.join(CLI_SPILL).join("spill-running"),
        );
        for d in [&serve, &cli] {
            fs::create_dir_all(d).unwrap();
            fs::write(d.join("block"), b"x").unwrap();
        }
        drop(Databases::open_all(&config).unwrap());
        assert!(!serve.exists());
        assert!(cli.join("block").exists());
        let opts = |s| duck_options(&config, s).spill.unwrap().0;
        assert_eq!(opts(SERVE_SPILL), spill.join("serve"));
        assert_eq!(opts(CLI_SPILL), spill.join("cli"));
    }

    #[test]
    fn creates_default_and_reopens_existing_named_databases() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        let dbs = Databases::open_all(&config).unwrap();
        assert_eq!(dbs.names(), vec!["default"]);
        assert!(dbs.get("default").is_some());
        assert!(dbs.create("research").is_ok());
        assert_eq!(dbs.names(), vec!["default", "research"]);
        drop(dbs);
        let reopened = Databases::open_all(&config).unwrap();
        assert_eq!(reopened.names(), vec!["default", "research"]);
        assert!(reopened.get("research").is_some());
    }

    #[test]
    fn rejects_path_names_and_ignores_non_database_directories() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        std::fs::create_dir_all(config.server.data_dir.join("notes")).unwrap();
        let dbs = Databases::open_all(&config).unwrap();
        assert_eq!(dbs.names(), vec!["default"]);
        assert!(dbs.create("notes").is_err());
        for name in ["", ".", "..", "../escape", "a/b", "a\\b", " a", "a b"] {
            assert!(dbs.create(name).is_err(), "{name:?}");
        }
        assert!(!dir.path().join("escape").exists());
    }

    #[test]
    fn interrupted_ledger_staging_does_not_block_database_discovery() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir.path().join("data"));
        config.server.request_ledger = true;
        config.server.auth_file = Some(dir.path().join("synthetic-policy.json"));
        let staging = config.server.data_dir.join(".brainwire-ledger-orphan");
        std::fs::create_dir_all(&staging).unwrap();
        std::fs::write(staging.join("CURRENT"), "incomplete manifest\n").unwrap();

        let registry = Databases::open_all(&config).unwrap();
        assert_eq!(registry.names(), vec!["default"]);
        assert!(registry.get("default").is_some());
        drop(registry);

        let reopened = Databases::open_all(&config).unwrap();
        assert_eq!(reopened.names(), vec!["default"]);
        assert_eq!(
            std::fs::read(staging.join("CURRENT")).unwrap(),
            b"incomplete manifest\n"
        );
    }

    #[cfg(unix)]
    #[test]
    fn refuses_symlinked_database_directory() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        let outside = dir.path().join("outside");
        let resources = Resources::new(StoreConfig::for_tests());
        drop(Database::open(&outside, &resources).unwrap());
        std::fs::create_dir_all(&config.server.data_dir).unwrap();
        symlink(&outside, config.server.data_dir.join("linked")).unwrap();
        let registry = Databases::open_all(&config).unwrap();
        assert_eq!(registry.names(), vec!["default"]);
        assert!(registry.create("linked").is_err());
    }

    #[test]
    fn a_damaged_database_does_not_take_the_others_down() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        let data = &config.server.data_dir;
        let dbs = Databases::open_all(&config).unwrap();
        dbs.create("broken").unwrap();
        dbs.create("fine").unwrap();
        drop(dbs);
        let current = data.join("broken").join("CURRENT");
        let good = std::fs::read(&current).unwrap();
        std::fs::write(&current, "MANIFEST-999999\n").unwrap();
        let dbs = Databases::open_all(&config).unwrap();
        assert_eq!(dbs.names(), vec!["default", "fine"]);
        assert!(dbs.is_damaged("broken") && !dbs.is_damaged("fine"));
        // Nor is it created again over what is there.
        assert!(dbs.create("broken").is_err());
        drop(dbs);
        // Gone altogether, it is still damaged, not unknown.
        std::fs::remove_file(&current).unwrap();
        let dbs = Databases::open_all(&config).unwrap();
        assert!(dbs.is_damaged("broken") && !dbs.is_damaged("fine"));
        assert!(matches!(dbs.create("broken"), Err(e) if e.contains("newest MANIFEST")));
        drop(dbs);
        // Put back, it serves again.
        std::fs::write(&current, good).unwrap();
        let dbs = Databases::open_all(&config).unwrap();
        assert_eq!(dbs.names(), vec!["broken", "default", "fine"]);
        assert!(!dbs.is_damaged("broken"));
        drop(dbs);
        // The default database is what the readiness check reads: without it, no start.
        std::fs::write(data.join("default").join("CURRENT"), "MANIFEST-999999\n").unwrap();
        assert!(matches!(Databases::open_all(&config), Err(e) if e.contains("default")));
    }

    #[test]
    fn a_locked_database_still_refuses_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(&dir.path().join("data"));
        std::fs::create_dir_all(&config.server.data_dir).unwrap();
        let busy = config.server.data_dir.join("busy");
        let _held = Database::open(&busy, &Resources::new(StoreConfig::for_tests())).unwrap();
        assert!(matches!(Databases::open_all(&config), Err(e) if e.contains("busy")));
    }
}
