//! One RocksDB per database, with process-wide cache and memtable budget
//! (spec 1.1, 1.2, 1.5).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;

use crate::records::Records;
use brainwire_core::codec::CodecError;
use brainwire_core::keys::KeyError;
use brainwire_core::schema::GraphMapping;
use rocksdb::{
    BlockBasedIndexType, BlockBasedOptions, Cache, ColumnFamilyDescriptor, DBCompressionType,
    Options, WriteBufferManager, DB,
};

#[path = "request_ledger.rs"]
pub mod request_ledger;

/// Reserved metadata key; only the transaction committer may write it.
pub(crate) const COMMIT_SEQUENCE_KEY: &[u8] = b"commit/sequence";

pub(crate) fn load_commit_sequence(db: &DB) -> Result<Option<u64>, StoreError> {
    let cf = db
        .cf_handle("meta")
        .ok_or(StoreError::MissingColumnFamily("meta"))?;
    let Some(marker) = db.get_cf(&cf, COMMIT_SEQUENCE_KEY)? else {
        return Ok(None);
    };
    if marker.len() != 9 || marker[0] != 1 {
        return Err(StoreError::Corrupt(
            "invalid commit sequence marker version or length".into(),
        ));
    }
    Ok(Some(u64::from_be_bytes(
        marker[1..].try_into().expect("validated marker length"),
    )))
}

pub(crate) const RELATIONSHIP_INDEX_FAMILY: &str = "relationship_index_v1";
/// Codes of the vector indexes (`vector.rs`).
pub(crate) const VECTOR_INDEX_FAMILY: &str = "vector_index_v1";
const TYPED_PROPERTY_FAMILY: &str = "typed_properties_v1";
/// Holds nothing: it is there once a row may hold a date, a time or a duration, so that a
/// server that cannot read those refuses to open the store.
const TEMPORAL_FAMILY: &str = "temporal_values_v1";
/// Holds nothing: it is there once an index has the entries of
/// [`brainwire_core::schema::NodeType::extended_indexes`], because a server that does not know
/// them misses rows, and writes nodes without them.
const EXTENDED_INDEX_FAMILY: &str = "scalar_index_v3";
/// The families a store may have beside [`COLUMN_FAMILIES`], the ledger and the typed ones.
const OPTIONAL_FAMILIES: [&str; 5] = [
    RELATIONSHIP_INDEX_FAMILY,
    TEMPORAL_FAMILY,
    EXTENDED_INDEX_FAMILY,
    VECTOR_INDEX_FAMILY,
    crate::bulk::PENDING_FAMILY,
];

pub const COLUMN_FAMILIES: [&str; 11] = [
    "meta", "node", "pk", "out", "in", "lbl", "idx", "ident", "event", "acl", "note",
];

#[derive(Debug, Clone, Copy)]
pub struct StoreConfig {
    pub cache_bytes: usize,
    pub memtable_bytes: usize,
    pub id_block: u64,
    /// Cap on the number of keys the transaction committer keeps in its
    /// conflict-detection history (`txn::Committer`). Once exceeded, the
    /// oldest commits are evicted even if a still-open transaction could
    /// have depended on them, and such a transaction fails closed at commit
    /// if it touched anything (spec 1.4). Production default is 1,000,000;
    /// `for_tests()` uses the same value, since a small cap can make a
    /// long-lived transaction conflict with its own id-block reservations
    /// (`alloc.rs`) — a test that needs to reach the eviction path sets its
    /// own small cap explicitly instead (see `txn.rs`'s
    /// `a_transaction_older_than_the_pruned_history_conflicts_on_any_touch`).
    pub conflict_history_keys: usize,
    /// Threads one online full-text build batch analyzes on, the worker
    /// included. 0 picks half the available cores, at most 4, so a build
    /// leaves most of the host to queries.
    pub fulltext_build_threads: usize,
}

/// The most threads one full-text build batch may use.
pub const MAX_FULLTEXT_BUILD_THREADS: usize = 64;

impl StoreConfig {
    /// `fulltext_build_threads` with 0 resolved to its default and anything
    /// above `MAX_FULLTEXT_BUILD_THREADS` clamped to it.
    pub fn build_threads(&self) -> usize {
        match self.fulltext_build_threads {
            0 => std::thread::available_parallelism()
                .map_or(1, |n| n.get() / 2)
                .clamp(1, 4),
            n => n.min(MAX_FULLTEXT_BUILD_THREADS),
        }
    }
}

impl StoreConfig {
    pub fn for_tests() -> StoreConfig {
        StoreConfig {
            cache_bytes: 64 << 20,
            memtable_bytes: 16 << 20,
            id_block: 4,
            conflict_history_keys: 1_000_000,
            fulltext_build_threads: 0,
        }
    }
}

/// Shared by every database of the process, so ten databases fit the budget of one.
pub struct Resources {
    pub(crate) config: StoreConfig,
    cache: Cache,
    write_buffers: WriteBufferManager,
    /// RocksDB info logs (`LOG`, `LOG.old.*`) kept per database, and the size one grows to
    /// before it rotates (docs/guides/housekeeping.md).
    info_log: (usize, usize),
    /// Bytes the cache currently gives back to relieve process memory pressure (0: none).
    /// Every database reads it, so `db.memory()` reports the capacity in force.
    shed: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Hot rows and adjacency lists of every open database, inside `cache_bytes`.
    records: std::sync::Mutex<Vec<std::sync::Weak<Records>>>,
    record_pool: std::sync::Arc<crate::records::Pool>,
    /// See [`Resources::with_log_retention`].
    log_retention: Option<std::sync::Arc<crate::standby::LogRetention>>,
    pub(crate) readahead: std::sync::Arc<Readahead>,
    /// RocksDB's counters, one set for every database: a set of its own took 1.3 MB of each.
    statistics: Options,
}

/// What a long scan reads ahead, and the part of the configured cache all of them may use for it.
const LONG_SCAN_READAHEAD: usize = 2 << 20;
const READAHEAD_SHARE: usize = 8;

/// The read buffers of the long scans that run now, outside the cache. Each scan takes a place;
/// one that finds none reads ahead as little as RocksDB does by itself (up to 256 KiB), so many
/// scans at once stay small, and none waits or fails.
pub(crate) struct Readahead {
    limit: usize,
    used: std::sync::atomic::AtomicUsize,
}

pub(crate) struct ReadaheadPlace(std::sync::Arc<Readahead>);

impl Readahead {
    /// Sets the readahead of a scan about to start. It holds its place until the scan ends.
    pub(crate) fn take(
        self: &std::sync::Arc<Self>,
        options: &mut rocksdb::ReadOptions,
    ) -> Option<ReadaheadPlace> {
        let room = |used: usize| {
            let used = used + LONG_SCAN_READAHEAD;
            (used <= self.limit).then_some(used)
        };
        self.used.fetch_update(Relaxed, Relaxed, room).ok()?;
        options.set_readahead_size(LONG_SCAN_READAHEAD);
        Some(ReadaheadPlace(self.clone()))
    }
}

impl Drop for ReadaheadPlace {
    fn drop(&mut self) {
        self.0.used.fetch_sub(LONG_SCAN_READAHEAD, Relaxed);
    }
}

/// Block reads of every database since the process started, by kind of block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockReads {
    pub kind: &'static str,
    pub hits: u64,
    pub misses: u64,
}

/// The part of the configured cache that holds records (`crate::records`), one in this many.
const RECORD_SHARE: usize = 4;

/// The block cache never shrinks below this while shedding under pressure: index and filter
/// partitions and the memtable reservations keep a floor.
pub const MIN_SHED_CACHE_BYTES: usize = 32 << 20;

/// Info logs kept per database by default: the live `LOG` and nine rotated ones.
pub const DEFAULT_INFO_LOG_KEEP: usize = 10;
/// The size an info log grows to before it rotates, by default.
pub const DEFAULT_INFO_LOG_MAX_BYTES: usize = 16 << 20;

impl Resources {
    /// Process-wide accounting; memtable reservations are included in cache usage.
    pub fn memory_usage(&self) -> (usize, usize) {
        (
            self.cache.get_usage() + self.record_pool.used.load(Relaxed),
            self.write_buffers.get_usage(),
        )
    }

    /// Part of [`Self::memory_usage`]'s cache: what running reads hold, and the rows of records.
    pub fn pinned_and_records(&self) -> (usize, usize) {
        let records = self.record_pool.used.load(Relaxed);
        (self.cache.get_pinned_usage(), records)
    }

    /// Memory the running long scans hold to read ahead, beside the cache.
    pub fn readahead_bytes(&self) -> usize {
        self.readahead.used.load(Relaxed)
    }

    pub fn block_reads(&self) -> [BlockReads; 3] {
        use rocksdb::statistics::Ticker::*;
        [
            ("data", BlockCacheDataHit, BlockCacheDataMiss),
            ("index", BlockCacheIndexHit, BlockCacheIndexMiss),
            ("filter", BlockCacheFilterHit, BlockCacheFilterMiss),
        ]
        .map(|(kind, hits, misses)| BlockReads {
            kind,
            hits: self.statistics.get_ticker_count(hits),
            misses: self.statistics.get_ticker_count(misses),
        })
    }

    pub fn new(config: StoreConfig) -> Resources {
        // LRU, not HyperClockCache: lowering an LRU cache's capacity evicts at once, so the
        // process can give memory back under pressure while idle (a clock cache evicts only
        // on its next insert, which an idle or refusing server never makes).
        let records = config.cache_bytes / RECORD_SHARE;
        let cache = Cache::new_lru_cache(config.cache_bytes - records);
        // allow_stall = false: one full family must not stall the other databases (spec 1.5).
        let write_buffers = WriteBufferManager::new_write_buffer_manager_with_cache(
            config.memtable_bytes,
            false,
            cache.clone(),
        );
        // Statistics feed `db.memory()` and the metrics. The tickers are relaxed atomic
        // increments; `ExceptHistogramOrTimers` skips every timer and histogram, which add a
        // clock read to the read path, so the cost is a few ns per block.
        let mut statistics = Options::default();
        statistics.enable_statistics();
        statistics.set_statistics_level(rocksdb::statistics::StatsLevel::ExceptHistogramOrTimers);
        Resources {
            statistics,
            readahead: std::sync::Arc::new(Readahead {
                limit: config.cache_bytes / READAHEAD_SHARE,
                used: 0.into(),
            }),
            config,
            cache,
            write_buffers,
            info_log: (DEFAULT_INFO_LOG_KEEP, DEFAULT_INFO_LOG_MAX_BYTES),
            shed: Default::default(),
            records: Default::default(),
            record_pool: std::sync::Arc::new(crate::records::Pool {
                limit: records.into(),
                used: 0.into(),
            }),
            log_retention: None,
        }
    }

    /// The configured size of the cache: the block cache and the records.
    pub fn cache_bytes(&self) -> usize {
        self.config.cache_bytes
    }

    /// The configured capacity of the block cache.
    fn block_bytes(&self) -> usize {
        self.config.cache_bytes - self.config.cache_bytes / RECORD_SHARE
    }

    /// The records of one more database.
    fn records(&self) -> std::sync::Arc<Records> {
        let records = std::sync::Arc::new(Records::new(self.record_pool.clone()));
        let mut open = self.records.lock().unwrap_or_else(|e| e.into_inner());
        open.retain(|records| records.strong_count() > 0);
        open.push(std::sync::Arc::downgrade(&records));
        records
    }

    /// Gives every record and `bytes` more of the block cache back to the allocator now, evicting
    /// unpinned blocks, down to [`MIN_SHED_CACHE_BYTES`]. Returns the new capacity.
    /// The cache is the one large reclaimable consumer of process memory; a server near
    /// its memory limit sheds it instead of refusing every request until restart.
    pub fn shed_cache(&self, bytes: usize) -> usize {
        self.record_pool.limit.store(0, Relaxed);
        for records in &*self.records.lock().unwrap_or_else(|e| e.into_inner()) {
            if let Some(records) = records.upgrade() {
                records.clear(0);
            }
        }
        let configured = self.block_bytes();
        let floor = MIN_SHED_CACHE_BYTES.min(configured);
        let current = configured - self.shed.load(Relaxed);
        let target = current
            .min(self.cache.get_usage())
            .saturating_sub(bytes)
            .max(floor);
        self.shed.store(configured - target, Relaxed);
        self.cache.clone().set_capacity(target);
        target
    }

    /// Gives an eighth of the configured capacity back to the cache after
    /// [`Resources::shed_cache`]. In steps: the pressure that shrank it may still be there,
    /// and a cache that grows back whole refills and is shed again.
    pub fn restore_cache(&self) {
        let configured = self.block_bytes();
        let step = (configured / 8).max(MIN_SHED_CACHE_BYTES);
        let shed = self.shed.load(Relaxed).saturating_sub(step);
        self.shed.store(shed, Relaxed);
        self.cache.clone().set_capacity(configured - shed);
        let records = self.config.cache_bytes / RECORD_SHARE;
        let kept = self.record_pool.limit.load(Relaxed) + records / 8 + 1;
        self.record_pool.limit.store(kept.min(records), Relaxed);
    }

    /// Bytes of cache currently given back by [`Resources::shed_cache`].
    pub fn shed_bytes(&self) -> usize {
        let records = self.config.cache_bytes / RECORD_SHARE;
        self.shed.load(Relaxed) + records - self.record_pool.limit.load(Relaxed)
    }

    /// Keep at most `keep` RocksDB info logs per database (at least 1), each rotated at
    /// `max_bytes` (0: never by size). Applies to databases opened afterwards.
    pub fn with_info_log(mut self, keep: usize, max_bytes: usize) -> Resources {
        self.info_log = (keep.max(1), max_bytes);
        self
    }

    /// Keep flushed write-ahead log files for `seconds`, so that a standby that was away can go
    /// on from where it stopped (`crate::standby`, experimental). They are deleted earlier,
    /// oldest first, while the volume has less than `floor_bytes` free. Applies to databases
    /// opened afterwards; without it a log file goes as soon as it is flushed.
    pub fn with_log_retention(mut self, seconds: u64, floor_bytes: u64) -> Resources {
        // Above the space a commit asks for, so that it never has to be refused first.
        let floor = floor_bytes.max(wal_limit(&self).saturating_mul(2));
        let retention = crate::standby::LogRetention::new(seconds.max(1), floor);
        self.log_retention = Some(std::sync::Arc::new(retention));
        self
    }

    /// Refuse every commit from here on, of graphs opened with these resources and kept logs:
    /// the standby that follows them was promoted.
    pub fn refuse_commits(&self) {
        if let Some(retention) = &self.log_retention {
            retention
                .fenced
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Rocks(#[from] rocksdb::Error),
    #[error("column family {0} is missing")]
    MissingColumnFamily(&'static str),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error(transparent)]
    Key(#[from] KeyError),
    #[error("catalog: {0}")]
    Catalog(String),
    #[error("checkpoint: {0}")]
    Checkpoint(String),
    #[error("corrupt data: {0}")]
    Corrupt(String),
    /// A commit write that may or may not have reached disk.
    #[error("storage write outcome unknown: {0}")]
    UncertainWrite(String),
    /// Refused before writing: the volume could not also hold the flush of what memory holds.
    #[error(
        "not enough free disk: {free} bytes left, {needed} needed; free space or grow the volume"
    )]
    DiskFull { free: u64, needed: u64 },
    /// Refused before writing: the standby of this server was promoted (`Resources::refuse_commits`).
    #[error("the standby of this server was promoted: nothing is written here any more")]
    Fenced,
}

/// Tells files that are damaged, missing or unreadable from what passes by itself (a lock, a
/// full disk), which must not be taken for damage.
pub(crate) fn open_error(e: rocksdb::Error) -> StoreError {
    let text = e.to_string();
    let lost = e.kind() == rocksdb::ErrorKind::IOError
        && ["No such file or directory", "Input/output error"]
            .iter()
            .any(|cause| text.contains(cause));
    if lost || e.kind() == rocksdb::ErrorKind::Corruption {
        StoreError::Corrupt(format!(
            "{e} A database file is damaged or missing: put it back, or restore a checkpoint"
        ))
    } else {
        e.into()
    }
}

/// Bytes the WAL may reach before the families pinning it are flushed.
fn wal_limit(res: &Resources) -> u64 {
    u64::try_from(res.config.memtable_bytes)
        .unwrap_or(u64::MAX)
        .saturating_mul(2)
        .max(64 << 20)
}

pub struct Database {
    pub(crate) db: DB,
    /// Options of a family added to an open store; the lock lets one thread add it.
    family_format: std::sync::Mutex<Options>,
    /// The vector family has options of its own.
    vector_format: std::sync::Mutex<Options>,
    pub(crate) committer: crate::txn::Committer,
    pub(crate) intents: crate::intents::Intents,
    pub(crate) alloc: crate::alloc::IdAllocator,
    pub(crate) id_block: u64,
    pub(crate) id_key: std::sync::OnceLock<brainwire_core::ids::IdKey>,
    pub(crate) request_ledger: Option<request_ledger::LedgerState>,
    pub(crate) fulltext: crate::fulltext::StatsTable,
    pub(crate) build_threads: usize,
    /// Free bytes a commit must leave on the volume, see [`Database::check_free_disk`].
    pub(crate) disk_reserve: u64,
    /// See `crate::standby`: empty while nobody follows this graph.
    pub(crate) openings: std::sync::Mutex<crate::standby::Openings>,
    /// Log files kept for a standby; they give way before a commit is refused.
    log_retention: Option<std::sync::Arc<crate::standby::LogRetention>>,
    /// The DB options, kept to read RocksDB's tickers (WAL syncs in tests, block cache
    /// hits and misses for `db.memory()`); `None` for a database opened by `for_test`.
    pub(crate) statistics: Option<Options>,
    pub(crate) readahead: std::sync::Arc<Readahead>,
    /// The process-wide block cache this database reads through, its configured size and the
    /// bytes of it given back for now.
    cache: Option<(Cache, usize, std::sync::Arc<std::sync::atomic::AtomicUsize>)>,
    pub(crate) records: std::sync::Arc<Records>,
    /// What commits changed while a bulk load is open, see [`crate::bulk::BulkWatch`].
    pub(crate) bulk_watch: std::sync::Arc<crate::bulk::BulkWatch>,
    /// The catalog last read, with the stored bytes it was made from.
    pub(crate) catalog:
        std::sync::Mutex<Option<(Vec<u8>, std::sync::Arc<brainwire_core::schema::Catalog>)>>,
}

/// Block-cache effectiveness, as `CALL db.memory()` reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlockCacheStats {
    /// Data-block reads the databases of these resources served from the cache / had to read
    /// from disk. Index and filter blocks are not counted: see [`Resources::block_reads`].
    pub data_hits: u64,
    pub data_misses: u64,
    /// Bytes in the shared cache now (all databases, memtables included) and its configured size.
    pub usage_bytes: usize,
    pub capacity_bytes: usize,
}

/// The options of a store, whoever opens it. `create` it and the families it lacks.
pub(crate) fn db_options(res: &Resources, create: bool) -> Options {
    // A copy counts in the same set.
    let mut opts = res.statistics.clone();
    opts.create_if_missing(create);
    opts.create_missing_column_families(create);
    opts.set_write_buffer_manager(&res.write_buffers);
    // RocksDB keeps 1,000 info logs by default; housekeeping removes any excess too.
    opts.set_keep_log_file_num(res.info_log.0);
    opts.set_max_log_file_size(res.info_log.1);
    // Flushes and compactions run in parallel with ingestion.
    let cpus = std::thread::available_parallelism().map_or(4, |n| n.get()) as i32;
    opts.increase_parallelism(cpus.max(2));
    opts.set_max_background_jobs(cpus.clamp(4, 16));
    opts.set_max_subcompactions(4);
    // Every commit writes `meta` (the sequence marker), whose memtable
    // then rarely fills; a WAL file is kept until every family with data
    // in it has flushed, so without a cap the WAL grows to about four
    // times all families' write buffers. Past twice the memtable budget,
    // flush the families that pin the oldest WAL.
    opts.set_max_total_wal_size(wal_limit(res));
    // The MANIFEST names every closed log still needed, so an open refuses a store that
    // lost one instead of replaying the later ones over the gap.
    opts.set_track_and_verify_wals_in_manifest(true);
    opts
}

pub(crate) fn family_options(res: &Resources, name: &str) -> Options {
    let mut opts = table_options(Some(&res.cache), name);
    // A family holds up to four memtables while flushes lag, and the shared budget does not
    // stall writers, so a small budget needs smaller memtables than RocksDB's 64 MiB.
    opts.set_write_buffer_size((res.config.memtable_bytes / 4).clamp(1 << 20, 64 << 20));
    // An SST written with many deletions (an ontology reset, a big DETACH DELETE) is marked
    // for compaction at once, so its tombstones do not linger until the level fills: 2,000
    // deletions in any 10,000 consecutive entries, or half of the file.
    opts.add_compact_on_deletion_collector_factory(10_000, 2_000, 0.5);
    opts
}

/// The options of a column family, and of the SST files the bulk loader builds
/// (no cache there: a writer has none), so a bulk-loaded store reads like one
/// loaded by transactions.
pub(crate) fn table_options(cache: Option<&Cache>, name: &str) -> Options {
    let vectors = name == VECTOR_INDEX_FAMILY;
    let mut block = BlockBasedOptions::default();
    if let Some(cache) = cache {
        block.set_block_cache(cache);
    }
    // Vector codes are only ever read by long scans.
    block.set_block_size(if vectors { 64 * 1024 } else { 16 * 1024 });
    // Index and filter blocks are charged to the shared block cache instead
    // of living, unbounded, beside every open SST, so a store many times
    // larger than the cache keeps its reader memory inside the budget. Both
    // are partitioned: a read caches only the partitions it touches. The
    // small top-level partitions and L0's blocks stay pinned, and index and
    // filter blocks enter the LRU cache's high-priority pool, so a large scan
    // evicts data blocks first. Old SSTs
    // (no filter, one index block) keep working; these options apply to
    // files RocksDB writes from now on, as it flushes and compacts.
    block.set_cache_index_and_filter_blocks(true);
    block.set_cache_index_and_filter_blocks_with_high_priority(true);
    block.set_pin_l0_filter_and_index_blocks_in_cache(true);
    block.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    block.set_partition_filters(true);
    block.set_pin_top_level_index_and_filter(true);
    // Whole-key Bloom filters (10 bits per key, about 1% false positives) let
    // a point read of a node, primary key or ACL skip SSTs that lack the key.
    // No prefix extractor: it would change what an unbounded seek returns,
    // and every range scan here already stops at an explicit upper bound.
    block.set_bloom_filter(10.0, false);
    block.set_optimize_filters_for_memory(true);
    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block);
    // No filters on the last level, which holds most keys: graph reads look
    // up keys that exist (ids come from adjacency, indexes and the primary
    // key), where a last-level filter only costs cache. Upper levels, where
    // recent writes and most misses land, keep theirs. Measured: full
    // filters took a quarter of a 64 MiB cache and slowed ACL-checked scans.
    opts.set_optimize_filters_for_hits(true);
    if vectors {
        // Codes hardly compress, and every query would decompress all of them.
        opts.set_compression_type(DBCompressionType::None);
        opts.set_bottommost_compression_type(DBCompressionType::None);
    } else {
        opts.set_compression_type(DBCompressionType::Lz4);
        opts.set_bottommost_compression_type(DBCompressionType::Zstd);
    }
    // Bulk ingestion fills memtables faster than the defaults flush and
    // compact them; more memtables and a later L0 slowdown avoid write stalls.
    opts.set_max_write_buffer_number(4);
    opts.set_level_zero_slowdown_writes_trigger(40);
    opts.set_level_zero_stop_writes_trigger(64);
    opts
}

impl Database {
    pub fn open(path: &Path, res: &Resources) -> Result<Database, StoreError> {
        Self::open_ordinary(path, res, true)
    }

    /// Open an initialized store without creating it or missing column families.
    /// This still takes the ordinary exclusive RocksDB lock and may recover WAL.
    pub fn open_existing(path: &Path, res: &Resources) -> Result<Database, StoreError> {
        let metadata = std::fs::symlink_metadata(path).map_err(|error| {
            StoreError::Catalog(format!(
                "cannot inspect existing database {}: {error}",
                path.display()
            ))
        })?;
        if !metadata.is_dir() || !path.join("CURRENT").is_file() {
            return Err(StoreError::Catalog(format!(
                "{} is not an initialized database",
                path.display()
            )));
        }
        Self::open_ordinary(path, res, false)
    }

    fn open_ordinary(path: &Path, res: &Resources, create: bool) -> Result<Database, StoreError> {
        if path.join("CURRENT").is_file()
            && DB::list_cf(&Options::default(), path)
                .is_ok_and(|families| families.iter().any(|name| name == request_ledger::FAMILY))
        {
            return Err(StoreError::Catalog("experimental request-ledger format requires explicit authenticated server opt-in; ordinary offline check/backup/restore commands refuse it".into()));
        }
        Self::open_config(path, res, false, create, false)
    }

    fn open_config(
        path: &Path,
        res: &Resources,
        ledger: bool,
        create: bool,
        create_typed: bool,
    ) -> Result<Database, StoreError> {
        crate::standby::check_trusted(path)?;
        let claim = crate::standby::claim(path)?;
        let mut opts = db_options(res, create);
        if let Some(retention) = &res.log_retention {
            opts.set_wal_ttl_seconds(retention.seconds);
        }
        let existing_families = if path.join("CURRENT").is_file() {
            if let Err(damage) = crate::wal_check::check(path) {
                // The operator's way out leaves out commits that a follower may hold.
                crate::standby::forget(path)?;
                return Err(damage);
            }
            DB::list_cf(&opts, path).map_err(open_error)?
        } else {
            Vec::new()
        };
        if COLUMN_FAMILIES
            .iter()
            .any(|family| !existing_families.iter().any(|name| name == family))
        {
            // The open creates them.
            crate::standby::forget(path)?;
        }
        let typed = create_typed
            || existing_families
                .iter()
                .any(|name| name == TYPED_PROPERTY_FAMILY);
        let families = COLUMN_FAMILIES
            .iter()
            .copied()
            .chain(ledger.then_some(request_ledger::FAMILY))
            .chain(typed.then_some(TYPED_PROPERTY_FAMILY))
            .chain(
                OPTIONAL_FAMILIES
                    .into_iter()
                    .filter(|family| existing_families.iter().any(|name| name == family)),
            )
            .map(|name| ColumnFamilyDescriptor::new(name, family_options(res, name)));
        let mut db = DB::open_cf_descriptors(&opts, path, families).map_err(open_error)?;
        // Before the first write of its own.
        crate::standby::opened(path, db.latest_sequence_number())?;
        drop(claim);
        match &res.log_retention {
            Some(retention) => retention.watch(path),
            // Kept by an earlier configuration: nothing deletes them any more.
            None => {
                let _ = std::fs::remove_dir_all(path.join(crate::standby::ARCHIVE));
            }
        }
        crate::bulk::recover(&mut db, path)?;
        if let Err(e) = crate::txn::clear_partial_checkpoint(path) {
            // It only holds space: not a reason to refuse the data.
            eprintln!("an interrupted checkpoint could not be removed: {e}");
        }
        let sequence = load_commit_sequence(&db)?;
        let database = Database {
            db,
            family_format: std::sync::Mutex::new(family_options(res, TEMPORAL_FAMILY)),
            vector_format: std::sync::Mutex::new(family_options(res, VECTOR_INDEX_FAMILY)),
            committer: crate::txn::Committer::new(res.config.conflict_history_keys, sequence),
            intents: Default::default(),
            alloc: crate::alloc::IdAllocator::default(),
            id_block: res.config.id_block,
            id_key: Default::default(),
            request_ledger: None,
            fulltext: Default::default(),
            build_threads: res.config.build_threads(),
            disk_reserve: wal_limit(res),
            openings: std::sync::Mutex::new(crate::standby::read_openings(path)?),
            log_retention: res.log_retention.clone(),
            statistics: Some(opts),
            readahead: res.readahead.clone(),
            cache: Some((res.cache.clone(), res.block_bytes(), res.shed.clone())),
            records: res.records(),
            bulk_watch: Default::default(),
            catalog: Default::default(),
        };
        let catalog = database.catalog()?;
        let typed_catalog = catalog.as_ref().is_some_and(|c| c.has_property_types());
        if !create_typed && typed_catalog != typed {
            return Err(StoreError::Corrupt(
                "typed properties catalog and storage format disagree".into(),
            ));
        }
        // A build between two versions declared them without the marker.
        if catalog.is_some_and(|c| c.has_extended_index()) {
            database.ensure_extended_index_format()?;
        }
        database
            .committer
            .init_counts(crate::counts::load(&database.db, sequence)?);
        crate::fulltext::rebuild(&database)?;
        Ok(database)
    }

    /// Build a fresh typed standalone store out of sight, then publish without replacing any path.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub fn create_typed(
        path: &Path,
        res: &Resources,
        mapping: &GraphMapping,
    ) -> Result<(), StoreError> {
        use brainwire_core::schema::Catalog;
        use rustix::fs::{renameat_with, RenameFlags, CWD};
        use std::{fs, io};

        let reject = |message: &dyn std::fmt::Display| StoreError::Catalog(message.to_string());
        if !mapping.has_property_types() || path.file_name().is_none() {
            return Err(reject(&"a fresh path and a typed ontology are required"));
        }
        Catalog::apply(mapping, None).map_err(|error| reject(&error))?;
        match fs::symlink_metadata(path) {
            Ok(_) => return Err(reject(&"typed properties require a new database path")),
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(reject(&error)),
            Err(_) => {}
        }
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|error| reject(&error))?;
        let staging = tempfile::Builder::new()
            .prefix(".brainwire-typed-")
            .tempdir_in(parent)
            .map_err(|error| reject(&error))?;
        let database = Self::open_config(staging.path(), res, false, true, true)?;
        database
            .apply_ontology(mapping)
            .map_err(|error| reject(&error))?;
        drop(database);
        fs::File::open(staging.path())
            .and_then(|directory| directory.sync_all())
            .map_err(|error| reject(&error))?;
        renameat_with(CWD, staging.path(), CWD, path, RenameFlags::NOREPLACE).map_err(|error| {
            reject(&format!(
                "cannot publish typed database at new path: {error}"
            ))
        })?;
        let _ = staging.keep();
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| {
                reject(&format!(
                    "typed database was published but parent directory sync failed: {error}"
                ))
            })?;
        Ok(())
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub fn create_typed(
        _path: &Path,
        _res: &Resources,
        _mapping: &GraphMapping,
    ) -> Result<(), StoreError> {
        Err(StoreError::Catalog(
            "typed database creation requires Linux or macOS".into(),
        ))
    }

    pub fn directory_has_typed_property_format(path: &Path) -> Result<bool, StoreError> {
        Ok(path.join("CURRENT").is_file()
            && DB::list_cf(&Options::default(), path)?
                .iter()
                .any(|name| name == TYPED_PROPERTY_FAMILY))
    }

    pub fn has_typed_property_format(&self) -> bool {
        self.db.cf_handle(TYPED_PROPERTY_FAMILY).is_some()
    }

    /// Enable the relationship index format before sharing this database.
    /// Creating the column family makes older binaries refuse the volume.
    pub fn enable_relationship_index_format(&mut self, _res: &Resources) -> Result<(), StoreError> {
        self.ensure_relationship_format()
    }

    pub(crate) fn ensure_relationship_format(&self) -> Result<(), StoreError> {
        if self.has_relationship_index_format() {
            return Ok(());
        }
        if crate::replicated_apply::applied_state(self)
            .map_err(|error| StoreError::Catalog(error.to_string()))?
            .is_some()
        {
            return Err(StoreError::Catalog(
                "cannot enable relationship indexes on replicated storage".into(),
            ));
        }
        self.ensure_marker(RELATIONSHIP_INDEX_FAMILY)
    }

    /// The log does not tell a standby of a new family. For a caller that holds the committer
    /// lock, so that no checkpoint falls between the two: it would have the new identity and
    /// not the family.
    fn create_family_locked(&self, name: &str, options: &Options) -> Result<(), StoreError> {
        self.forget_followers()?;
        Ok(self.db.create_cf(name, options)?)
    }

    /// Before the first commit that stores a date, a time or a duration.
    pub(crate) fn ensure_temporal_format(&self) -> Result<(), StoreError> {
        self.ensure_marker(TEMPORAL_FAMILY)
    }

    /// The same for a commit, which holds the committer lock.
    pub(crate) fn ensure_temporal_format_locked(&self) -> Result<(), StoreError> {
        self.ensure_marker_locked(TEMPORAL_FAMILY)
    }

    /// Before the commit that declares the first extended index, so that no older server can
    /// write a node past it, not even while the index is empty.
    pub(crate) fn ensure_extended_index_format(&self) -> Result<(), StoreError> {
        self.ensure_marker(EXTENDED_INDEX_FAMILY)
    }

    /// The same for a commit, which holds the committer lock.
    pub(crate) fn ensure_extended_index_format_locked(&self) -> Result<(), StoreError> {
        self.ensure_marker_locked(EXTENDED_INDEX_FAMILY)
    }

    fn ensure_marker(&self, family: &str) -> Result<(), StoreError> {
        if self.db.cf_handle(family).is_some() {
            return Ok(());
        }
        self.committer
            .exclusive(|| self.ensure_marker_locked(family))
    }

    /// The committer lock first, always: a commit has it when it comes for `family_format`.
    fn ensure_marker_locked(&self, family: &str) -> Result<(), StoreError> {
        let options = self
            .family_format
            .lock()
            .map_err(|_| StoreError::Catalog("family format lock poisoned".into()))?;
        if self.db.cf_handle(family).is_none() {
            self.create_family_locked(family, &options)?;
        }
        Ok(())
    }

    /// Whether an extended index was ever declared here: a server older than them refuses to
    /// open this store.
    pub fn has_extended_index_format(&self) -> bool {
        self.db.cf_handle(EXTENDED_INDEX_FAMILY).is_some()
    }

    /// Whether a date, a time or a duration was ever stored here: a server older than them
    /// refuses to open this store.
    pub fn has_temporal_format(&self) -> bool {
        self.db.cf_handle(TEMPORAL_FAMILY).is_some()
    }

    pub fn has_relationship_index_format(&self) -> bool {
        self.db.cf_handle(RELATIONSHIP_INDEX_FAMILY).is_some()
    }

    /// Whether this store may hold vector indexes.
    pub(crate) fn check_vector_format(&self) -> Result<(), StoreError> {
        if crate::replicated_apply::applied_state(self)
            .map_err(|error| StoreError::Catalog(error.to_string()))?
            .is_some()
        {
            return Err(StoreError::Catalog(
                "cannot enable vector indexes on replicated storage".into(),
            ));
        }
        Ok(())
    }

    /// Create the vector index family with the commit of the first vector index. Older
    /// binaries then refuse the volume instead of letting the index go stale.
    pub(crate) fn ensure_vector_format(&self) -> Result<(), StoreError> {
        let options = self
            .vector_format
            .lock()
            .map_err(|_| StoreError::Catalog("vector format lock poisoned".into()))?;
        if self.has_vector_index_format() {
            return Ok(());
        }
        self.check_vector_format()?;
        // No commit comes for `vector_format` with the committer lock held.
        self.committer
            .exclusive(|| self.create_family_locked(VECTOR_INDEX_FAMILY, &options))
    }

    pub fn has_vector_index_format(&self) -> bool {
        self.db.cf_handle(VECTOR_INDEX_FAMILY).is_some()
    }

    /// Every family that holds graph data, the optional index families included.
    pub(crate) fn family_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        COLUMN_FAMILIES
            .into_iter()
            .chain(
                self.has_relationship_index_format()
                    .then_some(RELATIONSHIP_INDEX_FAMILY),
            )
            .chain(
                self.has_vector_index_format()
                    .then_some(VECTOR_INDEX_FAMILY),
            )
    }

    /// Every family there is, the ones without graph data included.
    pub(crate) fn all_family_names(&self) -> impl Iterator<Item = &'static str> {
        // `family_names` leaves out some of the optional ones; not a second list of which.
        let named: Vec<_> = self.family_names().collect();
        let others = [rocksdb::DEFAULT_COLUMN_FAMILY_NAME, TYPED_PROPERTY_FAMILY];
        let others = others.into_iter().chain(OPTIONAL_FAMILIES);
        let others = others
            .filter(|name| !named.contains(name) && self.db.cf_handle(name).is_some())
            .collect::<Vec<_>>();
        named.into_iter().chain(others)
    }

    /// Native consistent checkpoint of committed data. Never overwrites a path.
    /// Parent must exist; destination cannot be nested inside the live database.
    /// SST hardlinks are immutable; this is not an off-machine backup.
    pub fn checkpoint(&self, destination: &Path) -> Result<(), StoreError> {
        self.checkpoint_with_sequence(destination).map(|_| ())
    }

    /// Creates a checkpoint and returns the durable sequence captured with its
    /// data. Commits wait only while the data is captured with hard links inside the
    /// database, so the receipt cannot describe a newer or older store state. A copy to
    /// another file system is made after that, beside the commits.
    pub fn checkpoint_with_sequence(&self, destination: &Path) -> Result<Option<u64>, StoreError> {
        if self.request_ledger.is_some() {
            return Err(StoreError::Checkpoint(
                "experimental request-ledger checkpoint/restore/fork is not supported".into(),
            ));
        }
        let error = |e: std::io::Error| StoreError::Checkpoint(e.to_string());
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = std::fs::canonicalize(parent).map_err(error)?;
        let source = std::fs::canonicalize(self.directory()).map_err(error)?;
        if parent.starts_with(&source) {
            return Err(StoreError::Checkpoint(
                "destination must be outside the source database".into(),
            ));
        }
        let name = destination.file_name().ok_or_else(|| {
            StoreError::Checkpoint("destination needs a new directory name".into())
        })?;
        let destination = parent.join(name);
        match std::fs::symlink_metadata(&destination) {
            Ok(_) => {
                return Err(StoreError::Checkpoint(
                    "destination already exists; refusing overwrite".into(),
                ))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(error(e)),
        }
        // Before the commit lock, so that the capture flushes only what arrives in between.
        self.flush_all()?;
        let capture = || self.committer.checkpoint(&self.db, &destination);
        // Once more if a kept log was deleted for room while it was being listed.
        match capture() {
            Err(_) if self.log_retention.is_some() => capture(),
            made => made,
        }
    }

    /// Block-cache hits, misses, usage and size (see [`BlockCacheStats`]); zeros for a
    /// database opened without a shared cache.
    pub fn block_cache_stats(&self) -> BlockCacheStats {
        use rocksdb::statistics::Ticker;
        let (data_hits, data_misses) = self.statistics.as_ref().map_or((0, 0), |o| {
            (
                o.get_ticker_count(Ticker::BlockCacheDataHit),
                o.get_ticker_count(Ticker::BlockCacheDataMiss),
            )
        });
        let (usage_bytes, capacity_bytes) =
            self.cache.as_ref().map_or((0, 0), |(cache, size, shed)| {
                let capacity = size - shed.load(Relaxed) + self.records.limit();
                (cache.get_usage() + self.records.used(), capacity)
            });
        BlockCacheStats {
            data_hits,
            data_misses,
            usage_bytes,
            capacity_bytes,
        }
    }

    pub fn directory(&self) -> &Path {
        self.db.path()
    }

    /// Current SST metadata from RocksDB; no graph records are scanned.
    pub fn live_sst_files(&self) -> Result<Vec<rocksdb::LiveFile>, StoreError> {
        Ok(self.db.live_files()?)
    }

    /// The table files on disk and their sizes, smallest first: what to read once after a
    /// start so the first queries do not wait for the disk.
    pub fn table_files(&self) -> Result<Vec<(std::path::PathBuf, u64)>, StoreError> {
        let mut files: Vec<_> = self
            .live_sst_files()?
            .into_iter()
            .map(|f| {
                let path = self.directory().join(f.name.trim_start_matches('/'));
                (path, f.size as u64)
            })
            .collect();
        files.sort_by_key(|(_, size)| *size);
        Ok(files)
    }

    pub(crate) fn cf(
        &self,
        name: &'static str,
    ) -> Result<std::sync::Arc<rocksdb::BoundColumnFamily<'_>>, StoreError> {
        self.db
            .cf_handle(name)
            .ok_or(StoreError::MissingColumnFamily(name))
    }

    /// Whether the disk keeps up with the writes: files that wait at level 0 in the fullest
    /// family, bytes that wait for compaction, and whether RocksDB slows or stops writes now.
    pub fn write_backlog(&self) -> (u64, u64, bool) {
        let (mut files, mut pending) = (0, 0);
        for cf in self.family_names().filter_map(|name| self.cf(name).ok()) {
            let int = |name| self.db.property_int_value_cf(&cf, name).ok().flatten();
            files = files.max(int("rocksdb.num-files-at-level0").unwrap_or(0));
            pending += int("rocksdb.estimate-pending-compaction-bytes").unwrap_or(0);
        }
        let int = |name| self.db.property_int_value(name).ok().flatten();
        let slowed = int("rocksdb.is-write-stopped").unwrap_or(0) > 0
            || int("rocksdb.actual-delayed-write-rate").unwrap_or(0) > 0;
        (files, pending, slowed)
    }

    /// Point-in-time RocksDB estimates per column family. These are engine
    /// properties, not exact graph counts or a complete process-RSS budget.
    pub fn storage_metrics(
        &self,
    ) -> Result<BTreeMap<&'static str, BTreeMap<&'static str, Option<u64>>>, StoreError> {
        const PROPERTIES: [(&str, &str); 4] = [
            ("estimated_keys", "rocksdb.estimate-num-keys"),
            ("live_data_bytes", "rocksdb.estimate-live-data-size"),
            ("memtable_bytes", "rocksdb.cur-size-all-mem-tables"),
            ("level0_files", "rocksdb.num-files-at-level0"),
        ];
        let mut families = BTreeMap::new();
        for name in self.family_names() {
            let cf = self.cf(name)?;
            let mut metrics = BTreeMap::new();
            for (label, property) in PROPERTIES {
                metrics.insert(label, self.db.property_int_value_cf(&cf, property)?);
            }
            families.insert(name, metrics);
        }
        Ok(families)
    }
}

/// One column family's RocksDB state: memtables, live data and the SST files per level.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FamilyStorage {
    pub name: String,
    /// Active and immutable memtables, in bytes; not on disk yet.
    pub memtable_bytes: Option<u64>,
    /// Memtables full and waiting to be flushed.
    pub immutable_memtables: Option<u64>,
    /// RocksDB's estimate of the bytes compaction still has to rewrite.
    pub pending_compaction_bytes: Option<u64>,
    /// RocksDB's estimate of the live (not overwritten or deleted) data.
    pub live_data_bytes: Option<u64>,
    /// RocksDB's estimate of the keys (`rocksdb.estimate-num-keys`): one per node in
    /// `node`, one per relationship in `out`. Deletions not yet compacted skew it.
    pub estimated_keys: Option<u64>,
    /// `(level, files, bytes)` for L0..L6.
    pub levels: Vec<(u32, u64, u64)>,
}

/// A graph's footprint on disk, read from RocksDB properties, its live file list and the
/// directory; no graph records are read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageReport {
    /// Every file under the graph's directory.
    pub directory_bytes: u64,
    pub sst_files: u64,
    pub sst_bytes: u64,
    /// Write-ahead log files (`*.log`): writes not flushed to SST files yet.
    pub wal_bytes: u64,
    /// When the newest SST file was written (the last flush or compaction), in ms since the epoch.
    pub newest_sst_unix_ms: Option<u64>,
    /// Free (for this user) and total bytes of the volume holding the graph.
    pub volume_free_bytes: Option<u64>,
    pub volume_total_bytes: Option<u64>,
    pub families: Vec<FamilyStorage>,
}

/// The bytes of every file under `path` (0 when it does not exist); links are not followed.
pub fn directory_bytes(path: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => directory_bytes(&e.path()),
            Ok(t) if t.is_file() => e.metadata().map_or(0, |m| m.len()),
            _ => 0,
        })
        .sum()
}

/// Free (for an unprivileged user) and total bytes of the volume holding `path`.
pub fn volume_bytes(path: &Path) -> Option<(u64, u64)> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let v = rustix::fs::statvfs(path).ok()?;
        Some((
            v.f_bavail.saturating_mul(v.f_frsize),
            v.f_blocks.saturating_mul(v.f_frsize),
        ))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = path;
        None
    }
}

impl Database {
    /// Refuses a write of `bytes` while nothing of it is on disk yet. A WAL write that hits
    /// a full disk has an unknown outcome and stops all writes until reopen; this is a plain
    /// rollback, and writes resume once space is back.
    /// ponytail: a check, not a reservation; a compaction or another process can still take
    /// the space meanwhile, and then the write fails as it always did.
    ///
    /// What `removes` more than it adds may use half the reserve: deleting is the way out of a
    /// full volume that cannot grow.
    pub(crate) fn check_free_disk(&self, bytes: usize, removes: bool) -> Result<(), StoreError> {
        let reserve = self.disk_reserve / if removes { 2 } else { 1 };
        let needed = reserve.saturating_add(bytes as u64);
        let free = || volume_bytes(self.directory()).map_or(u64::MAX, |(free, _)| free);
        let mut left = free();
        if let Some(retention) = &self.log_retention {
            if retention.fenced.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(StoreError::Fenced);
            }
            let target = needed.max(retention.floor);
            if left < target {
                retention.make_room(self.directory(), target, left < needed);
                left = free();
            }
        }
        if left < needed {
            return Err(StoreError::DiskFull { free: left, needed });
        }
        Ok(())
    }

    /// Free bytes of the volume when they are too few for a commit to be accepted.
    pub fn low_disk(&self) -> Option<u64> {
        match self.check_free_disk(0, false) {
            Err(StoreError::DiskFull { free, .. }) => Some(free),
            _ => None,
        }
    }

    /// The graph's disk footprint and RocksDB state per column family; see [`StorageReport`].
    pub fn storage_report(&self) -> Result<StorageReport, StoreError> {
        const LEVELS: u32 = 7;
        let live = self.live_sst_files()?;
        let mut report = StorageReport {
            directory_bytes: directory_bytes(self.directory()),
            sst_files: live.len() as u64,
            sst_bytes: live.iter().map(|f| f.size as u64).sum(),
            ..Default::default()
        };
        if let Ok(entries) = std::fs::read_dir(self.directory()) {
            for e in entries.flatten() {
                let name = e.file_name();
                let name = name.to_string_lossy();
                let Ok(meta) = e.metadata() else { continue };
                if name.ends_with(".log") && meta.is_file() {
                    report.wal_bytes += meta.len();
                } else if name.ends_with(".sst") {
                    let ms = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_millis() as u64);
                    report.newest_sst_unix_ms = report.newest_sst_unix_ms.max(ms);
                }
            }
        }
        if let Some((free, total)) = volume_bytes(self.directory()) {
            report.volume_free_bytes = Some(free);
            report.volume_total_bytes = Some(total);
        }
        let names = self.family_names().chain(["default"]);
        for name in names {
            let Some(cf) = self.db.cf_handle(name) else {
                continue;
            };
            let int = |p: &str| self.db.property_int_value_cf(&cf, p);
            let mut levels: Vec<(u32, u64, u64)> = (0..LEVELS).map(|l| (l, 0, 0)).collect();
            for f in live.iter().filter(|f| f.column_family_name == name) {
                let l = (f.level.max(0) as usize).min(LEVELS as usize - 1);
                levels[l].1 += 1;
                levels[l].2 += f.size as u64;
            }
            report.families.push(FamilyStorage {
                name: name.to_string(),
                memtable_bytes: int("rocksdb.cur-size-all-mem-tables")?,
                immutable_memtables: int("rocksdb.num-immutable-mem-table")?,
                pending_compaction_bytes: int("rocksdb.estimate-pending-compaction-bytes")?,
                live_data_bytes: int("rocksdb.estimate-live-data-size")?,
                estimated_keys: int("rocksdb.estimate-num-keys")?,
                levels,
            });
        }
        Ok(report)
    }
}

#[cfg(test)]
impl Database {
    /// To open a store read-only: RocksDB crashes on a manifest that names log files, as one
    /// of ours may, unless it is told to track them.
    pub(crate) fn read_only_options() -> Options {
        let mut options = Options::default();
        options.set_track_and_verify_wals_in_manifest(true);
        options
    }

    /// Wraps an already-open RocksDB handle (for example opened read-only,
    /// to reach a write failure `Database::open` cannot produce) as a
    /// `Database`, without depending on its exact field set from outside
    /// this module — `txn.rs`'s tests used to build `Database { .. }`
    /// directly, which would need updating every time this struct gains a
    /// field (Task 8+).
    pub(crate) fn for_test(db: DB, conflict_history_keys: usize) -> Database {
        let sequence = load_commit_sequence(&db).expect("valid test database commit marker");
        let database = Database {
            db,
            family_format: std::sync::Mutex::new(Options::default()),
            vector_format: std::sync::Mutex::new(Options::default()),
            committer: crate::txn::Committer::new(conflict_history_keys, sequence),
            intents: Default::default(),
            alloc: crate::alloc::IdAllocator::default(),
            id_block: StoreConfig::for_tests().id_block,
            id_key: Default::default(),
            request_ledger: None,
            fulltext: Default::default(),
            build_threads: StoreConfig::for_tests().build_threads(),
            disk_reserve: 0,
            openings: Default::default(),
            log_retention: None,
            statistics: None,
            readahead: std::sync::Arc::new(Readahead {
                limit: usize::MAX,
                used: 0.into(),
            }),
            cache: None,
            records: std::sync::Arc::new(Records::new(Default::default())),
            bulk_watch: Default::default(),
            catalog: Default::default(),
        };
        database
            .committer
            .init_counts(crate::counts::load(&database.db, sequence).expect("readable counts"));
        crate::fulltext::rebuild(&database).expect("readable test database");
        database
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_threads_default_and_clamp() {
        let config = |n| StoreConfig {
            fulltext_build_threads: n,
            ..StoreConfig::for_tests()
        };
        assert!((1..=4).contains(&config(0).build_threads()));
        assert_eq!(config(3).build_threads(), 3);
        assert_eq!(config(64).build_threads(), 64);
        assert_eq!(config(65_535).build_threads(), MAX_FULLTEXT_BUILD_THREADS);
    }

    /// A store with `n` 1 KiB node values flushed to SST files, so reads go through the cache.
    fn flushed_store(n: u32, cache: usize) -> (tempfile::TempDir, Resources, Database) {
        use crate::txn::Cf;
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig {
            cache_bytes: cache,
            ..StoreConfig::for_tests()
        });
        let db = Database::open(&dir.path().join("g"), &resources).unwrap();
        for chunk in (0..n).collect::<Vec<_>>().chunks(10_000) {
            let mut txn = db.begin();
            for i in chunk {
                txn.put(
                    Cf::Node,
                    u64::from(*i).to_be_bytes().to_vec(),
                    vec![7; 1024],
                );
            }
            txn.commit().unwrap();
        }
        db.db.flush_cf(&db.cf("node").unwrap()).unwrap();
        (dir, resources, db)
    }

    #[test]
    fn a_scan_in_short_uncached_ranges_leaves_the_block_cache_to_queries() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(60_000, 256 << 20);
        let txn = db.begin();
        let grown = [true, false].map(|uncached| {
            let before = resources.memory_usage().0;
            let mut seen = 0;
            for at in (0..60_000_u64).step_by(4_000) {
                let (lo, hi) = (at.to_be_bytes(), (at + 4_000).to_be_bytes());
                let visit = |_: &[u8], _: &[u8]| {
                    seen += 1;
                    Ok::<_, StoreError>(())
                };
                if uncached {
                    txn.visit_range_uncached(Cf::Node, &lo, &hi, visit).unwrap();
                } else {
                    txn.visit_range(Cf::Node, &lo, &hi, visit).unwrap();
                }
            }
            assert_eq!(seen, 60_000);
            resources.memory_usage().0.saturating_sub(before)
        });
        assert!(grown[0] < 12 << 20, "the scan cached {} bytes", grown[0]);
        // The same ranges through the cache do fill it: the test measures something.
        assert!(grown[1] > 40 << 20, "cached only {} bytes", grown[1]);
    }

    /// Each long scan reads 2 MiB ahead while an eighth of the cache has room for it. The others
    /// read ahead less, see the same rows, and take no memory of that size.
    #[test]
    fn many_long_scans_read_ahead_inside_their_share() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(20_000, 32 << 20);
        let txn = db.begin();
        // How many scans run inside each other, and what they hold at the deepest point.
        fn nested(
            txn: &crate::txn::Txn<'_>,
            depth: usize,
            resources: &Resources,
        ) -> (usize, usize) {
            let (mut rows, mut held) = (0, 0);
            txn.visit_prefix::<StoreError>(Cf::Node, &[], |_, _| {
                rows += 1;
                if rows == 10_000 {
                    held = resources.readahead_bytes();
                    if depth > 1 {
                        let (inner, most) = nested(txn, depth - 1, resources);
                        assert_eq!(inner, 20_000);
                        held = most;
                    }
                }
                Ok(())
            })
            .unwrap();
            (rows, held)
        }
        assert_eq!(nested(&txn, 1, &resources), (20_000, 2 << 20));
        assert_eq!(nested(&txn, 6, &resources), (20_000, 4 << 20));
        assert_eq!(resources.readahead_bytes(), 0);
    }

    /// One set of RocksDB counters serves every database, and tells the kinds of block apart.
    #[test]
    fn databases_share_their_counters() {
        use crate::txn::Cf;
        let resources = Resources::new(StoreConfig::for_tests());
        let dir = tempfile::tempdir().unwrap();
        let open = |name: &str| Database::open(&dir.path().join(name), &resources).unwrap();
        let (one, other) = (open("one"), open("other"));
        for db in [&one, &other] {
            let mut txn = db.begin();
            txn.put(Cf::Node, vec![1; 8], vec![7; 64]);
            txn.commit().unwrap();
            db.flush_all().unwrap();
        }
        let missed = || resources.block_reads()[0].misses;
        let before = missed();
        for db in [&one, &other] {
            db.begin().get(Cf::Node, &[1; 8]).unwrap().unwrap();
        }
        assert_eq!(missed(), before + 2);
        assert_eq!(one.block_cache_stats().data_misses, missed());
        assert_eq!(
            resources.block_reads().map(|r| r.kind),
            ["data", "index", "filter"]
        );
    }

    #[test]
    fn an_uncached_existence_check_leaves_the_block_cache_to_queries() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(60_000, 256 << 20);
        let before = resources.memory_usage().0;
        let txn = db.begin();
        for i in 0..60_000_u64 {
            assert!(txn.exists_uncached(Cf::Node, &i.to_be_bytes()).unwrap());
        }
        assert!(!txn
            .exists_uncached(Cf::Node, &u64::MAX.to_be_bytes())
            .unwrap());
        let uncached = resources.memory_usage().0.saturating_sub(before);
        // 60 MiB of values were checked; only index and filter blocks may be cached.
        assert!(uncached < 12 << 20, "the check cached {uncached} bytes");
        // The same reads through the cache do fill it: the test measures something.
        for i in 0..60_000_u64 {
            txn.get(Cf::Node, &i.to_be_bytes()).unwrap();
        }
        let cached = resources.memory_usage().0.saturating_sub(before);
        assert!(cached > 40 << 20, "plain reads cached only {cached} bytes");
    }

    #[test]
    fn a_bulk_write_reads_leave_the_block_cache_to_queries() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(60_000, 256 << 20);
        let keys: Vec<[u8; 8]> = (0..60_000_u64).map(|i| i.to_be_bytes()).collect();
        let before = resources.memory_usage().0;
        let mut txn = db.begin();
        assert!(!txn.set_cold_reads(true));
        for key in &keys[..20_000] {
            assert!(txn.get(Cf::Node, key).unwrap().is_some());
        }
        for key in &keys[20_000..40_000] {
            txn.with_get::<StoreError, _>(Cf::Node, key, |v| {
                assert!(v.is_some());
                Ok(())
            })
            .unwrap();
        }
        let mut found = 0;
        txn.with_multi_get::<StoreError>(Cf::Node, &keys[40_000..], true, |_, v| {
            found += usize::from(v.is_some());
            Ok(())
        })
        .unwrap();
        assert_eq!(found, 20_000);
        let cold = resources.memory_usage().0.saturating_sub(before);
        assert!(cold < 12 << 20, "cold reads cached {cold} bytes");
        // A write staged in the transaction still wins over the snapshot.
        txn.put(Cf::Node, keys[0].to_vec(), b"new".to_vec());
        assert_eq!(txn.get(Cf::Node, &keys[0]).unwrap().unwrap(), b"new");
        // Switched off, the same reads fill the cache past the bound the cold ones kept
        // (the test measures something). How much stays cached varies with the machine.
        txn.set_cold_reads(false);
        for key in &keys[1..30_000] {
            txn.get(Cf::Node, key).unwrap();
        }
        let warm = resources.memory_usage().0.saturating_sub(before);
        assert!(
            warm > 12 << 20,
            "plain reads cached only {warm} bytes, cold ones {cold}"
        );
    }

    #[test]
    fn block_cache_stats_count_data_hits_and_misses() {
        use crate::txn::Cf;
        let (_dir, _resources, db) = flushed_store(5_000, 64 << 20);
        let before = db.block_cache_stats();
        let txn = db.begin();
        for _ in 0..2 {
            for i in 0..5_000_u64 {
                txn.get(Cf::Node, &i.to_be_bytes()).unwrap().unwrap();
            }
        }
        let after = db.block_cache_stats();
        assert!(after.data_misses > before.data_misses);
        assert!(after.data_hits > before.data_hits);
        assert_eq!(after.capacity_bytes, 64 << 20);
        assert!(after.usage_bytes > 0);
    }

    #[test]
    fn a_long_scan_does_not_fill_the_block_cache() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(60_000, 256 << 20);
        let before = resources.memory_usage().0;
        let mut seen = 0;
        db.begin()
            .visit_prefix::<StoreError>(Cf::Node, &[], |_, _| {
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, 60_000);
        let grown = resources.memory_usage().0.saturating_sub(before);
        // 60 MiB of values were read; only the first few thousand keys may be cached.
        assert!(grown < 12 << 20, "a full scan cached {grown} bytes");
    }

    #[test]
    fn shedding_the_cache_gives_memory_back_at_once_and_restores() {
        use crate::txn::Cf;
        let (_dir, resources, db) = flushed_store(30_000, 256 << 20);
        let txn = db.begin();
        for i in 0..30_000_u64 {
            txn.get(Cf::Node, &i.to_be_bytes()).unwrap().unwrap();
        }
        let full = resources.memory_usage().0;
        assert!(full > 24 << 20, "point reads cached {full} bytes");
        let capacity = resources.shed_cache(full);
        assert_eq!(capacity, MIN_SHED_CACHE_BYTES);
        assert!(resources.memory_usage().0 <= MIN_SHED_CACHE_BYTES + (1 << 20));
        assert!(resources.shed_bytes() > 0);
        assert_eq!(
            db.block_cache_stats().capacity_bytes,
            MIN_SHED_CACHE_BYTES,
            "the capacity in force"
        );
        // It comes back in steps: an eighth of the records, and of the blocks or the floor.
        resources.restore_cache();
        let step = MIN_SHED_CACHE_BYTES + (8 << 20);
        let capacity = db.block_cache_stats().capacity_bytes;
        assert!((capacity - MIN_SHED_CACHE_BYTES).abs_diff(step) <= 1);
        let mut steps = 1;
        while resources.shed_bytes() > 0 {
            resources.restore_cache();
            steps += 1;
        }
        assert_eq!(steps, 8);
        assert_eq!(resources.shed_bytes(), 0);
        assert_eq!(db.block_cache_stats().capacity_bytes, 256 << 20);
        for i in 0..30_000_u64 {
            txn.get(Cf::Node, &i.to_be_bytes()).unwrap().unwrap();
        }
        assert!(resources.memory_usage().0 > 24 << 20, "capacity restored");
    }

    #[test]
    fn existing_open_does_not_create_a_database_or_missing_column_families() {
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let missing = dir.path().join("missing");
        assert!(Database::open_existing(&missing, &resources).is_err());
        assert!(!missing.exists());
        let partial = dir.path().join("partial");
        drop(DB::open_default(&partial).unwrap());
        let before = DB::list_cf(&Options::default(), &partial).unwrap();
        assert!(Database::open_existing(&partial, &resources).is_err());
        assert_eq!(DB::list_cf(&Options::default(), &partial).unwrap(), before);
    }

    #[test]
    fn existing_open_preserves_typed_and_relationship_index_families() {
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"property_types":{"title":"string"}}]}"#,
        ).unwrap();
        let typed = dir.path().join("typed");
        Database::create_typed(&typed, &resources, &mapping).unwrap();
        let before = DB::list_cf(&Options::default(), &typed).unwrap();
        let db = Database::open_existing(&typed, &resources).unwrap();
        assert!(db.catalog().unwrap().unwrap().has_property_types());
        drop(db);
        assert_eq!(DB::list_cf(&Options::default(), &typed).unwrap(), before);
        let indexed = dir.path().join("indexed");
        let mut db = Database::open(&indexed, &resources).unwrap();
        db.enable_relationship_index_format(&resources).unwrap();
        drop(db);
        let before = DB::list_cf(&Options::default(), &indexed).unwrap();
        let db = Database::open_existing(&indexed, &resources).unwrap();
        assert!(db.has_relationship_index_format());
        drop(db);
        assert_eq!(DB::list_cf(&Options::default(), &indexed).unwrap(), before);
    }

    #[test]
    fn opening_requires_both_typed_catalog_and_storage_marker() {
        use crate::graph::CATALOG_KEY;
        use crate::txn::Cf;
        use brainwire_core::schema::Catalog;

        let root = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"property_types":{"title":"string"}}]}"#,
        ).unwrap();
        let regular = root.path().join("regular");
        let db = Database::open(&regular, &resources).unwrap();
        let mut transaction = db.begin();
        transaction.put(
            Cf::Meta,
            CATALOG_KEY.to_vec(),
            serde_json::to_vec(&Catalog::apply(&mapping, None).unwrap()).unwrap(),
        );
        transaction.commit().unwrap();
        drop(db);
        let error = Database::open(&regular, &resources).err().unwrap();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error}");

        let partial = root.path().join("partial");
        drop(Database::open_config(&partial, &resources, false, true, true).unwrap());
        let error = Database::open(&partial, &resources).err().unwrap();
        assert!(matches!(error, StoreError::Corrupt(_)), "{error}");
    }

    #[test]
    fn a_checkpoint_to_another_disk_does_not_hold_the_commits() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let data = dir.path().join("data");
        let db = std::sync::Arc::new(Database::open(&data, &res).unwrap());
        let put = |db: &Database, key: &[u8]| {
            let mut txn = db.begin();
            txn.put(crate::txn::Cf::Pk, key.to_vec(), b"v".to_vec());
            txn.commit().unwrap();
        };
        put(&db, b"before");
        let live = std::sync::Arc::clone(&db);
        crate::txn::OTHER_DISK.set(Some(Box::new(move || put(&live, b"during"))));
        let destination = dir.path().join("copy");
        let sequence = db.checkpoint_with_sequence(&destination).unwrap();
        // A second copy to the same name is refused and leaves the first.
        assert!(db.checkpoint(&destination).is_err());
        crate::txn::OTHER_DISK.set(None);
        let copy = Database::open(&destination, &res).unwrap();
        let has =
            |db: &Database, key: &[u8]| db.begin().get(crate::txn::Cf::Pk, key).unwrap().is_some();
        assert!(has(&copy, b"before") && !has(&copy, b"during") && has(&db, b"during"));
        assert_eq!(sequence, Some(1));
        // Nothing of the capture stays, nor of one that a crash left.
        let left = |dir: &Path| {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .filter(|n| n.starts_with("checkpoint") || n.ends_with(".tmp"))
                .collect::<Vec<_>>()
        };
        assert!(left(&data).is_empty() && left(dir.path()).is_empty());
        drop(copy);
        drop(db);
        std::fs::create_dir(data.join("checkpoint.stage")).unwrap();
        std::fs::write(data.join("checkpoint.stage/000001.sst"), "x").unwrap();
        drop(Database::open(&data, &res).unwrap());
        assert!(left(&data).is_empty());
    }

    #[test]
    fn an_interrupted_checkpoint_is_removed_at_the_next_open() {
        let dir = tempfile::tempdir().unwrap();
        let (data, copies) = (dir.path().join("data"), dir.path().join("copies"));
        std::fs::create_dir(&copies).unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(&data, &res).unwrap();
        db.checkpoint(&copies.join("good")).unwrap();
        let marker = data.join("checkpoint.pending");
        assert!(!marker.exists());
        drop(db);
        // The process died while it built `half`; `other.tmp` is somebody else's.
        for name in ["half.tmp", "other.tmp"] {
            std::fs::create_dir(copies.join(name)).unwrap();
            std::fs::write(copies.join(name).join("000001.sst"), "x").unwrap();
        }
        std::fs::write(&marker, copies.join("half").to_str().unwrap()).unwrap();
        drop(Database::open(&data, &res).unwrap());
        let mut left: Vec<_> = std::fs::read_dir(&copies)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["good", "other.tmp"]);
        assert!(!marker.exists());
        // Died before the name was on disk, or before the directory existed.
        for name in ["", "/nowhere/at/all"] {
            std::fs::write(&marker, name).unwrap();
            drop(Database::open(&data, &res).unwrap());
            assert!(!marker.exists());
        }
    }

    #[test]
    fn checkpoint_reopens_committed_schema_indexes_and_counter_without_pending_writes() {
        use crate::graph::{check_invariants, find_by_indexed_property, merge_node};
        use brainwire_core::{schema::GraphMapping, value::Value};
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let db = Database::open(&dir.path().join("source"), &resources).unwrap();
        let mapping:GraphMapping=serde_json::from_str(r#"{"version":"1","nodes":[{"label":"Item","properties":["n"],"indexed_fields":["n"]}],"edges":[]}"#).unwrap();
        let catalog = db.apply_ontology(&mapping).unwrap();
        let mut tx = db.begin();
        merge_node(
            &mut tx,
            &catalog,
            "Item",
            "committed",
            &BTreeMap::from([("n".into(), Value::Int(7))]),
        )
        .unwrap();
        tx.commit().unwrap();
        let mut pending = db.begin();
        merge_node(&mut pending, &catalog, "Item", "pending", &BTreeMap::new()).unwrap();
        let destination = dir.path().join("checkpoint");
        db.checkpoint(&destination).unwrap();
        assert!(db.checkpoint(&destination).is_err());
        #[cfg(unix)]
        {
            let link = dir.path().join("broken-link");
            std::os::unix::fs::symlink(dir.path().join("missing"), &link).unwrap();
            assert!(db.checkpoint(&link).is_err());
            assert!(std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink());
        }
        assert!(db.checkpoint(&db.directory().join("nested")).is_err());
        let mut tx = db.begin();
        merge_node(
            &mut tx,
            &catalog,
            "Item",
            "committed",
            &BTreeMap::from([("n".into(), Value::Int(8))]),
        )
        .unwrap();
        tx.commit().unwrap();
        drop(pending);
        drop(db);
        let restored = Database::open(&destination, &resources).unwrap();
        assert_eq!(restored.stats().unwrap().nodes, 1);
        let catalog = restored.catalog().unwrap().unwrap();
        assert_eq!(
            find_by_indexed_property(
                &restored.begin(),
                &catalog.node_types[0],
                "n",
                &Value::Int(7)
            )
            .unwrap()
            .unwrap()
            .len(),
            1
        );
        check_invariants(&restored).unwrap();
        let mut tx = restored.begin();
        merge_node(&mut tx, &catalog, "Item", "restored-new", &BTreeMap::new()).unwrap();
        tx.commit().unwrap();
        check_invariants(&restored).unwrap();
        assert_eq!(restored.stats().unwrap().nodes, 2);
    }

    /// The table options of stores written before filters and cached,
    /// partitioned indexes (v0.29 and earlier).
    fn previous_family_options() -> Options {
        let mut block = BlockBasedOptions::default();
        block.set_block_size(16 * 1024);
        let mut opts = Options::default();
        opts.set_block_based_table_factory(&block);
        opts.set_compression_type(DBCompressionType::Lz4);
        opts.set_bottommost_compression_type(DBCompressionType::Zstd);
        opts
    }

    type Dump = Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>;

    fn dump(db: &Database) -> Dump {
        COLUMN_FAMILIES
            .into_iter()
            .map(|name| {
                let rows = db
                    .db
                    .iterator_cf(&db.cf(name).unwrap(), rocksdb::IteratorMode::Start)
                    .map(|item| {
                        let (key, value) = item.unwrap();
                        (key.to_vec(), value.to_vec())
                    })
                    .collect();
                (name, rows)
            })
            .collect()
    }

    fn filter_bytes(db: &Database, name: &'static str) -> u64 {
        let properties = db
            .db
            .property_value_cf(&db.cf(name).unwrap(), "rocksdb.aggregated-table-properties")
            .unwrap()
            .unwrap();
        properties
            .split(';')
            .find_map(|part| part.trim().strip_prefix("filter block size="))
            .map_or(0, |size| size.trim().parse().unwrap())
    }

    #[test]
    fn a_store_written_with_the_previous_table_options_reads_identically() {
        use crate::graph::{
            check_invariants, find_by_entity_id, get_node, get_node_acl, in_edges, merge_edge,
            merge_node, out_edges, set_node_acl,
        };
        use brainwire_core::{acl::NodeAcl, value::Value};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("previous");
        let resources = Resources::new(StoreConfig::for_tests());
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        let families = COLUMN_FAMILIES
            .into_iter()
            .map(|name| ColumnFamilyDescriptor::new(name, previous_family_options()));
        let previous = Database::for_test(
            DB::open_cf_descriptors(&opts, &path, families).unwrap(),
            1_000_000,
        );
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Item","properties":["n","tag"],"indexed_fields":["n"]}],
                "edges":[{"type":"NEXT","from":{"label":"Item"},"to":{"label":"Item"},"properties":["w"]}]}"#,
        )
        .unwrap();
        let catalog = previous.apply_ontology(&mapping).unwrap();
        let mut ids = Vec::new();
        let mut tx = previous.begin();
        for i in 0..400i64 {
            let mut props = BTreeMap::from([("n".to_string(), Value::Int(i))]);
            if i % 3 != 0 {
                props.insert("tag".into(), Value::Str(format!("t{}", i % 7)));
            }
            ids.push(merge_node(&mut tx, &catalog, "Item", &format!("item-{i}"), &props).unwrap());
        }
        for (i, pair) in ids.windows(2).enumerate() {
            let props = BTreeMap::from([("w".to_string(), Value::Int(i as i64))]);
            merge_edge(&mut tx, &catalog, pair[0], "NEXT", pair[1], &props).unwrap();
        }
        for id in ids.iter().step_by(5) {
            let acl = NodeAcl {
                allow: vec!["user:alice".into()],
                ..Default::default()
            };
            set_node_acl(&mut tx, *id, &acl).unwrap();
        }
        tx.commit().unwrap();
        for name in COLUMN_FAMILIES {
            previous.db.flush_cf(&previous.cf(name).unwrap()).unwrap();
        }
        let probe = |db: &Database| -> Vec<String> {
            let txn = db.begin();
            (0..420)
                .map(|i| {
                    let found = find_by_entity_id(&txn, &format!("item-{i}"), None).unwrap();
                    let detail = found.first().map(|id| {
                        (
                            get_node(&txn, *id)
                                .unwrap()
                                .map(|node| (node.entity_id, node.row)),
                            get_node_acl(&txn, *id).unwrap(),
                            out_edges(&txn, *id).unwrap().len(),
                            in_edges(&txn, *id).unwrap().len(),
                        )
                    });
                    format!("{found:?} {detail:?}")
                })
                .collect()
        };
        let (rows, results) = (dump(&previous), probe(&previous));
        assert_eq!(
            filter_bytes(&previous, "node"),
            0,
            "previous files carry no filter"
        );
        drop(previous);

        let current = Database::open(&path, &resources).unwrap();
        assert_eq!(dump(&current), rows);
        assert_eq!(probe(&current), results);
        // RocksDB rewrites old files as it compacts; force it here.
        let mut compact = rocksdb::CompactOptions::default();
        compact.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::Force);
        for name in COLUMN_FAMILIES {
            let cf = current.cf(name).unwrap();
            current
                .db
                .compact_range_cf_opt(&cf, None::<&[u8]>, None::<&[u8]>, &compact);
        }
        assert_eq!(dump(&current), rows);
        assert_eq!(probe(&current), results);
        // The rewritten files are on the last level, which has no filters; a
        // new upper-level file has one, and lookups through it stay exact.
        let mut tx = current.begin();
        merge_node(&mut tx, &catalog, "Item", "late", &BTreeMap::new()).unwrap();
        tx.commit().unwrap();
        current.db.flush_cf(&current.cf("pk").unwrap()).unwrap();
        assert!(
            filter_bytes(&current, "pk") > 0,
            "new upper-level files carry filters"
        );
        let txn = current.begin();
        assert_eq!(find_by_entity_id(&txn, "late", None).unwrap().len(), 1);
        assert!(find_by_entity_id(&txn, "absent", None).unwrap().is_empty());
        drop(txn);
        assert_eq!(probe(&current), results);
        check_invariants(&current).unwrap();
        drop(current);
        let reopened = Database::open(&path, &resources).unwrap();
        assert_eq!(probe(&reopened), results);
    }

    #[test]
    fn creates_every_column_family() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        drop(Database::open(dir.path(), &res).unwrap());
        let names = rocksdb::DB::list_cf(&rocksdb::Options::default(), dir.path()).unwrap();
        for cf in COLUMN_FAMILIES {
            assert!(names.iter().any(|n| n == cf), "missing {cf}");
        }
    }

    #[test]
    fn data_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        {
            let db = Database::open(dir.path(), &res).unwrap();
            db.db.put_cf(&db.cf("node").unwrap(), b"k", b"v").unwrap();
        }
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(
            db.db.get_cf(&db.cf("node").unwrap(), b"k").unwrap(),
            Some(b"v".to_vec())
        );
    }

    #[test]
    fn two_databases_share_one_resources() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let res = Resources::new(StoreConfig::for_tests());
        let da = Database::open(a.path(), &res).unwrap();
        let db = Database::open(b.path(), &res).unwrap();
        da.db.put_cf(&da.cf("meta").unwrap(), b"x", b"1").unwrap();
        assert_eq!(db.db.get_cf(&db.cf("meta").unwrap(), b"x").unwrap(), None);
    }

    #[test]
    fn storage_metrics_report_every_column_family_without_claiming_exact_counts() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        let metrics = db.storage_metrics().unwrap();
        assert_eq!(metrics.len(), COLUMN_FAMILIES.len());
        for name in COLUMN_FAMILIES {
            assert!(metrics[name].contains_key("estimated_keys"));
            assert!(metrics[name].contains_key("live_data_bytes"));
            assert!(metrics[name].contains_key("memtable_bytes"));
            assert!(metrics[name].contains_key("level0_files"));
        }
    }

    // Additional tests beyond the brief: the plan's carried-over review rule
    // requires every public function and every error variant to be exercised
    // by at least one test. The three tests above never hit
    // `MissingColumnFamily`, `Codec`, `Key`, `Catalog` or `Corrupt`, and never
    // prove that a path which cannot be opened returns an error instead of
    // panicking, so they are added here.

    #[test]
    fn missing_column_family_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        match db.cf("nonexistent") {
            Err(StoreError::MissingColumnFamily(name)) => assert_eq!(name, "nonexistent"),
            Err(other) => panic!("expected MissingColumnFamily, got {other}"),
            Ok(_) => panic!("expected an error for a nonexistent column family"),
        };
    }

    #[test]
    fn a_path_that_cannot_be_opened_is_a_store_error_not_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        // A regular file where the database directory should be: RocksDB
        // cannot create or open a DB there.
        let blocked = dir.path().join("blocked");
        std::fs::write(&blocked, b"not a directory").unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        match Database::open(&blocked, &res) {
            Err(StoreError::Rocks(_)) => {}
            Err(other) => panic!("expected StoreError::Rocks, got {other}"),
            Ok(_) => panic!("expected opening a blocked path to fail"),
        }
    }

    #[test]
    fn resources_stores_the_config_it_was_given() {
        let cfg = StoreConfig::for_tests();
        let res = Resources::new(cfg);
        assert_eq!(res.config.cache_bytes, cfg.cache_bytes);
        assert_eq!(res.config.memtable_bytes, cfg.memtable_bytes);
        assert_eq!(res.config.id_block, cfg.id_block);
        assert_eq!(res.config.conflict_history_keys, cfg.conflict_history_keys);
    }

    #[test]
    fn codec_error_converts_into_store_error() {
        let err: StoreError = CodecError::Truncated.into();
        assert!(matches!(err, StoreError::Codec(CodecError::Truncated)));
        assert_eq!(err.to_string(), "row is truncated");
    }

    #[test]
    fn key_error_converts_into_store_error() {
        let err: StoreError = KeyError::Truncated.into();
        assert!(matches!(err, StoreError::Key(KeyError::Truncated)));
        assert_eq!(err.to_string(), "key is truncated");
    }

    #[test]
    fn catalog_error_carries_its_message() {
        let err = StoreError::Catalog("bad graph_mapping".to_string());
        assert_eq!(err.to_string(), "catalog: bad graph_mapping");
    }

    #[test]
    fn corrupt_error_carries_its_message() {
        let err = StoreError::Corrupt("bad row".to_string());
        assert_eq!(err.to_string(), "corrupt data: bad row");
    }
}
