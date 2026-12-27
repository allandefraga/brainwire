//! The Brainwire config: defaults, an optional TOML file, and environment
//! overrides (spec "Configuration": one TOML file with environment overrides
//! for containers). Every key can be set by an environment variable named
//! `BRAINWIRE_<SECTION>_<KEY>`, uppercase, e.g. `BRAINWIRE_MEMORY_CACHE`.
//!
//! `load` discovers the host/container memory limit, but never looks at the current
//! directory or reads `std::env::vars()` itself. `main.rs` is
//! responsible for the implicit `./brainwire.toml` lookup (`find_file`) and
//! for collecting the process environment.

use std::collections::BTreeMap;
use std::io::{Cursor, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use brainwire_bolt::audit::Level;
use brainwire_bolt::proxy::Network;
use brainwire_store::db::MAX_FULLTEXT_BUILD_THREADS;
use serde::Deserialize;

use crate::availability::{self, AvailabilitySection, Mode, QuorumSection, StandbySection};
use crate::size::ByteSize;

#[path = "memory_defaults.rs"]
pub(crate) mod memory_defaults;

/// The whole config: the Bolt server and the RocksDB memory budget.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Config {
    pub server: ServerSection,
    pub memory: MemorySection,
    pub housekeeping: HousekeepingSection,
    pub audit: AuditSection,
    pub jwt: JwtSection,
    pub(crate) availability: AvailabilitySection,
    pub(crate) standby: StandbySection,
    pub(crate) quorum: QuorumSection,
}

/// Login with signed tokens of an identity provider (docs/token-login.md).
#[derive(Debug, Clone, PartialEq)]
pub struct JwtSection {
    /// The provider's public keys; unset is no token login.
    pub jwks_file: Option<PathBuf>,
    pub issuer: String,
    pub audience: String,
    /// The claim that names the login.
    pub claim: String,
}

impl Default for JwtSection {
    fn default() -> Self {
        JwtSection {
            jwks_file: None,
            issuer: String::new(),
            audience: String::new(),
            claim: "sub".into(),
        }
    }
}

impl JwtSection {
    fn fields(&mut self) -> [(&'static str, Field<'_>); 4] {
        [
            ("jwt.jwks_file", Field::File(&mut self.jwks_file)),
            ("jwt.issuer", Field::Text(&mut self.issuer)),
            ("jwt.audience", Field::Text(&mut self.audience)),
            ("jwt.claim", Field::Text(&mut self.claim)),
        ]
    }
}

/// The audit and slow-statement log (docs/audit-log.md).
#[derive(Debug, Clone, PartialEq)]
pub struct AuditSection {
    /// Where the log goes; unset is no log.
    pub file: Option<PathBuf>,
    pub level: Level,
    /// A statement that takes this long is logged at every level; 0 is off.
    pub slow_ms: u64,
    /// Log the text of reads and writes too, with the values written in it.
    pub statement_text: bool,
    /// The size a file is rotated at, and how many rotated ones are kept.
    pub max_size: ByteSize,
    pub keep: u64,
}

impl Default for AuditSection {
    fn default() -> Self {
        AuditSection {
            file: None,
            level: Level::Write,
            slow_ms: 0,
            statement_text: false,
            max_size: ByteSize(64 << 20),
            keep: 9,
        }
    }
}

impl AuditSection {
    fn fields(&mut self) -> [(&'static str, Field<'_>); 6] {
        [
            ("audit.file", Field::File(&mut self.file)),
            ("audit.level", Field::Level(&mut self.level)),
            ("audit.slow_ms", Field::U64(&mut self.slow_ms)),
            (
                "audit.statement_text",
                Field::Bool(&mut self.statement_text),
            ),
            ("audit.max_size", Field::Size(&mut self.max_size)),
            ("audit.keep", Field::U64(&mut self.keep)),
        ]
    }

    /// The log of a server whose default graph is `graph`, if there is to be one.
    pub fn options(&self, graph: &str) -> Option<brainwire_bolt::audit::Options> {
        Some(brainwire_bolt::audit::Options {
            file: self.file.clone()?,
            level: self.level,
            slow: (self.slow_ms > 0).then(|| std::time::Duration::from_millis(self.slow_ms)),
            statement_text: self.statement_text,
            max_bytes: self.max_size.0,
            keep: self.keep,
            default_graph: graph.to_owned(),
        })
    }
}

const LEVELS: [(&str, Level); 4] = [
    ("off", Level::Off),
    ("admin", Level::Admin),
    ("write", Level::Write),
    ("all", Level::All),
];

/// The background housekeeping routines (docs/guides/housekeeping.md).
#[derive(Debug, Clone, PartialEq)]
pub struct HousekeepingSection {
    pub enabled: bool,
    /// Seconds between runs: idle flush, compaction, info logs, virtual graph files.
    pub interval_secs: u64,
    /// Compact a family of an idle database with this many level-0 files; 0 is off.
    pub compact_l0_files: u64,
    /// Compact a family of an idle database whose deletions are this percent of its SST
    /// entries (at least 1,000); 0 is off.
    pub compact_tombstone_percent: u64,
    /// Seconds between full scans (orphans and the schema report); 0 is off.
    pub scan_interval_secs: u64,
    /// Delete orphans a scan finds.
    pub orphan_repair: bool,
    /// Drop empty labels and relationship types once empty for `schema_prune_grace_secs`.
    pub schema_prune: bool,
    pub schema_prune_grace_secs: u64,
    /// RocksDB info logs kept per database (`LOG` plus `LOG.old.*`).
    pub rocksdb_log_keep: u64,
    /// The size a RocksDB info log rotates at; 0 never rotates by size.
    pub rocksdb_log_max_size: ByteSize,
    /// Seconds an online bulk load session (`db.bulk.*`) may sit unused before it is aborted.
    pub bulk_session_idle_secs: u64,
    /// Seconds `db.bulk.publish` waits for running queries on its database to finish.
    pub bulk_publish_drain_timeout_secs: u64,
}

impl Default for HousekeepingSection {
    fn default() -> Self {
        HousekeepingSection {
            enabled: true,
            interval_secs: 300,
            compact_l0_files: 8,
            compact_tombstone_percent: 30,
            scan_interval_secs: 21_600,
            orphan_repair: true,
            schema_prune: false,
            schema_prune_grace_secs: 86_400,
            rocksdb_log_keep: brainwire_store::db::DEFAULT_INFO_LOG_KEEP as u64,
            rocksdb_log_max_size: ByteSize(brainwire_store::db::DEFAULT_INFO_LOG_MAX_BYTES as u64),
            bulk_session_idle_secs: 900,
            bulk_publish_drain_timeout_secs: 60,
        }
    }
}

/// A setting with a form of its own.
pub(crate) trait Written {
    fn set(&mut self, text: &str) -> Result<(), String>;
    fn text(&self) -> String;
}

impl<T: FromStr<Err = String> + ToString> Written for T {
    fn set(&mut self, text: &str) -> Result<(), String> {
        *self = text.parse()?;
        Ok(())
    }
    fn text(&self) -> String {
        self.to_string()
    }
}

pub(crate) enum Field<'a> {
    Bool(&'a mut bool),
    U64(&'a mut u64),
    Size(&'a mut ByteSize),
    File(&'a mut Option<PathBuf>),
    Level(&'a mut Level),
    Text(&'a mut String),
    Other(&'a mut dyn Written),
}

impl Field<'_> {
    fn set(self, key: &str, text: &str) -> Result<(), ConfigError> {
        let bad = |message: String| ConfigError::BadValue {
            key: key.into(),
            message,
        };
        match self {
            Field::Bool(v) => {
                *v = text
                    .parse()
                    .map_err(|_| bad("must be true or false".into()))?
            }
            Field::U64(v) => {
                *v = text
                    .parse()
                    .map_err(|e: std::num::ParseIntError| bad(e.to_string()))?
            }
            Field::Size(v) => {
                *v = text
                    .parse()
                    .map_err(|e: crate::size::ParseByteSizeError| bad(e.to_string()))?
            }
            Field::File(v) => *v = Some(nonblank_path(key, text.into())?),
            Field::Text(v) => *v = text.to_owned(),
            Field::Other(v) => v.set(text).map_err(bad)?,
            Field::Level(v) => {
                *v = LEVELS
                    .iter()
                    .find(|(name, _)| *name == text)
                    .ok_or_else(|| bad("must be off, admin, write or all".into()))?
                    .1
            }
        }
        Ok(())
    }

    fn text(self) -> String {
        match self {
            Field::Bool(v) => v.to_string(),
            Field::U64(v) => v.to_string(),
            Field::Size(v) => v.to_string(),
            Field::File(v) => v
                .as_ref()
                .map_or_else(|| "<unset>".into(), |path| path.display().to_string()),
            Field::Level(v) => LEVELS
                .iter()
                .find(|(_, level)| level == v)
                .map_or("", |(name, _)| name)
                .to_owned(),
            Field::Text(v) => v.clone(),
            Field::Other(v) => v.text(),
        }
    }
}

impl Config {
    /// The field of a key outside `server.*` and `memory.*`.
    fn field(&mut self, key: &str) -> Option<Field<'_>> {
        self.housekeeping
            .fields()
            .into_iter()
            .chain(self.audit.fields())
            .chain(self.jwt.fields())
            .chain(self.availability.fields())
            .chain(self.standby.fields())
            .chain(self.quorum.fields())
            .find_map(|(name, field)| (name == key).then_some(field))
    }
}

impl HousekeepingSection {
    /// Every key with its field: the one list parsing, `config show` and env use.
    fn fields(&mut self) -> [(&'static str, Field<'_>); 12] {
        [
            ("housekeeping.enabled", Field::Bool(&mut self.enabled)),
            (
                "housekeeping.interval_secs",
                Field::U64(&mut self.interval_secs),
            ),
            (
                "housekeeping.compact_l0_files",
                Field::U64(&mut self.compact_l0_files),
            ),
            (
                "housekeeping.compact_tombstone_percent",
                Field::U64(&mut self.compact_tombstone_percent),
            ),
            (
                "housekeeping.scan_interval_secs",
                Field::U64(&mut self.scan_interval_secs),
            ),
            (
                "housekeeping.orphan_repair",
                Field::Bool(&mut self.orphan_repair),
            ),
            (
                "housekeeping.schema_prune",
                Field::Bool(&mut self.schema_prune),
            ),
            (
                "housekeeping.schema_prune_grace_secs",
                Field::U64(&mut self.schema_prune_grace_secs),
            ),
            (
                "housekeeping.rocksdb_log_keep",
                Field::U64(&mut self.rocksdb_log_keep),
            ),
            (
                "housekeeping.rocksdb_log_max_size",
                Field::Size(&mut self.rocksdb_log_max_size),
            ),
            (
                "housekeeping.bulk_session_idle_secs",
                Field::U64(&mut self.bulk_session_idle_secs),
            ),
            (
                "housekeeping.bulk_publish_drain_timeout_secs",
                Field::U64(&mut self.bulk_publish_drain_timeout_secs),
            ),
        ]
    }
}

/// Bolt listener, data directory, default database and message-size limit.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerSection {
    pub listen: String,
    /// Where `GET /metrics` answers; empty is nowhere.
    pub metrics_listen: String,
    pub data_dir: PathBuf,
    pub default_database: String,
    pub max_message: ByteSize,
    pub max_decoded_message: ByteSize,
    /// The longest query text; values sent as parameters do not count.
    pub max_query_text: ByteSize,
    pub io_timeout_ms: u64,
    pub max_connections: usize,
    /// The most connections of one client address; 0 is no limit.
    pub max_connections_per_peer: usize,
    /// Proxies that send a PROXY protocol v2 header first; none by default.
    pub proxy_protocol_from: Vec<Network>,
    pub query_timeout_ms: u64,
    pub admission_wait_ms: u64,
    pub shutdown_grace_ms: u64,
    pub auth_file: Option<PathBuf>,
    pub tls_cert_file: Option<PathBuf>,
    pub tls_key_file: Option<PathBuf>,
    /// Root for online `CALL db.checkpoint(name)`; unset disables it.
    pub checkpoint_dir: Option<PathBuf>,
    /// Experimental standalone request ledger; new graphs only, authenticated.
    pub request_ledger: bool,
    pub relationship_indexes: bool,
    /// DuckDB memory limit of each virtual graph, in MiB, reserved from `memory.virtual`
    /// while the graph is open. A join, sort or aggregate that needs more
    /// spills to disk up to `virtual_duckdb_spill_mib`, then fails with the memory error.
    pub virtual_duckdb_memory_mib: u64,
    /// Disk a virtual graph's DuckDB may spill to, in MiB, under `data_dir/.vgraphs/.spill`
    /// (`serve/` for the server, `cli/` for `vgraph` commands);
    /// 0 turns spilling off.
    pub virtual_duckdb_spill_mib: u64,
    /// Disk, in MiB, a stored graph's large group-by, DISTINCT or ORDER BY may spill to when
    /// it outgrows `memory.query`, under `data_dir/.spill/query` (wiped at startup), shared by
    /// every query; 0 turns spilling off and such queries are refused at the budget.
    pub query_spill_mib: u64,
    /// The most rows one scan of a warehouse table (Redshift, Databricks) may fetch; a query
    /// that needs more fails with a client error.
    pub virtual_warehouse_max_rows: u64,
    /// Seconds an unused Redshift connection stays open in the pool between transactions.
    pub virtual_warehouse_pool_idle_secs: u64,
    /// The most idle Redshift connections the pool keeps; 0 turns the pool off (one connection
    /// per transaction, closed at its end).
    pub virtual_warehouse_pool_size: u64,
    /// DuckDB threads per virtual graph; 0 picks half the cores, at most 8.
    pub virtual_duckdb_threads: u16,
    /// Threads an online full-text build batch analyzes on; 0 picks half the
    /// cores, at most 4.
    pub fulltext_build_threads: u16,
    /// Directory the DuckLake extension loads from; nothing is downloaded at runtime.
    pub virtual_duckdb_extension_dir: Option<PathBuf>,
}

impl Default for ServerSection {
    fn default() -> Self {
        ServerSection {
            listen: "127.0.0.1:7687".to_string(),
            metrics_listen: String::new(),
            data_dir: PathBuf::from("./data"),
            default_database: "default".to_string(),
            max_message: ByteSize(256 << 20),
            max_query_text: ByteSize(brainwire_cypher::parser::DEFAULT_TEXT_BYTES as u64),
            max_decoded_message: ByteSize(256 << 20),
            io_timeout_ms: 300_000,
            max_connections: 256,
            max_connections_per_peer: 0,
            proxy_protocol_from: Vec::new(),
            query_timeout_ms: 30_000,
            admission_wait_ms: 900_000,
            // Below Docker's default 10 s stop timeout, so the drain ends first.
            shutdown_grace_ms: 8_000,
            auth_file: None,
            tls_cert_file: None,
            tls_key_file: None,
            checkpoint_dir: None,
            request_ledger: false,
            relationship_indexes: false,
            virtual_duckdb_memory_mib: 1024,
            virtual_duckdb_spill_mib: 4096,
            query_spill_mib: 16384,
            virtual_warehouse_max_rows: 1_000_000,
            virtual_warehouse_pool_idle_secs: 60,
            virtual_warehouse_pool_size: 8,
            virtual_duckdb_threads: 0,
            fulltext_build_threads: 0,
            virtual_duckdb_extension_dir: None,
        }
    }
}

/// The 16 GB node's memory budget (design spec 1.5): a RocksDB block cache
/// with the memtables charged inside it, and a ceiling for query execution.
#[derive(Debug, Clone, PartialEq)]
pub struct MemorySection {
    pub cache: ByteSize,
    pub memtables: ByteSize,
    pub query: ByteSize,
    /// Shared Bolt assembled-input and decoded-storage admission, separate from query memory.
    pub ingress: ByteSize,
    /// Sampled process RSS admission threshold; not a hard ceiling. Zero disables it.
    pub limit: ByteSize,
    /// DuckDB memory all virtual graphs share (`memory.virtual`): each instance takes its
    /// `server.virtual_duckdb_memory_mib`, or what is left. Zero (the default) is no shared
    /// total: opt in, so a server that opens many graphs today keeps opening them.
    pub virtual_graphs: ByteSize,
    /// One ceiling for the whole process (`memory.total`; 0, the default, is unset). When
    /// set, every budget not set explicitly is a share of it: cache 1/4 (memtables 1/16 up to 256 MiB,
    /// inside it), query 1/8, ingress 1/8 (at most 512 MiB), virtual 1/4 (each graph at most
    /// a quarter of that), and the RSS guard (`limit`) at 9/10. Explicit budgets must fit in it.
    pub total: ByteSize,
}

/// Defaults derived from a host's physical memory stay light: a store larger than memory is
/// read through the OS page cache (compressed SST blocks), and RSS stays small and
/// predictable. In a container, or under `memory.total`, the cache is a quarter of the limit.
/// Explicit `memory.cache` / `memory.memtables` values are never capped.
pub const LIGHT_CACHE: u64 = 2 << 30;
pub const LIGHT_MEMTABLES: u64 = 256 << 20;

impl Default for MemorySection {
    fn default() -> Self {
        MemorySection {
            cache: ByteSize(LIGHT_CACHE),
            memtables: ByteSize(LIGHT_MEMTABLES),
            query: ByteSize(2 << 30),
            ingress: ByteSize(256 << 20),
            limit: ByteSize(0),
            virtual_graphs: ByteSize(0),
            total: ByteSize(0),
        }
    }
}

/// Where one config field's effective value came from.
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    Default,
    Detected(String),
    File(PathBuf),
    Env(String),
    /// A share of `memory.total`.
    Total,
}

/// A loaded config together with the provenance of every field, keyed by its
/// dotted name (`"server.listen"`, `"memory.cache"`, ...).
#[derive(Debug, Clone, PartialEq)]
pub struct Loaded {
    pub config: Config,
    pub sources: BTreeMap<&'static str, Source>,
    // Keep the same discovery used for defaults even if all fields are overridden.
    detected_memory: Option<memory_defaults::MemoryLimit>,
}

/// Everything that can go wrong loading a config. Never panics on bad input.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read the config file: {0}")]
    Io(String),
    #[error("cannot parse the config file: {0}")]
    Parse(String),
    #[error("bad value for `{key}`: {message}")]
    BadValue { key: String, message: String },
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

fn networks<'a>(names: impl Iterator<Item = &'a str>) -> Result<Vec<Network>, ConfigError> {
    let networks = names.map(str::parse).collect::<Result<_, _>>();
    networks.map_err(|message| ConfigError::BadValue {
        key: "server.proxy_protocol_from".into(),
        message,
    })
}

/// The dotted keys `load` tracks provenance for, in the order `config show`
/// prints them. `pub(crate)` so `main.rs` and `describe` share this single
/// list instead of each keeping their own copy (fix round 1: a second,
/// hand-copied list in `main.rs` could drift and panic on lookup).
pub(crate) const KEYS: [&str; 76] = [
    "server.listen",
    "server.data_dir",
    "server.metrics_listen",
    "server.default_database",
    "server.max_message",
    "server.max_query_text",
    "server.max_decoded_message",
    "server.io_timeout_ms",
    "server.max_connections",
    "server.max_connections_per_peer",
    "server.proxy_protocol_from",
    "server.query_timeout_ms",
    "server.admission_wait_ms",
    "server.shutdown_grace_ms",
    "server.auth_file",
    "server.tls_cert_file",
    "server.tls_key_file",
    "server.checkpoint_dir",
    "server.request_ledger",
    "server.relationship_indexes",
    "server.virtual_duckdb_memory_mib",
    "server.virtual_duckdb_spill_mib",
    "server.query_spill_mib",
    "server.virtual_warehouse_max_rows",
    "server.virtual_warehouse_pool_idle_secs",
    "server.virtual_warehouse_pool_size",
    "server.virtual_duckdb_threads",
    "server.virtual_duckdb_extension_dir",
    "server.fulltext_build_threads",
    "memory.cache",
    "memory.memtables",
    "memory.query",
    "memory.ingress",
    "memory.limit",
    "memory.virtual",
    "memory.total",
    "housekeeping.enabled",
    "housekeeping.interval_secs",
    "housekeeping.compact_l0_files",
    "housekeeping.compact_tombstone_percent",
    "housekeeping.scan_interval_secs",
    "housekeeping.orphan_repair",
    "housekeeping.schema_prune",
    "housekeeping.schema_prune_grace_secs",
    "housekeeping.rocksdb_log_keep",
    "housekeeping.rocksdb_log_max_size",
    "housekeeping.bulk_session_idle_secs",
    "housekeeping.bulk_publish_drain_timeout_secs",
    "audit.file",
    "audit.level",
    "audit.slow_ms",
    "audit.statement_text",
    "audit.max_size",
    "audit.keep",
    "jwt.jwks_file",
    "jwt.issuer",
    "jwt.audience",
    "jwt.claim",
    "availability.mode",
    "availability.cluster_id",
    "availability.listen",
    "availability.token_file",
    "availability.tls_cert_file",
    "availability.tls_key_file",
    "availability.tls_ca_file",
    "standby.role",
    "standby.peer",
    "standby.retention_secs",
    "standby.min_free",
    "standby.check_mib_per_sec",
    "quorum.node_id",
    "quorum.peers",
    "quorum.max_log",
    "quorum.heartbeat_ms",
    "quorum.election_timeout_ms",
    "quorum.hand_over_ms",
];

/// The mode a key belongs to; `None` for the keys that every server has.
fn needs_mode(key: &str, mode: Mode) -> Option<bool> {
    match key.split_once('.')? {
        ("availability", "mode") => None,
        ("availability", _) => Some(mode != Mode::Off),
        ("standby", _) => Some(mode == Mode::Standby),
        ("quorum", _) => Some(mode == Mode::Quorum),
        _ => None,
    }
}

/// The minimum block cache: below this, RocksDB has no room left for the
/// memtables it charges inside the cache plus any actual block data.
const MIN_CACHE_BYTES: u64 = 64 << 20;

fn env_var_name(dotted_key: &str) -> String {
    format!(
        "BRAINWIRE_{}",
        dotted_key.to_ascii_uppercase().replace('.', "_")
    )
}

/// Environment names that look like a setting and are not one, each with the name probably
/// meant. A config file with an unknown key is refused; the environment is shared with other
/// programs (Kubernetes adds `BRAINWIRE_SERVICE_HOST` by itself), so this only warns.
pub fn unknown_settings<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    let known: Vec<(String, &str)> = KEYS
        .iter()
        .filter_map(|key| Some((env_var_name(key), key.split_once('.')?.1)))
        .collect();
    let mut warnings: Vec<String> = names
        .filter_map(|name| {
            let rest = name.strip_prefix("BRAINWIRE_")?;
            if known.iter().any(|(var, _)| var == name) {
                return None;
            }
            let (section, field) = rest.split_once('_').unwrap_or(("", rest));
            let sectioned = matches!(
                section,
                "SERVER"
                    | "MEMORY"
                    | "HOUSEKEEPING"
                    | "AUDIT"
                    | "AVAILABILITY"
                    | "STANDBY"
                    | "QUORUM"
            );
            let field = if sectioned { field } else { rest };
            let meant = known
                .iter()
                .find(|(_, key)| key.eq_ignore_ascii_case(field));
            match meant {
                Some((var, _)) => Some(format!(
                    "{name} is not a setting and is ignored; did you mean {var}?"
                )),
                None if sectioned && !field.contains("SERVICE_") && !field.starts_with("PORT") => {
                    Some(format!("{name} is not a setting and is ignored"))
                }
                None => None,
            }
        })
        .collect();
    warnings.sort();
    warnings
}

/// Mirrors `Config` with every field optional, so a partial TOML file can be
/// told apart from an unset one. Not part of the public API: `Config` itself
/// has no `Deserialize` impl, since `load` needs per-field provenance, not
/// just the merged values.
///
/// `deny_unknown_fields` on all three (fix round 1): without it, a typo like
/// `chace` for `cache`, or an entire bogus `[section]`, was silently ignored
/// (every key still reads as its default, exit 0) instead of being reported.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    #[serde(default)]
    server: FileServerSection,
    #[serde(default)]
    memory: FileMemorySection,
    /// These are checked key by key against `Config::field`.
    #[serde(default)]
    housekeeping: BTreeMap<String, toml::Value>,
    #[serde(default)]
    audit: BTreeMap<String, toml::Value>,
    #[serde(default)]
    jwt: BTreeMap<String, toml::Value>,
    #[serde(default)]
    availability: BTreeMap<String, toml::Value>,
    #[serde(default)]
    standby: BTreeMap<String, toml::Value>,
    #[serde(default)]
    quorum: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileServerSection {
    #[serde(default)]
    listen: Option<String>,
    #[serde(default)]
    data_dir: Option<PathBuf>,
    #[serde(default)]
    metrics_listen: Option<String>,
    #[serde(default)]
    default_database: Option<String>,
    #[serde(default)]
    max_message: Option<ByteSize>,
    max_query_text: Option<ByteSize>,
    #[serde(default)]
    max_decoded_message: Option<ByteSize>,
    #[serde(default)]
    io_timeout_ms: Option<u64>,
    #[serde(default)]
    max_connections: Option<usize>,
    max_connections_per_peer: Option<usize>,
    proxy_protocol_from: Option<Vec<String>>,
    #[serde(default)]
    query_timeout_ms: Option<u64>,
    #[serde(default)]
    admission_wait_ms: Option<u64>,
    #[serde(default)]
    shutdown_grace_ms: Option<u64>,
    #[serde(default)]
    auth_file: Option<PathBuf>,
    tls_cert_file: Option<PathBuf>,
    tls_key_file: Option<PathBuf>,
    #[serde(default)]
    checkpoint_dir: Option<PathBuf>,
    #[serde(default)]
    request_ledger: Option<bool>,
    relationship_indexes: Option<bool>,
    #[serde(default)]
    virtual_duckdb_memory_mib: Option<u64>,
    #[serde(default)]
    virtual_duckdb_spill_mib: Option<u64>,
    #[serde(default)]
    query_spill_mib: Option<u64>,
    virtual_warehouse_max_rows: Option<u64>,
    virtual_warehouse_pool_idle_secs: Option<u64>,
    virtual_warehouse_pool_size: Option<u64>,
    #[serde(default)]
    virtual_duckdb_threads: Option<u16>,
    #[serde(default)]
    virtual_duckdb_extension_dir: Option<PathBuf>,
    #[serde(default)]
    fulltext_build_threads: Option<u16>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileMemorySection {
    #[serde(default)]
    cache: Option<Amount>,
    #[serde(default)]
    memtables: Option<Amount>,
    #[serde(default)]
    query: Option<Amount>,
    #[serde(default)]
    ingress: Option<Amount>,
    #[serde(default)]
    limit: Option<Amount>,
    #[serde(default, rename = "virtual")]
    virtual_graphs: Option<Amount>,
    #[serde(default)]
    total: Option<Amount>,
}

/// Looks for `brainwire.toml` in `cwd`, for the implicit lookup `load` itself
/// never performs. `main.rs` calls this and passes the result on as `path`.
pub fn find_file(cwd: &Path) -> Option<PathBuf> {
    let candidate = cwd.join("brainwire.toml");
    candidate.is_file().then_some(candidate)
}

/// Loads detected host/container defaults, then TOML and environment overrides.
/// File and environment discovery remain the caller's responsibility.
pub fn load(path: Option<&Path>, env: &BTreeMap<String, String>) -> Result<Loaded, ConfigError> {
    load_all(path, env, memory_defaults::detect(), None)
}

/// The configuration of this process: `path` or else `./brainwire.toml`, the environment, and
/// the file of `--standby-config` or `--cluster-config`.
pub(crate) fn load_here(
    path: Option<&Path>,
    mode_file: Option<(Mode, &Path)>,
) -> Result<Loaded, String> {
    let cwd = std::env::current_dir().map_err(|e| format!("config: {e}"))?;
    let implicit = find_file(&cwd);
    let env = std::env::vars().collect();
    let path = path.or(implicit.as_deref());
    load_all(path, &env, memory_defaults::detect(), mode_file).map_err(|e| format!("config: {e}"))
}

#[cfg(test)]
fn load_with_limit(
    path: Option<&Path>,
    env: &BTreeMap<String, String>,
    limit: Option<memory_defaults::MemoryLimit>,
) -> Result<Loaded, ConfigError> {
    load_all(path, env, limit, None)
}

fn load_all(
    path: Option<&Path>,
    env: &BTreeMap<String, String>,
    limit: Option<memory_defaults::MemoryLimit>,
    mode_file: Option<(Mode, &Path)>,
) -> Result<Loaded, ConfigError> {
    let mut config = Config::default();
    let mut sources: BTreeMap<&'static str, Source> =
        KEYS.iter().map(|&key| (key, Source::Default)).collect();

    if let Some(limit) = &limit {
        // A container's limit is memory given to this process: the cache follows it. A
        // host's physical memory is shared with whatever else runs there.
        let shared = limit.kind == memory_defaults::MemoryCapacityKind::HostPhysical;
        let cap = if shared { LIGHT_CACHE } else { u64::MAX };
        config.memory.cache = ByteSize((limit.bytes / 4).min(cap));
        config.memory.memtables = ByteSize((limit.bytes / 16).min(LIGHT_MEMTABLES));
        // Queries get a quarter of a container. `memory.total` keeps an eighth: its parts must
        // add up, and a larger one would refuse configurations that start today.
        config.memory.query = ByteSize(limit.bytes / if shared { 8 } else { 4 });
        config.memory.ingress = ByteSize((limit.bytes / 8).min(512 << 20));
        config.memory.limit = ByteSize(limit.bytes / 10 * 9);
        // Each virtual graph's DuckDB: never more than a quarter of a small container.
        config.server.virtual_duckdb_memory_mib = config
            .server
            .virtual_duckdb_memory_mib
            .min((limit.bytes >> 22).max(64));
        for key in [
            "memory.cache",
            "memory.memtables",
            "memory.query",
            "memory.ingress",
            "memory.limit",
            "server.virtual_duckdb_memory_mib",
        ] {
            sources.insert(
                key,
                Source::Detected(format!("{} ({} bytes)", limit.source, limit.bytes)),
            );
        }
    }
    let mut shares = Shares::new();
    if let Some(path) = path {
        apply_file(path, &mut config, &mut sources, &mut shares)?;
    }
    apply_env(env, &mut config, &mut sources, &mut shares)?;
    if let Some((mode, path)) = mode_file {
        apply_mode_file(mode, path, &mut config, &mut sources)?;
    }
    let detected = limit.as_ref().map(|limit| limit.bytes);
    resolve_shares(&mut config, &shares, detected)?;
    split_total(&mut config, &mut sources)?;
    if !shares.is_empty() && config.memory.total.0 == 0 {
        shares_fit(&config, detected)?;
    }
    if let Some(limit) = &limit {
        if limit.bytes < 256 << 20 && matches!(sources["memory.cache"], Source::Detected(_)) {
            return Err(ConfigError::Invalid(format!(
                "detected memory limit {} bytes is below the minimum 256 MiB for automatic cache sizing ({}); configure explicit memory budgets only after validating workload headroom",
                limit.bytes, limit.source
            )));
        }
    }
    validate(&config)?;
    validate_mode(&config, &sources)?;

    Ok(Loaded {
        config,
        sources,
        detected_memory: limit,
    })
}

/// `memory.total`: every memory budget not set in the file or environment becomes its share
/// (see [`MemorySection::total`]), and the explicit ones must fit in it.
fn split_total(
    config: &mut Config,
    sources: &mut BTreeMap<&'static str, Source>,
) -> Result<(), ConfigError> {
    let t = config.memory.total.0;
    if t == 0 {
        return Ok(());
    }
    if t < 256 << 20 {
        return Err(ConfigError::Invalid(
            "memory.total must be 0 (unset) or at least 256 MiB".into(),
        ));
    }
    let derived = |key: &str, s: &BTreeMap<&'static str, Source>| {
        matches!(s.get(key), Some(Source::Default | Source::Detected(_)))
    };
    let m = &mut config.memory;
    for (key, slot, value) in [
        ("memory.cache", &mut m.cache, t / 4),
        (
            "memory.memtables",
            &mut m.memtables,
            (t / 16).min(LIGHT_MEMTABLES),
        ),
        ("memory.query", &mut m.query, t / 8),
        ("memory.ingress", &mut m.ingress, (t / 8).min(512 << 20)),
        ("memory.virtual", &mut m.virtual_graphs, t / 4),
        ("memory.limit", &mut m.limit, t / 10 * 9),
    ] {
        if derived(key, sources) {
            *slot = ByteSize(value);
            let key = KEYS.iter().find(|k| **k == key).expect("a memory key");
            sources.insert(key, Source::Total);
        }
    }
    if derived("server.virtual_duckdb_memory_mib", sources) {
        let quarter = (m.virtual_graphs.0 >> 20) / 4;
        config.server.virtual_duckdb_memory_mib =
            config.server.virtual_duckdb_memory_mib.min(quarter.max(64));
        sources.insert("server.virtual_duckdb_memory_mib", Source::Total);
    }
    // Explicit budgets that leave no room for a quarter get the light cache, as before.
    let m = &mut config.memory;
    let others = m
        .query
        .0
        .saturating_add(m.ingress.0)
        .saturating_add(m.virtual_graphs.0);
    if matches!(sources["memory.cache"], Source::Total) && m.cache.0 > t.saturating_sub(others) {
        m.cache.0 = m.cache.0.min(LIGHT_CACHE);
    }
    let m = &config.memory;
    let sum = [m.cache.0, m.query.0, m.ingress.0, m.virtual_graphs.0]
        .iter()
        .try_fold(0u64, |a, b| a.checked_add(*b));
    if sum.is_none_or(|s| s > t) || m.limit.0 > t {
        return Err(ConfigError::Invalid(format!(
            "memory.cache, memory.query, memory.ingress and memory.virtual add up to more than \
             memory.total ({}), or memory.limit is above it; lower them or leave them unset",
            m.total
        )));
    }
    Ok(())
}

/// A memory budget as written: a size, or a percentage of the memory there is.
#[derive(Debug, Clone, Copy)]
enum Amount {
    Size(ByteSize),
    Percent(f64),
}

/// The budgets given as a percentage, until [`resolve_shares`] makes them sizes.
type Shares = BTreeMap<&'static str, f64>;

impl FromStr for Amount {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let Some(number) = text.trim().strip_suffix('%') else {
            return text
                .parse()
                .map(Amount::Size)
                .map_err(|e: crate::size::ParseByteSizeError| e.to_string());
        };
        match number.trim().parse::<f64>() {
            Ok(percent) if percent > 0.0 && percent <= 100.0 => Ok(Amount::Percent(percent)),
            _ => Err(format!(
                "invalid percentage {text:?}: expected more than 0% and at most 100%"
            )),
        }
    }
}

impl<'de> Deserialize<'de> for Amount {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Written {
            Bytes(u64),
            Text(String),
        }
        match Written::deserialize(deserializer)? {
            Written::Bytes(bytes) => Ok(Amount::Size(ByteSize(bytes))),
            Written::Text(text) => text.parse().map_err(serde::de::Error::custom),
        }
    }
}

fn parse_amount(value: &str, key: &str) -> Result<Amount, ConfigError> {
    value.parse().map_err(|message| ConfigError::BadValue {
        key: key.to_string(),
        message,
    })
}

fn set_memory(slot: &mut ByteSize, key: &'static str, amount: Amount, shares: &mut Shares) {
    match amount {
        Amount::Size(size) => {
            *slot = size;
            shares.remove(key); // the environment overrides a percentage of the file
        }
        Amount::Percent(percent) => {
            shares.insert(key, percent);
        }
    }
}

/// Percentages become whole MiB of `memory.total` when it is set, else of the memory
/// detected; `memory.total` itself is always of the memory detected.
fn resolve_shares(
    config: &mut Config,
    shares: &Shares,
    detected: Option<u64>,
) -> Result<(), ConfigError> {
    let m = &mut config.memory;
    let part = |key: &str, base: Option<u64>| -> Result<Option<ByteSize>, ConfigError> {
        let Some(percent) = shares.get(key) else {
            return Ok(None);
        };
        let base = base.ok_or_else(|| ConfigError::BadValue {
            key: key.to_string(),
            message: "no memory limit was detected to take a percentage of; set a size".into(),
        })?;
        // Never 0, which means "unset" or "no limit" for some of them.
        let mib = ((base as f64 * percent / 100.0) as u64 >> 20).max(1);
        Ok(Some(ByteSize(mib << 20)))
    };
    if let Some(size) = part("memory.total", detected)? {
        m.total = size;
    }
    let base = (m.total.0 != 0).then_some(m.total.0).or(detected);
    for (key, slot) in [
        ("memory.cache", &mut m.cache),
        ("memory.memtables", &mut m.memtables),
        ("memory.query", &mut m.query),
        ("memory.ingress", &mut m.ingress),
        ("memory.virtual", &mut m.virtual_graphs),
        ("memory.limit", &mut m.limit),
    ] {
        if let Some(size) = part(key, base)? {
            *slot = size;
        }
    }
    Ok(())
}

/// Percentages divide the memory there is, so a division that cannot work is refused
/// ([`split_total`] does it for those of `memory.total`).
/// Sizes that do not fit are only warned about ([`memory_overcommit_warning`]).
fn shares_fit(config: &Config, detected: Option<u64>) -> Result<(), ConfigError> {
    let m = &config.memory;
    let room = [m.limit.0, detected.unwrap_or(0)]
        .into_iter()
        .filter(|bytes| *bytes != 0)
        .min()
        .unwrap_or(u64::MAX);
    let sum = [m.cache.0, m.query.0, m.ingress.0, m.virtual_graphs.0]
        .into_iter()
        .fold(0u64, u64::saturating_add);
    if sum > room {
        return Err(ConfigError::Invalid(format!(
            "memory.cache, memory.query, memory.ingress and memory.virtual add up to {} MiB, \
             more than the {} MiB the server may use (memory.limit, or the memory detected \
             when it is lower); lower the percentages",
            sum >> 20,
            room >> 20
        )));
    }
    Ok(())
}

fn apply_file(
    path: &Path,
    config: &mut Config,
    sources: &mut BTreeMap<&'static str, Source>,
    shares: &mut Shares,
) -> Result<(), ConfigError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))?;
    let file: FileConfig = toml::from_str(&text).map_err(|e| ConfigError::Parse(e.to_string()))?;

    if let Some(v) = file.server.listen {
        config.server.listen = v;
        sources.insert("server.listen", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.data_dir {
        config.server.data_dir = v;
        sources.insert("server.data_dir", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.metrics_listen {
        config.server.metrics_listen = v;
        sources.insert("server.metrics_listen", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.default_database {
        config.server.default_database = v;
        sources.insert("server.default_database", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.max_message {
        config.server.max_message = v;
        sources.insert("server.max_message", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.max_query_text {
        config.server.max_query_text = v;
        sources.insert("server.max_query_text", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.max_decoded_message {
        config.server.max_decoded_message = v;
        sources.insert(
            "server.max_decoded_message",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.query_timeout_ms {
        // The query and network budgets remain independent.
        config.server.query_timeout_ms = v;
        sources.insert("server.query_timeout_ms", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.io_timeout_ms {
        config.server.io_timeout_ms = v;
        sources.insert("server.io_timeout_ms", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.shutdown_grace_ms {
        config.server.shutdown_grace_ms = v;
        sources.insert("server.shutdown_grace_ms", Source::File(path.to_path_buf()));
    }
    if let Some(path_value) = file.server.auth_file {
        config.server.auth_file = Some(auth_file_path(path_value)?);
        sources.insert("server.auth_file", Source::File(path.to_path_buf()));
    }
    if let Some(value) = file.server.tls_cert_file {
        config.server.tls_cert_file = Some(nonblank_path("server.tls_cert_file", value)?);
        sources.insert("server.tls_cert_file", Source::File(path.to_path_buf()));
    }
    if let Some(value) = file.server.tls_key_file {
        config.server.tls_key_file = Some(nonblank_path("server.tls_key_file", value)?);
        sources.insert("server.tls_key_file", Source::File(path.to_path_buf()));
    }
    if let Some(path_value) = file.server.checkpoint_dir {
        config.server.checkpoint_dir = Some(nonblank_path("server.checkpoint_dir", path_value)?);
        sources.insert("server.checkpoint_dir", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.virtual_duckdb_memory_mib {
        config.server.virtual_duckdb_memory_mib = v;
        sources.insert(
            "server.virtual_duckdb_memory_mib",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.virtual_duckdb_spill_mib {
        config.server.virtual_duckdb_spill_mib = v;
        sources.insert(
            "server.virtual_duckdb_spill_mib",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.max_connections {
        config.server.max_connections = v;
        sources.insert("server.max_connections", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.max_connections_per_peer {
        config.server.max_connections_per_peer = v;
        sources.insert(
            "server.max_connections_per_peer",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.proxy_protocol_from {
        config.server.proxy_protocol_from = networks(v.iter().map(String::as_str))?;
        sources.insert(
            "server.proxy_protocol_from",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.admission_wait_ms {
        config.server.admission_wait_ms = v;
        sources.insert("server.admission_wait_ms", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.query_spill_mib {
        config.server.query_spill_mib = v;
        sources.insert("server.query_spill_mib", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.server.virtual_warehouse_max_rows {
        config.server.virtual_warehouse_max_rows = v;
        sources.insert(
            "server.virtual_warehouse_max_rows",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.virtual_warehouse_pool_idle_secs {
        config.server.virtual_warehouse_pool_idle_secs = v;
        sources.insert(
            "server.virtual_warehouse_pool_idle_secs",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.virtual_warehouse_pool_size {
        config.server.virtual_warehouse_pool_size = v;
        sources.insert(
            "server.virtual_warehouse_pool_size",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.virtual_duckdb_threads {
        config.server.virtual_duckdb_threads = v;
        sources.insert(
            "server.virtual_duckdb_threads",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(v) = file.server.fulltext_build_threads {
        config.server.fulltext_build_threads = v;
        sources.insert(
            "server.fulltext_build_threads",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(value) = file.server.virtual_duckdb_extension_dir {
        config.server.virtual_duckdb_extension_dir =
            Some(nonblank_path("server.virtual_duckdb_extension_dir", value)?);
        sources.insert(
            "server.virtual_duckdb_extension_dir",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(value) = file.server.relationship_indexes {
        config.server.relationship_indexes = value;
        sources.insert(
            "server.relationship_indexes",
            Source::File(path.to_path_buf()),
        );
    }
    if let Some(value) = file.server.request_ledger {
        config.server.request_ledger = value;
        sources.insert("server.request_ledger", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.cache {
        set_memory(&mut config.memory.cache, "memory.cache", v, shares);
        sources.insert("memory.cache", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.memtables {
        set_memory(&mut config.memory.memtables, "memory.memtables", v, shares);
        sources.insert("memory.memtables", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.query {
        set_memory(&mut config.memory.query, "memory.query", v, shares);
        sources.insert("memory.query", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.ingress {
        set_memory(&mut config.memory.ingress, "memory.ingress", v, shares);
        sources.insert("memory.ingress", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.limit {
        set_memory(&mut config.memory.limit, "memory.limit", v, shares);
        sources.insert("memory.limit", Source::File(path.to_path_buf()));
    }
    let sections = [
        ("housekeeping", &file.housekeeping),
        ("audit", &file.audit),
        ("jwt", &file.jwt),
        ("availability", &file.availability),
        ("standby", &file.standby),
        ("quorum", &file.quorum),
    ];
    for (section, name, value) in sections
        .iter()
        .flat_map(|(section, keys)| keys.iter().map(move |(name, value)| (section, name, value)))
    {
        let key = format!("{section}.{name}");
        let text = match value {
            toml::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let Some(field) = config.field(&key) else {
            return Err(ConfigError::Parse(format!(
                "unknown field `{name}` in [{section}]"
            )));
        };
        field.set(&key, &text)?;
        let key = KEYS
            .iter()
            .find(|k| **k == key)
            .expect("every field is a key");
        sources.insert(key, Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.virtual_graphs {
        set_memory(
            &mut config.memory.virtual_graphs,
            "memory.virtual",
            v,
            shares,
        );
        sources.insert("memory.virtual", Source::File(path.to_path_buf()));
    }
    if let Some(v) = file.memory.total {
        set_memory(&mut config.memory.total, "memory.total", v, shares);
        sources.insert("memory.total", Source::File(path.to_path_buf()));
    }

    Ok(())
}

fn apply_env(
    env: &BTreeMap<String, String>,
    config: &mut Config,
    sources: &mut BTreeMap<&'static str, Source>,
    shares: &mut Shares,
) -> Result<(), ConfigError> {
    let var = env_var_name("server.listen");
    if let Some(v) = env.get(&var) {
        config.server.listen = v.clone();
        sources.insert("server.listen", Source::Env(var));
    }

    let var = env_var_name("server.data_dir");
    if let Some(v) = env.get(&var) {
        config.server.data_dir = PathBuf::from(v);
        sources.insert("server.data_dir", Source::Env(var));
    }

    let var = env_var_name("server.metrics_listen");
    if let Some(v) = env.get(&var) {
        config.server.metrics_listen = v.clone();
        sources.insert("server.metrics_listen", Source::Env(var));
    }
    let var = env_var_name("server.default_database");
    if let Some(v) = env.get(&var) {
        config.server.default_database = v.clone();
        sources.insert("server.default_database", Source::Env(var));
    }

    let var = env_var_name("server.max_query_text");
    if let Some(v) = env.get(&var) {
        config.server.max_query_text = parse_byte_size(v, "server.max_query_text")?;
        sources.insert("server.max_query_text", Source::Env(var));
    }

    let var = env_var_name("server.max_message");
    if let Some(v) = env.get(&var) {
        config.server.max_message = parse_byte_size(v, "server.max_message")?;
        sources.insert("server.max_message", Source::Env(var));
    }

    let var = env_var_name("server.query_timeout_ms");
    let io_var = env_var_name("server.io_timeout_ms");
    if let Some(v) = env.get(&io_var) {
        config.server.io_timeout_ms =
            v.parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.io_timeout_ms".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.io_timeout_ms", Source::Env(io_var));
    }
    let grace_var = env_var_name("server.shutdown_grace_ms");
    if let Some(v) = env.get(&grace_var) {
        config.server.shutdown_grace_ms =
            v.parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.shutdown_grace_ms".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.shutdown_grace_ms", Source::Env(grace_var));
    }
    let decoded_var = env_var_name("server.max_decoded_message");
    if let Some(v) = env.get(&decoded_var) {
        config.server.max_decoded_message = parse_byte_size(v, "server.max_decoded_message")?;
        sources.insert("server.max_decoded_message", Source::Env(decoded_var));
    }
    if let Some(value) = env.get(&var) {
        config.server.query_timeout_ms =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.query_timeout_ms".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.query_timeout_ms", Source::Env(var));
    }

    let var = env_var_name("server.auth_file");
    if let Some(value) = env.get(&var) {
        config.server.auth_file = Some(auth_file_path(PathBuf::from(value))?);
        sources.insert("server.auth_file", Source::Env(var));
    }
    let var = env_var_name("server.tls_cert_file");
    if let Some(value) = env.get(&var) {
        config.server.tls_cert_file = Some(nonblank_path("server.tls_cert_file", value.into())?);
        sources.insert("server.tls_cert_file", Source::Env(var));
    }
    let var = env_var_name("server.tls_key_file");
    if let Some(value) = env.get(&var) {
        config.server.tls_key_file = Some(nonblank_path("server.tls_key_file", value.into())?);
        sources.insert("server.tls_key_file", Source::Env(var));
    }

    let var = env_var_name("server.checkpoint_dir");
    if let Some(value) = env.get(&var) {
        config.server.checkpoint_dir = Some(nonblank_path(
            "server.checkpoint_dir",
            PathBuf::from(value),
        )?);
        sources.insert("server.checkpoint_dir", Source::Env(var));
    }

    let var = env_var_name("server.virtual_duckdb_memory_mib");
    if let Some(value) = env.get(&var) {
        config.server.virtual_duckdb_memory_mib =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_duckdb_memory_mib".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_duckdb_memory_mib", Source::Env(var));
    }
    let var = env_var_name("server.virtual_duckdb_spill_mib");
    if let Some(value) = env.get(&var) {
        config.server.virtual_duckdb_spill_mib =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_duckdb_spill_mib".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_duckdb_spill_mib", Source::Env(var));
    }
    let var = env_var_name("server.max_connections");
    if let Some(value) = env.get(&var) {
        config.server.max_connections =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.max_connections".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.max_connections", Source::Env(var));
    }
    let var = env_var_name("server.max_connections_per_peer");
    if let Some(value) = env.get(&var) {
        config.server.max_connections_per_peer =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.max_connections_per_peer".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.max_connections_per_peer", Source::Env(var));
    }
    let var = env_var_name("server.proxy_protocol_from");
    if let Some(value) = env.get(&var) {
        let parts = value
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty());
        config.server.proxy_protocol_from = networks(parts)?;
        sources.insert("server.proxy_protocol_from", Source::Env(var));
    }
    let var = env_var_name("server.admission_wait_ms");
    if let Some(value) = env.get(&var) {
        config.server.admission_wait_ms =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.admission_wait_ms".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.admission_wait_ms", Source::Env(var));
    }
    let var = env_var_name("server.query_spill_mib");
    if let Some(value) = env.get(&var) {
        config.server.query_spill_mib =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.query_spill_mib".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.query_spill_mib", Source::Env(var));
    }
    let var = env_var_name("server.virtual_warehouse_max_rows");
    if let Some(value) = env.get(&var) {
        config.server.virtual_warehouse_max_rows =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_warehouse_max_rows".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_warehouse_max_rows", Source::Env(var));
    }
    let var = env_var_name("server.virtual_warehouse_pool_idle_secs");
    if let Some(value) = env.get(&var) {
        config.server.virtual_warehouse_pool_idle_secs =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_warehouse_pool_idle_secs".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_warehouse_pool_idle_secs", Source::Env(var));
    }
    let var = env_var_name("server.virtual_warehouse_pool_size");
    if let Some(value) = env.get(&var) {
        config.server.virtual_warehouse_pool_size =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_warehouse_pool_size".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_warehouse_pool_size", Source::Env(var));
    }
    let var = env_var_name("server.virtual_duckdb_threads");
    if let Some(value) = env.get(&var) {
        config.server.virtual_duckdb_threads =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.virtual_duckdb_threads".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.virtual_duckdb_threads", Source::Env(var));
    }
    let var = env_var_name("server.fulltext_build_threads");
    if let Some(value) = env.get(&var) {
        config.server.fulltext_build_threads =
            value
                .parse()
                .map_err(|error: std::num::ParseIntError| ConfigError::BadValue {
                    key: "server.fulltext_build_threads".into(),
                    message: error.to_string(),
                })?;
        sources.insert("server.fulltext_build_threads", Source::Env(var));
    }
    let var = env_var_name("server.virtual_duckdb_extension_dir");
    if let Some(value) = env.get(&var) {
        config.server.virtual_duckdb_extension_dir = Some(nonblank_path(
            "server.virtual_duckdb_extension_dir",
            PathBuf::from(value),
        )?);
        sources.insert("server.virtual_duckdb_extension_dir", Source::Env(var));
    }

    let var = env_var_name("server.relationship_indexes");
    if let Some(value) = env.get(&var) {
        config.server.relationship_indexes = value.parse().map_err(|_| ConfigError::BadValue {
            key: "server.relationship_indexes".into(),
            message: "must be true or false".into(),
        })?;
        sources.insert("server.relationship_indexes", Source::Env(var));
    }

    let var = env_var_name("server.request_ledger");
    if let Some(value) = env.get(&var) {
        config.server.request_ledger = value.parse().map_err(|_| ConfigError::BadValue {
            key: "server.request_ledger".into(),
            message: "must be true or false".into(),
        })?;
        sources.insert("server.request_ledger", Source::Env(var));
    }

    let var = env_var_name("memory.cache");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.cache,
            "memory.cache",
            parse_amount(v, "memory.cache")?,
            shares,
        );
        sources.insert("memory.cache", Source::Env(var));
    }

    let var = env_var_name("memory.memtables");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.memtables,
            "memory.memtables",
            parse_amount(v, "memory.memtables")?,
            shares,
        );
        sources.insert("memory.memtables", Source::Env(var));
    }

    let var = env_var_name("memory.query");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.query,
            "memory.query",
            parse_amount(v, "memory.query")?,
            shares,
        );
        sources.insert("memory.query", Source::Env(var));
    }

    let var = env_var_name("memory.ingress");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.ingress,
            "memory.ingress",
            parse_amount(v, "memory.ingress")?,
            shares,
        );
        sources.insert("memory.ingress", Source::Env(var));
    }

    let var = env_var_name("memory.limit");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.limit,
            "memory.limit",
            parse_amount(v, "memory.limit")?,
            shares,
        );
        sources.insert("memory.limit", Source::Env(var));
    }
    for key in KEYS {
        let var = env_var_name(key);
        if let (Some(v), Some(field)) = (env.get(&var), config.field(key)) {
            field.set(key, v)?;
            sources.insert(key, Source::Env(var));
        }
    }

    let var = env_var_name("memory.virtual");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.virtual_graphs,
            "memory.virtual",
            parse_amount(v, "memory.virtual")?,
            shares,
        );
        sources.insert("memory.virtual", Source::Env(var));
    }
    let var = env_var_name("memory.total");
    if let Some(v) = env.get(&var) {
        set_memory(
            &mut config.memory.total,
            "memory.total",
            parse_amount(v, "memory.total")?,
            shares,
        );
        sources.insert("memory.total", Source::Env(var));
    }

    Ok(())
}

/// The file of a mode is no lower or higher than the other sources: where both say something,
/// they say the same.
fn apply_mode_file(
    mode: Mode,
    path: &Path,
    config: &mut Config,
    sources: &mut BTreeMap<&'static str, Source>,
) -> Result<(), ConfigError> {
    for (key, text) in availability::read_file(mode, path).map_err(ConfigError::Invalid)? {
        let mut file = config.clone();
        let field = file.field(key).expect("every setting of a mode is a key");
        field.set(key, &text)?;
        match &sources[key] {
            Source::Default => {
                *config = file;
                sources.insert(key, Source::File(path.to_path_buf()));
            }
            other => {
                let (set, wanted) = (value_text(config, key), value_text(&file, key));
                if set != wanted {
                    return Err(ConfigError::Invalid(format!(
                        "{key} is {set} in {} and {wanted} in {}: keep one of them",
                        source_text(other),
                        source_text(&Source::File(path.to_path_buf()))
                    )));
                }
            }
        }
    }
    Ok(())
}

/// A setting of a mode that is not on is a mistake: the server would run without it.
fn validate_mode(
    config: &Config,
    sources: &BTreeMap<&'static str, Source>,
) -> Result<(), ConfigError> {
    let mode = config.availability.mode;
    for key in KEYS {
        if needs_mode(key, mode) == Some(false) && sources[key] != Source::Default {
            let wanted = match key.split_once('.') {
                Some(("availability", _)) => "standby or quorum",
                Some((section, _)) => section,
                None => "",
            };
            return Err(ConfigError::Invalid(format!(
                "{key} ({}) needs availability.mode = {wanted}, and the mode is {mode}: set \
                 BRAINWIRE_AVAILABILITY_MODE, or remove the setting",
                source_text(&sources[key])
            )));
        }
    }
    match mode {
        Mode::Off => Ok(()),
        Mode::Standby => crate::standby::StandbyConfig::of(config).map(drop),
        Mode::Quorum => crate::cluster::ClusterConfig::of(config).map(drop),
    }
    .map_err(ConfigError::Invalid)
}

fn auth_file_path(path: PathBuf) -> Result<PathBuf, ConfigError> {
    if path.to_string_lossy().trim().is_empty() {
        return Err(ConfigError::BadValue {
            key: "server.auth_file".into(),
            message: "must be a nonblank path; omit the setting for local development mode".into(),
        });
    }
    Ok(path)
}

fn nonblank_path(key: &str, path: PathBuf) -> Result<PathBuf, ConfigError> {
    if path.to_string_lossy().trim().is_empty() {
        return Err(ConfigError::BadValue {
            key: key.into(),
            message: "must be a nonblank path; omit the setting to disable it".into(),
        });
    }
    Ok(path)
}

fn parse_byte_size(value: &str, key: &str) -> Result<ByteSize, ConfigError> {
    value
        .parse::<ByteSize>()
        .map_err(|e| ConfigError::BadValue {
            key: key.to_string(),
            message: e.to_string(),
        })
}

fn validate(config: &Config) -> Result<(), ConfigError> {
    if config.audit.max_size.0 < 1 << 20 || config.audit.keep > 1000 {
        return Err(ConfigError::Invalid(
            "audit.max_size must be at least 1 MiB and audit.keep at most 1000".into(),
        ));
    }
    if config.audit.slow_ms > 0 && config.audit.file.is_none() {
        return Err(ConfigError::Invalid(
            "audit.slow_ms needs audit.file, the file slow statements are written to".into(),
        ));
    }
    let jwt = &config.jwt;
    let set = [&jwt.issuer, &jwt.audience].map(|text| !text.trim().is_empty());
    if set != [jwt.jwks_file.is_some(); 2] {
        return Err(ConfigError::Invalid(
            "jwt.jwks_file, jwt.issuer and jwt.audience must be configured together".into(),
        ));
    }
    if jwt.jwks_file.is_some() && (config.server.auth_file.is_none() || jwt.claim.is_empty()) {
        return Err(ConfigError::Invalid(
            "jwt.jwks_file needs server.auth_file, the policy that says what each login may do, and a jwt.claim".into(),
        ));
    }
    if config.housekeeping.interval_secs == 0 || config.housekeeping.rocksdb_log_keep == 0 {
        return Err(ConfigError::Invalid(
            "housekeeping.interval_secs and housekeeping.rocksdb_log_keep must be positive (turn housekeeping off with housekeeping.enabled = false)".into(),
        ));
    }
    if config.housekeeping.compact_tombstone_percent > 100 {
        return Err(ConfigError::Invalid(
            "housekeeping.compact_tombstone_percent must be between 0 and 100".into(),
        ));
    }
    if config.server.tls_cert_file.is_some() != config.server.tls_key_file.is_some() {
        return Err(ConfigError::Invalid(
            "server.tls_cert_file and server.tls_key_file must be configured together".into(),
        ));
    }
    if config.server.request_ledger
        && (config.server.auth_file.is_none() || config.server.checkpoint_dir.is_some())
    {
        return Err(ConfigError::Invalid("experimental server.request_ledger requires authentication and disables online checkpoints; use a new, dedicated data directory".into()));
    }
    if config.memory.ingress.0 == 0 || usize::try_from(config.memory.ingress.0).is_err() {
        return Err(ConfigError::Invalid(
            "memory.ingress must be positive and fit platform address size".into(),
        ));
    }
    if !(1..=3_600_000).contains(&config.server.io_timeout_ms) {
        return Err(ConfigError::Invalid(
            "server.io_timeout_ms must be between 1 and 3600000".into(),
        ));
    }
    if config.server.max_query_text.0 == 0 {
        return Err(ConfigError::Invalid(
            "server.max_query_text must be positive".into(),
        ));
    }
    if config.server.max_decoded_message.0 == 0 {
        return Err(ConfigError::Invalid(
            "server.max_decoded_message must be positive".into(),
        ));
    }
    if !(1..=3_600_000).contains(&config.server.query_timeout_ms) {
        return Err(ConfigError::Invalid(
            "server.query_timeout_ms must be between 1 and 3600000".into(),
        ));
    }
    if !(1..=10_000).contains(&config.server.max_connections) {
        return Err(ConfigError::Invalid(
            "server.max_connections must be between 1 and 10000".into(),
        ));
    }
    if config.server.admission_wait_ms > 3_600_000 {
        return Err(ConfigError::Invalid(
            "server.admission_wait_ms must be at most 3600000".into(),
        ));
    }
    if config.server.virtual_duckdb_memory_mib == 0 {
        return Err(ConfigError::Invalid(
            "server.virtual_duckdb_memory_mib must be positive".into(),
        ));
    }
    if config.server.virtual_duckdb_threads > 256 {
        return Err(ConfigError::Invalid(
            "server.virtual_duckdb_threads must be at most 256 (0 picks a default)".into(),
        ));
    }
    if usize::from(config.server.fulltext_build_threads) > MAX_FULLTEXT_BUILD_THREADS {
        return Err(ConfigError::Invalid(format!(
            "server.fulltext_build_threads must be at most {MAX_FULLTEXT_BUILD_THREADS} (0 picks a default)"
        )));
    }
    if config.server.shutdown_grace_ms > 3_600_000 {
        return Err(ConfigError::Invalid(
            "server.shutdown_grace_ms must be between 0 and 3600000".into(),
        ));
    }
    if let Some(root) = &config.server.checkpoint_dir {
        // Lexical guard: a checkpoint under data_dir would reopen as a named graph. One name is
        // free inside it, which no graph can have: on the graphs' own volume a checkpoint is hard
        // links, and a container needs one volume.
        let inside = root.starts_with(&config.server.data_dir)
            && *root != config.server.data_dir.join(".checkpoints");
        if inside || config.server.data_dir.starts_with(root) {
            return Err(ConfigError::Invalid(
                "server.checkpoint_dir must be .checkpoints in server.data_dir, or outside it and not contain it"
                    .into(),
            ));
        }
    }
    if config.memory.query.0 == 0 {
        return Err(ConfigError::Invalid("memory.query must be positive".into()));
    }
    if config.memory.virtual_graphs.0 != 0 && config.memory.virtual_graphs.0 < 64 << 20 {
        return Err(ConfigError::Invalid(
            "memory.virtual must be 0 (no shared total) or at least 64 MiB".into(),
        ));
    }
    if !crate::databases::valid_name(&config.server.default_database) {
        return Err(ConfigError::Invalid(format!(
            "server.default_database must use 1..128 ASCII letters, digits, hyphens or underscores, got {:?}",
            config.server.default_database
        )));
    }
    if config.memory.memtables.0 >= config.memory.cache.0 {
        return Err(ConfigError::Invalid(format!(
            "memory.memtables ({}) must be smaller than memory.cache ({}); the memtables are charged inside the cache",
            config.memory.memtables, config.memory.cache
        )));
    }

    if config.memory.cache.0 < MIN_CACHE_BYTES {
        return Err(ConfigError::Invalid(format!(
            "memory.cache must be at least {}, got {}",
            ByteSize(MIN_CACHE_BYTES),
            config.memory.cache
        )));
    }

    if config.server.listen.parse::<SocketAddr>().is_err() {
        return Err(ConfigError::Invalid(format!(
            "server.listen must be a socket address (host:port), got {:?}",
            config.server.listen
        )));
    }

    Ok(())
}

/// A commented TOML file with every key at its default, but for those of a mode that is off
/// (docs/availability.md). `load` reads this
/// back to exactly `Config::default()` (see the round-trip test below).
pub fn default_file() -> String {
    let d = Config::default();
    format!(
        "# Brainwire configuration.\n\
         # Every value below can be overridden by an environment variable\n\
         # named BRAINWIRE_<SECTION>_<KEY>, uppercase, e.g. BRAINWIRE_MEMORY_CACHE.\n\
         \n\
         [server]\n\
         # Address the Bolt server listens on.\n\
         listen = \"{listen}\"\n\
         # Where a monitor reads GET /metrics (Prometheus). It has no login: private network only.\n\
         # metrics_listen = \"127.0.0.1:2004\"\n\
         # Directory holding one subdirectory per database.\n\
         data_dir = \"{data_dir}\"\n\
         # Database used when a driver does not name one in BEGIN or RUN.\n\
         default_database = \"{default_database}\"\n\
         # Largest Bolt message accepted from a client.\n\
         max_message = \"{max_message}\"\n\
         # The longest query text; values sent as parameters do not count.\n\
         # max_query_text = \"16MiB\"\n\
         # Requested owned PackStream allocations per message, before query execution (not RSS).\n\
         max_decoded_message = \"{max_decoded_message}\"\n\
         # Complete authenticated request/response IO budget; query execution is separate.\n\
         io_timeout_ms = {io_timeout_ms}\n\
         \n\
         # Cooperative per-RUN deadline; storage calls and commit can overrun.\n\
         query_timeout_ms = {query_timeout_ms}\n\
         # Connections open at the same time; one more is told to try again.\n\
         max_connections = {max_connections}\n\
         # Connections one client address may have; 0 is no limit. Behind a proxy it needs the next one.\n\
         max_connections_per_peer = {max_connections_per_peer}\n\
         # Proxies that say who the client is (PROXY protocol v2). Every connection from them must.\n\
         # proxy_protocol_from = [\"10.0.4.0/24\"]\n\
         \n\
         # Longest a RUN waits for memory other queries hold before it is refused, within\n\
         # its deadline (0 refuses at once).\n\
         admission_wait_ms = {admission_wait_ms}\n\
         \n\
         # SIGTERM/SIGINT drain: idle sessions close at once; open transactions\n\
         # and result streams get this long before the process exits.\n\
         shutdown_grace_ms = {shutdown_grace_ms}\n\
         \n\
         # Optional protected Bolt policy; omit for local development mode.\n\
         # auth_file = \"/run/secrets/brainwire-policy.json\"\n\
         # Optional TLS-only Bolt listener; configure both PEM files together.\n\
         # tls_cert_file = \"/run/secrets/brainwire-chain.pem\"\n\
         # tls_key_file = \"/run/secrets/brainwire-key.pem\"\n\
         \n\
         # Optional root for online admin `CALL db.checkpoint(name)`; must be\n\
         # .checkpoints in data_dir, or outside it. Omit to disable online checkpoints.\n\
         # checkpoint_dir = \"/backups\"\n\
         \n\
         # Experimental request outcome ledger: new stores only, authentication required.\n\
         # Checkpoints, restore/fork and automatic replay are not qualified.\n\
         # request_ledger = false\n\
         # relationship_indexes = false\n\
         \n\
         # Virtual graphs (builds with the virtual-duckdb feature): DuckDB memory in MiB,\n\
         # disk it may spill to in MiB (0 is off), threads per graph (0 is half the cores,\n\
         # at most 8), and the directory the DuckLake extension loads from. The\n\
         # extension is never downloaded at runtime.\n\
         # virtual_duckdb_memory_mib = 1024\n\
         # virtual_duckdb_spill_mib = 4096\n\
         # virtual_duckdb_threads = 0\n\
         # Disk in MiB all stored graphs' large sorts, group-bys and DISTINCT may spill to\n\
         # under data_dir/.spill/query when it outgrows memory.query (0 refuses them).\n\
         # query_spill_mib = 16384\n\
         # Most rows one scan of a Redshift or Databricks table may fetch.\n\
         # virtual_warehouse_max_rows = 1000000\n\
         # Redshift connections are pooled between transactions: seconds an unused one\n\
         # stays open, and how many idle ones are kept (0 turns the pool off).\n\
         # virtual_warehouse_pool_idle_secs = 60\n\
         # virtual_warehouse_pool_size = 8\n\
         # virtual_duckdb_extension_dir = \"/opt/duckdb-extensions\"\n\
         \n\
         # Threads an online full-text index build analyzes on; 0 is half the\n\
         # cores, at most 4.\n\
         # fulltext_build_threads = 0\n\
         \n\
         [memory]\n\
         # Leave these unset for detected host/container defaults. Commented values are legacy examples, not detected defaults.\n\
         # Each may also be a percentage of `total`, else of the detected memory: \"40%\".\n\
         # RocksDB block cache. The memtables below are charged inside it.\n\
         # cache = \"{cache}\"\n\
         # Total memtable budget across all open databases, charged inside `cache`.\n\
         # memtables = \"{memtables}\"\n\
         # Shared server query reservation pool and per-RUN guard (not process RSS).\n\
         # query = \"{query}\"\n\
         # Shared Bolt assembled input and decoded storage (not process RSS).\n\
         # ingress = \"{ingress}\"\n\
         # Sampled RSS admission threshold, not a hard ceiling; 0 disables. Default 90% of detected memory.\n\
         # limit = \"{limit}\"\n\
         # DuckDB memory all virtual graphs share (virtual-duckdb builds); 0, the default, is no shared total.\n\
         # virtual = \"{virtual_graphs}\"\n\
         # One ceiling for the whole process; 0, the default, is unset. When set, every budget\n\
         # above left unset is a share of it (cache 1/4, query 1/8, ingress 1/8, virtual 1/4,\n\
         # limit 9/10) and explicit ones must fit in it. See docs/durability.md, Memory.\n\
         # total = \"{total}\"\n\
         \n\
         [housekeeping]\n\
         # Background routines that keep the data directory clean (docs/guides/housekeeping.md).\n\
         # enabled = true\n\
         # Seconds between runs: idle memtable flush, compaction, info logs, virtual graph files.\n\
         # interval_secs = 300\n\
         # Compact a family of an idle database with this many level-0 files, or whose\n\
         # deletions are this percent of its entries; 0 turns either off.\n\
         # compact_l0_files = 8\n\
         # compact_tombstone_percent = 30\n\
         # Seconds between full scans for orphans and empty schema declarations; 0 is off.\n\
         # scan_interval_secs = 21600\n\
         # orphan_repair = true\n\
         # Drop labels and relationship types that stayed empty for the grace period.\n\
         # schema_prune = false\n\
         # schema_prune_grace_secs = 86400\n\
         # RocksDB info logs kept per database, and the size one rotates at.\n\
         # rocksdb_log_keep = 10\n\
         # rocksdb_log_max_size = \"16MiB\"\n\
         # Online bulk load sessions: abort one unused this long; wait this long for running\n\
         # queries before publishing.\n\
         # bulk_session_idle_secs = 900\n\
         # bulk_publish_drain_timeout_secs = 60\n\
         \n\
         [audit]\n\
         # Who did what, and slow statements, as JSON lines (docs/audit-log.md). Unset is no log.\n\
         # file = \"/var/log/brainwire/audit.log\"\n\
         # off (slow statements only), admin (logins, refusals, schema, permissions), write, all.\n\
         # level = \"write\"\n\
         # Log every statement that takes this long, whatever the level; 0 is off.\n\
         # slow_ms = 0\n\
         # Also log the text of reads and writes, with the values written in it.\n\
         # statement_text = false\n\
         # The size a file is rotated at, and how many rotated files are kept.\n\
         # max_size = \"64MiB\"\n\
         # keep = 9\n\
         \n\
         [jwt]\n\
         # Login with signed tokens of an identity provider (docs/token-login.md): its public\n\
         # keys in a local file, and what a token must say. The first three go together.\n\
         # jwks_file = \"/run/secrets/jwks.json\"\n\
         # issuer = \"https://idp.example.com/\"\n\
         # audience = \"brainwire\"\n\
         # The claim compared with the `jwt_subject` of each principal of the policy.\n\
         # claim = \"sub\"\n",
        listen = d.server.listen,
        data_dir = d.server.data_dir.display(),
        default_database = d.server.default_database,
        max_message = d.server.max_message,
        max_decoded_message = d.server.max_decoded_message,
        io_timeout_ms = d.server.io_timeout_ms,
        query_timeout_ms = d.server.query_timeout_ms,
        max_connections = d.server.max_connections,
        max_connections_per_peer = d.server.max_connections_per_peer,
        admission_wait_ms = d.server.admission_wait_ms,
        shutdown_grace_ms = d.server.shutdown_grace_ms,
        cache = d.memory.cache,
        memtables = d.memory.memtables,
        query = d.memory.query,
        ingress = d.memory.ingress,
        limit = d.memory.limit,
        virtual_graphs = d.memory.virtual_graphs,
        total = d.memory.total,
    )
}

/// One `(key, value, source)` row per entry in `KEYS` that this server uses, in that order —
/// `config show`'s only source of what to print; `main.rs` just formats
/// these rows (fix round 1: this replaces a second, hand-copied key list and
/// a `loaded.sources[key]` index in `main.rs`, either of which panicked if it
/// ever drifted from this module's own `KEYS`/field set).
///
/// Never panics: a key in `KEYS` with no matching entry in `loaded.sources`
/// (which `load` always populates from this same `KEYS`, so this should not
/// happen) reads as `"default"` rather than indexing the map; a key with no
/// matching arm in the value lookup (same non-happening case) reads as an
/// empty value rather than hitting an `unreachable!()`.
pub fn describe(loaded: &Loaded) -> Vec<(&'static str, String, String)> {
    let mode = loaded.config.availability.mode;
    KEYS.iter()
        .map(|&key| {
            let source = loaded.sources.get(key).cloned().unwrap_or(Source::Default);
            (key, source)
        })
        // A server with no mode set shows nothing of them.
        .filter(|(key, source)| match needs_mode(key, mode) {
            Some(used) => used,
            None => *key != "availability.mode" || *source != Source::Default,
        })
        .map(|(key, source)| (key, value_text(&loaded.config, key), source_text(&source)))
        .collect()
}

/// Comparison of configured budgets, not live allocations or workload headroom.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryBudgetComparison {
    UnknownCapacity,
    WithinDetectedCapacity,
    ExceedsDetectedCapacity,
    SumOverflow,
}

impl MemoryBudgetComparison {
    fn as_str(self) -> &'static str {
        match self {
            Self::UnknownCapacity => "unknown",
            Self::WithinDetectedCapacity => "within_detected_capacity",
            Self::ExceedsDetectedCapacity => "exceeds_detected_capacity",
            Self::SumOverflow => "sum_overflow",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryBudgetDiagnostic {
    pub configured_budget_bytes: Option<u64>,
    pub detected_capacity_bytes: Option<u64>,
    pub detected_capacity_kind: Option<&'static str>,
    pub detected_capacity_source: Option<String>,
    pub comparison: MemoryBudgetComparison,
}

pub fn memory_budget_diagnostic(loaded: &Loaded) -> MemoryBudgetDiagnostic {
    let memory = &loaded.config.memory;
    // RocksDB's write buffer manager charges memtables inside the cache.
    let configured_budget_bytes = memory
        .cache
        .0
        .checked_add(memory.query.0)
        .and_then(|sum| sum.checked_add(memory.ingress.0))
        // Virtual graphs' DuckDB memory, in builds that serve them.
        .and_then(|sum| {
            sum.checked_add(if cfg!(feature = "virtual-duckdb-engine") {
                memory.virtual_graphs.0
            } else {
                0
            })
        });
    let detected_capacity_bytes = loaded.detected_memory.as_ref().map(|limit| limit.bytes);
    let comparison = match (configured_budget_bytes, detected_capacity_bytes) {
        (None, _) => MemoryBudgetComparison::SumOverflow,
        (Some(_), None) => MemoryBudgetComparison::UnknownCapacity,
        (Some(total), Some(limit)) if total > limit => {
            MemoryBudgetComparison::ExceedsDetectedCapacity
        }
        (Some(_), Some(_)) => MemoryBudgetComparison::WithinDetectedCapacity,
    };
    MemoryBudgetDiagnostic {
        configured_budget_bytes,
        detected_capacity_bytes,
        detected_capacity_kind: loaded
            .detected_memory
            .as_ref()
            .map(|limit| limit.kind.as_str()),
        detected_capacity_source: loaded
            .detected_memory
            .as_ref()
            .map(|limit| limit.source.clone()),
        comparison,
    }
}

pub fn memory_budget_summary(loaded: &Loaded) -> String {
    let diagnostic = memory_budget_diagnostic(loaded);
    let total = diagnostic
        .configured_budget_bytes
        .map_or_else(|| "overflow".into(), |v| v.to_string());
    let capacity = diagnostic
        .detected_capacity_bytes
        .map_or_else(|| "unknown".into(), |v| v.to_string());
    format!(
        "memory budget summary: configured_budget_bytes={total} detected_capacity_bytes={capacity} capacity_kind={} capacity_source={:?} comparison={} (cache + query + ingress{}; memtables included in cache; not RSS or free memory; workload headroom unverified)",
        diagnostic.detected_capacity_kind.unwrap_or("unknown"),
        diagnostic.detected_capacity_source.as_deref().unwrap_or("unknown"),
        diagnostic.comparison.as_str(),
        if cfg!(feature = "virtual-duckdb-engine") { " + virtual" } else { "" },
    )
}

/// The smallest container that passed the mixed load of docs/memory-defaults.md ("How much
/// memory"): 1 million nodes, 32 clients, no light query refused.
const MEASURED_MINIMUM: u64 = 512 << 20;

/// Advisory: a small server works, but heavy queries and many clients wait for a long time.
pub fn small_memory_warning(loaded: &Loaded) -> Option<String> {
    let limit = loaded.detected_memory.as_ref()?.bytes;
    (limit < MEASURED_MINIMUM).then(|| {
        format!(
            "warning: {} MiB of memory is below the smallest size measured \
             ({} MiB); queries will wait longer and heavy ones may be refused: see \
             docs/memory-defaults.md",
            limit >> 20,
            MEASURED_MINIMUM >> 20
        )
    })
}

/// Advisory only: do not prevent offline inspection and recovery.
pub fn memory_overcommit_warning(loaded: &Loaded) -> Option<String> {
    let diagnostic = memory_budget_diagnostic(loaded);
    if matches!(
        diagnostic.comparison,
        MemoryBudgetComparison::ExceedsDetectedCapacity | MemoryBudgetComparison::SumOverflow
    ) {
        Some(memory_budget_summary(loaded))
    } else {
        None
    }
}

fn value_text(config: &Config, key: &str) -> String {
    match key {
        "server.listen" => config.server.listen.clone(),
        "server.data_dir" => config.server.data_dir.display().to_string(),
        "server.metrics_listen" => config.server.metrics_listen.clone(),
        "server.default_database" => config.server.default_database.clone(),
        "server.max_message" => config.server.max_message.to_string(),
        "server.max_query_text" => config.server.max_query_text.to_string(),
        "server.max_decoded_message" => config.server.max_decoded_message.to_string(),
        "server.io_timeout_ms" => config.server.io_timeout_ms.to_string(),
        "server.query_timeout_ms" => config.server.query_timeout_ms.to_string(),
        "server.max_connections" => config.server.max_connections.to_string(),
        "server.max_connections_per_peer" => config.server.max_connections_per_peer.to_string(),
        "server.proxy_protocol_from" => {
            let networks = config.server.proxy_protocol_from.iter();
            networks
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        }
        "server.admission_wait_ms" => config.server.admission_wait_ms.to_string(),
        "server.shutdown_grace_ms" => config.server.shutdown_grace_ms.to_string(),
        "server.request_ledger" => config.server.request_ledger.to_string(),
        "server.relationship_indexes" => config.server.relationship_indexes.to_string(),
        "server.auth_file" => config
            .server
            .auth_file
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "<unset>".into()),
        "server.tls_cert_file" => config
            .server
            .tls_cert_file
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "<unset>".into()),
        "server.tls_key_file" => config
            .server
            .tls_key_file
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "<unset>".into()),
        "server.virtual_duckdb_memory_mib" => config.server.virtual_duckdb_memory_mib.to_string(),
        "server.virtual_duckdb_spill_mib" => config.server.virtual_duckdb_spill_mib.to_string(),
        "server.query_spill_mib" => config.server.query_spill_mib.to_string(),
        "server.virtual_warehouse_max_rows" => config.server.virtual_warehouse_max_rows.to_string(),
        "server.virtual_warehouse_pool_idle_secs" => {
            config.server.virtual_warehouse_pool_idle_secs.to_string()
        }
        "server.virtual_warehouse_pool_size" => {
            config.server.virtual_warehouse_pool_size.to_string()
        }
        "server.virtual_duckdb_threads" => config.server.virtual_duckdb_threads.to_string(),
        "server.fulltext_build_threads" => config.server.fulltext_build_threads.to_string(),
        "server.virtual_duckdb_extension_dir" => config
            .server
            .virtual_duckdb_extension_dir
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "<unset>".into()),
        "server.checkpoint_dir" => config
            .server
            .checkpoint_dir
            .as_ref()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "<unset>".into()),
        "memory.cache" => config.memory.cache.to_string(),
        "memory.memtables" => config.memory.memtables.to_string(),
        "memory.query" => config.memory.query.to_string(),
        "memory.ingress" => config.memory.ingress.to_string(),
        "memory.limit" => config.memory.limit.to_string(),
        "memory.virtual" => config.memory.virtual_graphs.to_string(),
        "memory.total" => config.memory.total.to_string(),
        key => config
            .clone()
            .field(key)
            .map(Field::text)
            .unwrap_or_default(),
    }
}

/// Keep PEM input bounded; allow secret mounts backed by symbolic links.
pub(crate) fn read_tls_pem(path: &Path) -> Result<Cursor<Vec<u8>>, &'static str> {
    const MAX_PEM_BYTES: usize = 1 << 20;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A named pipe must not stall startup before the type check.
        options.custom_flags(libc::O_NONBLOCK);
    }
    #[cfg(not(unix))]
    if !std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return Err("TLS PEM input must be a regular file");
    }
    let file = options.open(path).map_err(|_| "cannot open TLS PEM file")?;
    if !file.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return Err("TLS PEM input must be a regular file");
    }
    let mut input = Vec::new();
    file.take((MAX_PEM_BYTES + 1) as u64)
        .read_to_end(&mut input)
        .map_err(|_| "cannot read TLS PEM file")?;
    if input.len() > MAX_PEM_BYTES {
        return Err("TLS PEM input exceeds 1 MiB");
    }
    Ok(Cursor::new(input))
}

fn source_text(source: &Source) -> String {
    match source {
        Source::Default => "default".to_string(),
        Source::Detected(source) => format!("detected {source}"),
        Source::File(p) => format!("file {}", p.display()),
        Source::Env(v) => format!("env {v}"),
        Source::Total => "memory.total".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    // Existing parsing tests deliberately use fixed defaults, independent of the test host.
    fn load(path: Option<&Path>, env: &BTreeMap<String, String>) -> Result<Loaded, ConfigError> {
        load_with_limit(path, env, None)
    }

    fn limit(bytes: u64) -> Option<memory_defaults::MemoryLimit> {
        Some(memory_defaults::MemoryLimit {
            bytes,
            source: "cgroup /fixture/memory.max".into(),
            kind: memory_defaults::MemoryCapacityKind::Cgroup,
        })
    }

    #[test]
    fn memory_summary_counts_cache_query_ingress_once_and_reports_capacity() {
        let loaded = load_with_limit(None, &env(&[]), limit(1 << 30)).unwrap();
        let summary = memory_budget_summary(&loaded);
        assert!(
            summary.contains("configured_budget_bytes=671088640"),
            "{summary}"
        );
        assert!(
            summary.contains("detected_capacity_bytes=1073741824"),
            "{summary}"
        );
        assert!(summary.contains("within_detected_capacity"), "{summary}");
        assert!(summary.contains("capacity_kind=cgroup"), "{summary}");
        assert!(memory_overcommit_warning(&loaded).is_none());
        assert!(summary.contains("memtables included in cache"), "{summary}");
        assert!(summary.contains("not RSS or free memory"), "{summary}");
    }

    #[test]
    fn memory_summary_preserves_overrides_and_the_original_detection() {
        let loaded = load_with_limit(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_CACHE", "1GiB"),
                ("BRAINWIRE_MEMORY_QUERY", "1GiB"),
                ("BRAINWIRE_MEMORY_INGRESS", "1GiB"),
            ]),
            limit(1 << 30),
        )
        .unwrap();
        let summary = memory_budget_summary(&loaded);
        assert!(
            summary.contains("configured_budget_bytes=3221225472"),
            "{summary}"
        );
        assert!(
            summary.contains("detected_capacity_bytes=1073741824"),
            "{summary}"
        );
        assert!(summary.contains("exceeds_detected_capacity"), "{summary}");
        assert!(memory_overcommit_warning(&loaded).is_some());
        assert_eq!(loaded.config.memory.cache.0, 1 << 30);
        assert_eq!(
            loaded.sources["memory.cache"],
            Source::Env("BRAINWIRE_MEMORY_CACHE".into())
        );
    }

    #[test]
    fn a_name_that_is_not_a_setting_is_named_with_the_one_meant() {
        let names = [
            "BRAINWIRE_DATA_DIR",
            "BRAINWIRE_MEMORY_LISTEN",
            "BRAINWIRE_SERVER_DATADIR",
            // Settings, what Kubernetes adds for a service, and what other parts read.
            "BRAINWIRE_SERVER_DATA_DIR",
            "BRAINWIRE_MEMORY_CACHE",
            "BRAINWIRE_SERVICE_HOST",
            "BRAINWIRE_PORT_7687_TCP",
            "BRAINWIRE_SERVER_SERVICE_PORT_BOLT",
            "BRAINWIRE_SERVER_PORT",
            "BRAINWIRE_BOLT_AUTH_FILE",
            "PATH",
        ];
        assert_eq!(
            unknown_settings(names.into_iter()),
            [
                "BRAINWIRE_DATA_DIR is not a setting and is ignored; did you mean BRAINWIRE_SERVER_DATA_DIR?",
                "BRAINWIRE_MEMORY_LISTEN is not a setting and is ignored; did you mean BRAINWIRE_SERVER_LISTEN?",
                "BRAINWIRE_SERVER_DATADIR is not a setting and is ignored",
            ]
        );
    }

    #[test]
    fn memory_summary_reports_unknown_capacity_and_overflow_without_failure() {
        let mut loaded = load(None, &env(&[])).unwrap();
        let summary = memory_budget_summary(&loaded);
        assert!(
            summary.contains("detected_capacity_bytes=unknown"),
            "{summary}"
        );
        assert!(summary.contains("comparison=unknown"), "{summary}");
        assert!(memory_overcommit_warning(&loaded).is_none());
        loaded.config.memory.cache = ByteSize(u64::MAX);
        loaded.config.memory.query = ByteSize(1);
        assert!(memory_budget_summary(&loaded).contains("configured_budget_bytes=overflow"));
        assert!(memory_overcommit_warning(&loaded).is_some());
    }

    #[test]
    fn a_server_below_the_measured_memory_says_so() {
        let warning = |bytes| {
            let loaded = load_with_limit(None, &env(&[]), limit(bytes)).unwrap();
            small_memory_warning(&loaded)
        };
        assert!(warning(MEASURED_MINIMUM / 2).is_some());
        assert!(warning(MEASURED_MINIMUM).is_none());
        assert!(small_memory_warning(&load(None, &env(&[])).unwrap()).is_none());
    }

    #[test]
    fn memory_summary_handles_exact_capacity_host_kind_and_safe_log_source() {
        let mut loaded = load_with_limit(None, &env(&[]), limit(1 << 30)).unwrap();
        loaded.config.memory.cache = ByteSize(512 << 20);
        loaded.config.memory.query = ByteSize(256 << 20);
        loaded.config.memory.ingress = ByteSize(256 << 20);
        assert_eq!(
            memory_budget_diagnostic(&loaded).comparison,
            MemoryBudgetComparison::WithinDetectedCapacity
        );
        assert!(memory_overcommit_warning(&loaded).is_none());
        loaded.detected_memory.as_mut().unwrap().kind =
            memory_defaults::MemoryCapacityKind::HostPhysical;
        loaded.detected_memory.as_mut().unwrap().source = "host\nforged log".into();
        let summary = memory_budget_summary(&loaded);
        assert!(summary.contains("capacity_kind=host_physical"));
        assert!(!summary.contains('\n'));
        loaded.config.memory.query = ByteSize(u64::MAX);
        assert_eq!(
            memory_budget_diagnostic(&loaded).comparison,
            MemoryBudgetComparison::SumOverflow
        );
        assert!(memory_overcommit_warning(&loaded).is_some());
    }

    #[test]
    fn ingress_limit_is_shared_detected_overridable_and_visible() {
        for gib in [1, 2, 4, 16] {
            let loaded = load_with_limit(None, &env(&[]), limit(gib << 30)).unwrap();
            assert_eq!(loaded.config.memory.ingress.0, (gib << 27).min(512 << 20));
            assert!(describe(&loaded)
                .iter()
                .any(|(key, _, source)| *key == "memory.ingress"
                    && source.starts_with("detected cgroup")));
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[memory]\ningress='3MiB'\n").unwrap();
        let from_file = load_with_limit(Some(&path), &env(&[]), limit(1 << 30)).unwrap();
        assert_eq!(from_file.config.memory.ingress.0, 3 << 20);
        assert_eq!(
            from_file.sources["memory.ingress"],
            Source::File(path.clone())
        );
        let override_env = load_with_limit(
            Some(&path),
            &env(&[("BRAINWIRE_MEMORY_INGRESS", "4MiB")]),
            limit(1 << 30),
        )
        .unwrap();
        assert_eq!(override_env.config.memory.ingress.0, 4 << 20);
        assert_eq!(
            override_env.sources["memory.ingress"],
            Source::Env("BRAINWIRE_MEMORY_INGRESS".into())
        );
        assert!(load(None, &env(&[("BRAINWIRE_MEMORY_INGRESS", "0")])).is_err());
        assert!(default_file().contains("# ingress ="));
    }

    #[test]
    fn detected_defaults_size_shared_budgets_and_report_source() {
        for gib in [1, 2, 4, 16, 64] {
            let loaded = load_with_limit(None, &env(&[]), limit(gib << 30)).unwrap();
            assert_eq!(loaded.config.memory.cache.0, gib << 28);
            // Nothing the budgets add up to reaches the admission threshold (95% of 90%).
            let m = &loaded.config.memory;
            assert!(m.cache.0 + m.query.0 + m.ingress.0 <= (gib << 30) / 8 * 5);
            let host = memory_defaults::MemoryLimit {
                kind: memory_defaults::MemoryCapacityKind::HostPhysical,
                ..limit(gib << 30).unwrap()
            };
            let host = load_with_limit(None, &env(&[]), Some(host)).unwrap();
            assert_eq!(host.config.memory.cache.0, (gib << 28).min(LIGHT_CACHE));
            assert_eq!(host.config.memory.query.0, gib << 27);
            let total = env(&[("BRAINWIRE_MEMORY_TOTAL", &format!("{gib}GiB"))]);
            let total = load_with_limit(None, &total, limit(gib << 30)).unwrap();
            assert_eq!(total.config.memory.cache.0, gib << 28);
            assert_eq!(total.config.memory.query.0, gib << 27);
            assert_eq!(loaded.config.memory.query.0, gib << 28);
            assert_eq!(
                loaded.config.memory.memtables.0,
                (gib << 26).min(LIGHT_MEMTABLES)
            );
            assert_eq!(
                loaded.config.server.virtual_duckdb_memory_mib,
                (gib << 8).min(1024)
            );
            assert!(describe(&loaded)
                .iter()
                .filter(|(key, _, _)| key.starts_with("memory.")
                    && !["memory.virtual", "memory.total"].contains(key))
                .all(|(_, _, source)| source.starts_with("detected cgroup /fixture/memory.max")));
        }
    }

    /// One knob for the whole process: every budget is a share of `memory.total`, the RSS
    /// guard refuses new queries at 90% of it, and an explicit key still wins.
    #[test]
    fn a_memory_budget_may_be_a_percentage() {
        let load = |file: Option<&str>, vars: &[(&str, &str)], bytes: Option<u64>| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("brainwire.toml");
            std::fs::write(&path, file.unwrap_or_default()).unwrap();
            load_with_limit(file.map(|_| &*path), &env(vars), bytes.and_then(limit))
        };
        let mib = |size: ByteSize| size.0 >> 20;
        let three = Some(3 << 30);

        // Of the detected memory, in whole MiB; what is not set keeps its default.
        let got = load(
            None,
            &[
                ("BRAINWIRE_MEMORY_CACHE", "40%"),
                ("BRAINWIRE_MEMORY_QUERY", " 12.5 % "),
            ],
            three,
        )
        .unwrap();
        assert_eq!(mib(got.config.memory.cache), 1228);
        assert_eq!(mib(got.config.memory.query), 384);
        assert_eq!(mib(got.config.memory.ingress), 384);
        assert_eq!(
            got.sources["memory.cache"],
            Source::Env("BRAINWIRE_MEMORY_CACHE".into())
        );

        // Of memory.total when there is one, itself a percentage of the detected memory.
        let file = "[memory]\ntotal = \"50%\"\ncache = \"50%\"\nquery = 134217728\n";
        let got = load(Some(file), &[], Some(4 << 30)).unwrap();
        assert_eq!(mib(got.config.memory.total), 2048);
        assert_eq!(mib(got.config.memory.cache), 1024);
        assert_eq!(mib(got.config.memory.query), 128);
        // The environment wins over the file, whichever of the two is a percentage.
        let vars = [("BRAINWIRE_MEMORY_CACHE", "300MiB")];
        let got = load(Some(file), &vars, Some(4 << 30)).unwrap();
        assert_eq!(mib(got.config.memory.cache), 300);
        let vars = [("BRAINWIRE_MEMORY_QUERY", "10%")];
        let got = load(Some(file), &vars, Some(4 << 30)).unwrap();
        assert_eq!(mib(got.config.memory.query), 204);

        for (name, value, bytes, message) in [
            ("BRAINWIRE_MEMORY_CACHE", "0%", three, "invalid percentage"),
            (
                "BRAINWIRE_MEMORY_CACHE",
                "101%",
                three,
                "invalid percentage",
            ),
            (
                "BRAINWIRE_MEMORY_CACHE",
                "NaN%",
                three,
                "invalid percentage",
            ),
            ("BRAINWIRE_MEMORY_CACHE", "x%", three, "invalid percentage"),
            (
                "BRAINWIRE_MEMORY_CACHE",
                "40%",
                None,
                "no memory limit was detected",
            ),
            (
                "BRAINWIRE_MEMORY_TOTAL",
                "0.001%",
                three,
                "at least 256 MiB",
            ),
            // 70 + 25 + 12.5 is more than the 90% new queries are admitted under.
            (
                "BRAINWIRE_MEMORY_CACHE",
                "70%",
                three,
                "lower the percentages",
            ),
        ] {
            let error = load(None, &[(name, value)], bytes).unwrap_err().to_string();
            assert!(error.contains(message), "{value}: {error}");
        }
        let error = load(Some("[memory]\ncache = \"140%\"\n"), &[], three).unwrap_err();
        assert!(error.to_string().contains("invalid percentage"), "{error}");
    }

    #[test]
    fn a_memory_total_splits_into_every_budget_unless_one_is_set() {
        let loaded = load_with_limit(
            None,
            &env(&[("BRAINWIRE_MEMORY_TOTAL", "4GiB")]),
            limit(16 << 30),
        )
        .unwrap();
        let m = &loaded.config.memory;
        assert_eq!(m.total.0, 4 << 30);
        assert_eq!(m.cache.0, 1 << 30);
        assert_eq!(m.memtables.0, 256 << 20);
        assert_eq!(m.query.0, 512 << 20);
        assert_eq!(m.ingress.0, 512 << 20);
        assert_eq!(m.virtual_graphs.0, 1 << 30);
        assert_eq!(m.limit.0, (4 << 30) / 10 * 9);
        // Four graphs open at their full limit inside the shared virtual total.
        assert_eq!(loaded.config.server.virtual_duckdb_memory_mib, 256);
        let rows = describe(&loaded);
        for key in [
            "memory.cache",
            "memory.query",
            "memory.virtual",
            "memory.limit",
        ] {
            let (_, _, source) = rows.iter().find(|(k, _, _)| *k == key).unwrap();
            assert_eq!(source, "memory.total", "{key}");
        }
        let budget = memory_budget_diagnostic(&loaded)
            .configured_budget_bytes
            .unwrap();
        assert!(budget <= 4 << 30, "{budget}");
        // An explicit key wins; the rest still follow the total.
        let loaded = load(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_TOTAL", "4GiB"),
                ("BRAINWIRE_MEMORY_QUERY", "256MiB"),
            ]),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.query.0, 256 << 20);
        assert_eq!(loaded.config.memory.cache.0, 1 << 30);
        // Explicit budgets that fit beside the light cache only, not beside a quarter.
        let loaded = load(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_TOTAL", "32GiB"),
                ("BRAINWIRE_MEMORY_QUERY", "20GiB"),
            ]),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.cache.0, LIGHT_CACHE);
        // Explicit budgets past the total, or a total too small, are refused.
        for pairs in [
            &[
                ("BRAINWIRE_MEMORY_TOTAL", "4GiB"),
                ("BRAINWIRE_MEMORY_CACHE", "4GiB"),
            ][..],
            &[("BRAINWIRE_MEMORY_TOTAL", "128MiB")][..],
        ] {
            let e = load(None, &env(pairs)).unwrap_err().to_string();
            assert!(e.contains("memory.total"), "{e}");
        }
        // Unset: no change.
        assert_eq!(load(None, &env(&[])).unwrap().config.memory.total.0, 0);
    }

    #[test]
    fn detected_defaults_preserve_file_then_env_per_field() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        std::fs::write(&path, "[memory]\ncache='256MiB'\nquery='32MiB'\n").unwrap();
        let loaded = load_with_limit(
            Some(&path),
            &env(&[("BRAINWIRE_MEMORY_QUERY", "64MiB")]),
            limit(1 << 30),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.cache.0, 256 << 20);
        assert_eq!(loaded.sources["memory.cache"], Source::File(path));
        assert_eq!(loaded.config.memory.query.0, 64 << 20);
        assert_eq!(
            loaded.sources["memory.query"],
            Source::Env("BRAINWIRE_MEMORY_QUERY".into())
        );
        assert_eq!(loaded.config.memory.memtables.0, 64 << 20);
        assert!(matches!(
            loaded.sources["memory.memtables"],
            Source::Detected(_)
        ));
    }

    #[test]
    fn low_limits_fail_automatic_sizing_but_preserve_explicit_choices() {
        for bytes in [0, 1, (256 << 20) - 1] {
            assert!(load_with_limit(None, &env(&[]), limit(bytes))
                .unwrap_err()
                .to_string()
                .contains("minimum 256 MiB"));
        }
        assert!(load_with_limit(None, &env(&[]), limit(256 << 20)).is_ok());
        let loaded = load_with_limit(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_CACHE", "64MiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "16MiB"),
                ("BRAINWIRE_MEMORY_QUERY", "16MiB"),
            ]),
            limit(64 << 20),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.cache.0, 64 << 20);
    }

    #[test]
    fn legacy_explicit_file_budgets_are_preserved_without_rescaling() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        std::fs::write(
            &path,
            "[memory]\ncache='10GiB'\nmemtables='1GiB'\nquery='2GiB'\n",
        )
        .unwrap();
        let loaded = load_with_limit(Some(&path), &env(&[]), limit(2 << 30)).unwrap();
        // The process ceiling is not a legacy field: it follows the detected limit.
        assert_eq!(
            loaded.config.memory,
            MemorySection {
                cache: ByteSize(10 << 30),
                memtables: ByteSize(1 << 30),
                limit: ByteSize((2 << 30) / 10 * 9),
                ..MemorySection::default()
            }
        );
        for key in ["memory.cache", "memory.memtables", "memory.query"] {
            assert_eq!(loaded.sources[key], Source::File(path.clone()));
        }
    }

    #[test]
    fn partial_overrides_keep_other_detected_fields_and_existing_validation() {
        let loaded = load_with_limit(
            None,
            &env(&[("BRAINWIRE_MEMORY_CACHE", "1GiB")]),
            limit(1 << 30),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.cache.0, 1 << 30);
        assert_eq!(loaded.config.memory.query.0, 256 << 20);
        assert_eq!(loaded.config.memory.memtables.0, 64 << 20);
        assert!(matches!(loaded.sources["memory.cache"], Source::Env(_)));
        assert!(matches!(
            loaded.sources["memory.query"],
            Source::Detected(_)
        ));
        // An explicit cache smaller than inherited memtables still requires an explicit memtable budget.
        assert!(load_with_limit(
            None,
            &env(&[("BRAINWIRE_MEMORY_CACHE", "64MiB")]),
            limit(2 << 30)
        )
        .is_err());
    }

    #[test]
    fn memtables_are_not_double_counted_in_limit_validation() {
        let loaded = load_with_limit(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_CACHE", "512MiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "256MiB"),
                ("BRAINWIRE_MEMORY_QUERY", "256MiB"),
            ]),
            limit(1 << 30),
        )
        .unwrap();
        assert_eq!(
            loaded.config.memory.cache.0 + loaded.config.memory.query.0,
            768 << 20
        );
    }

    #[test]
    fn generated_config_retains_automatic_memory_sizing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        std::fs::write(&path, default_file()).unwrap();
        let loaded = load_with_limit(Some(&path), &env(&[]), limit(1 << 30)).unwrap();
        assert!(matches!(
            loaded.sources["memory.cache"],
            Source::Detected(_)
        ));
    }

    #[test]
    fn decoded_message_limit_has_independent_default_file_and_env_provenance() {
        let loaded = load(None, &env(&[])).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.max_decoded_message"
                && value == "256 MiB"
                && source == "default"));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[server]\nmax_decoded_message='16MiB'\n").unwrap();
        let loaded = load(Some(&file), &env(&[])).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.max_decoded_message"
                && value == "16 MiB"
                && source.starts_with("file ")));
        let loaded = load(
            Some(&file),
            &env(&[("BRAINWIRE_SERVER_MAX_DECODED_MESSAGE", "8MiB")]),
        )
        .unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.max_decoded_message"
                && value == "8 MiB"
                && source == "env BRAINWIRE_SERVER_MAX_DECODED_MESSAGE"));
        assert_eq!(loaded.config.server.max_message.0, 256 << 20);
        for invalid in ["0", "invalid", "18446744073709551616"] {
            assert!(load(
                None,
                &env(&[("BRAINWIRE_SERVER_MAX_DECODED_MESSAGE", invalid)])
            )
            .is_err());
        }
    }

    #[test]
    fn fulltext_build_threads_defaults_to_auto_and_parses() {
        let loaded = load(None, &env(&[])).unwrap();
        assert_eq!(loaded.config.server.fulltext_build_threads, 0);
        let loaded = load(
            None,
            &env(&[("BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS", "6")]),
        )
        .unwrap();
        assert_eq!(loaded.config.server.fulltext_build_threads, 6);
        assert!(load(
            None,
            &env(&[("BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS", "-1")])
        )
        .is_err());
        assert!(load(
            None,
            &env(&[("BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS", "64")])
        )
        .is_ok());
        let refused = load(
            None,
            &env(&[("BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS", "65")]),
        )
        .unwrap_err();
        assert!(refused.to_string().contains("at most 64"), "{refused}");
    }

    #[test]
    fn virtual_duckdb_keys_default_parse_and_validate() {
        let loaded = load(None, &env(&[])).unwrap();
        assert_eq!(loaded.config.server.virtual_duckdb_memory_mib, 1024);
        assert_eq!(loaded.config.server.virtual_duckdb_threads, 0);
        assert_eq!(loaded.config.server.virtual_duckdb_spill_mib, 4096);
        assert_eq!(loaded.config.server.virtual_duckdb_extension_dir, None);
        let loaded = load(
            None,
            &env(&[
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_MEMORY_MIB", "512"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_THREADS", "4"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_SPILL_MIB", "0"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR", "/ext"),
            ]),
        )
        .unwrap();
        assert_eq!(loaded.config.server.virtual_duckdb_memory_mib, 512);
        assert_eq!(loaded.config.server.virtual_duckdb_threads, 4);
        assert_eq!(loaded.config.server.virtual_duckdb_spill_mib, 0);
        assert!(describe(&loaded).iter().any(|(key, value, _)| *key
            == "server.virtual_duckdb_extension_dir"
            && value == "/ext"));
        for (key, value) in [
            ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_MEMORY_MIB", "0"),
            ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_THREADS", "257"),
            ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_SPILL_MIB", "-1"),
            ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR", " "),
            ("BRAINWIRE_MEMORY_VIRTUAL", "1MiB"),
        ] {
            assert!(load(None, &env(&[(key, value)])).is_err(), "{key}");
        }
        // One shared total for every virtual graph, counted under [memory].
        assert_eq!(loaded.config.memory.virtual_graphs.0, 0);
        let loaded = load(None, &env(&[("BRAINWIRE_MEMORY_VIRTUAL", "2GiB")])).unwrap();
        assert_eq!(loaded.config.memory.virtual_graphs.0, 2 << 30);
        let detected = load_with_limit(None, &env(&[]), limit(16 << 30)).unwrap();
        assert_eq!(detected.config.memory.virtual_graphs.0, 0);
    }

    #[test]
    fn checkpoint_dir_is_optional_nonblank_and_never_a_graph() {
        let loaded = load(None, &env(&[])).unwrap();
        assert_eq!(loaded.config.server.checkpoint_dir, None);
        let loaded = load(
            None,
            &env(&[("BRAINWIRE_SERVER_CHECKPOINT_DIR", "/backups")]),
        )
        .unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.checkpoint_dir"
                && value == "/backups"
                && source == "env BRAINWIRE_SERVER_CHECKPOINT_DIR"));
        let inside = "./data/.checkpoints";
        load(None, &env(&[("BRAINWIRE_SERVER_CHECKPOINT_DIR", inside)])).unwrap();
        for invalid in [
            "",
            "  ",
            "./data",
            "./data/backups",
            "./data/.vgraphs",
            "./data/.checkpoints/x",
            ".",
        ] {
            assert!(
                load(None, &env(&[("BRAINWIRE_SERVER_CHECKPOINT_DIR", invalid)])).is_err(),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn auth_file_defaults_unset_and_reports_path_provenance() {
        let loaded = load(None, &env(&[])).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.auth_file"
                && value == "<unset>"
                && source == "default"));
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        std::fs::write(&path, "[server]\nauth_file='/run/secrets/policy.json'\n").unwrap();
        let loaded = load(Some(&path), &env(&[])).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.auth_file"
                && value == "/run/secrets/policy.json"
                && source.starts_with("file ")));
        let loaded = load(
            Some(&path),
            &env(&[("BRAINWIRE_SERVER_AUTH_FILE", "/run/secrets/override.json")]),
        )
        .unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.auth_file"
                && value == "/run/secrets/override.json"
                && source == "env BRAINWIRE_SERVER_AUTH_FILE"));
    }

    #[test]
    fn io_budget_is_positive_independent_and_reports_provenance() {
        let loaded = load(None, &env(&[])).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.io_timeout_ms"
                && value == "300000"
                && source == "default"));
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[server]\nio_timeout_ms=1000\n").unwrap();
        let loaded = load(
            Some(&file),
            &env(&[("BRAINWIRE_SERVER_IO_TIMEOUT_MS", "2000")]),
        )
        .unwrap();
        assert_eq!(loaded.config.server.io_timeout_ms, 2000);
        assert_eq!(loaded.config.server.query_timeout_ms, 30000);
        assert!(matches!(
            loaded.sources["server.io_timeout_ms"],
            Source::Env(_)
        ));
        for invalid in ["0", "3600001", "-1", "2.5", ""] {
            assert!(load(None, &env(&[("BRAINWIRE_SERVER_IO_TIMEOUT_MS", invalid)])).is_err());
        }
    }

    #[test]
    fn auth_file_rejects_explicit_blank_paths_in_file_and_environment() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        for blank in ["", " ", "\t"] {
            let error = load(None, &env(&[("BRAINWIRE_SERVER_AUTH_FILE", blank)])).unwrap_err();
            assert!(error.to_string().contains("server.auth_file"));
            std::fs::write(&path, format!("[server]\nauth_file={blank:?}\n")).unwrap();
            let error = load(Some(&path), &env(&[])).unwrap_err();
            assert!(error.to_string().contains("auth_file"));
            // An invalid explicit file setting is never silently overridden into access.
            assert!(load(
                Some(&path),
                &env(&[("BRAINWIRE_SERVER_AUTH_FILE", "/run/secrets/policy.json")])
            )
            .is_err());
        }
        std::fs::write(&path, "[server]\nauth_file='/run/secrets/policy.json'\n").unwrap();
        assert!(load(Some(&path), &env(&[("BRAINWIRE_SERVER_AUTH_FILE", "")])).is_err());
    }

    #[test]
    fn defaults_follow_the_spec() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("none.toml");
        let loaded = load(Some(&missing), &env(&[])).unwrap_err();
        assert!(matches!(loaded, ConfigError::Io(_)));
        let loaded = load(None, &env(&[])).unwrap();
        assert_eq!(loaded.config.memory.cache.0, 2 << 30);
        assert_eq!(loaded.config.memory.memtables.0, 256 << 20);
        assert_eq!(loaded.config.memory.query.0, 2 << 30);
        assert_eq!(loaded.config.server.default_database, "default");
        assert!(matches!(loaded.sources["memory.cache"], Source::Default));
    }

    #[test]
    fn default_database_cannot_escape_the_data_directory() {
        let error = load(
            None,
            &env(&[("BRAINWIRE_SERVER_DEFAULT_DATABASE", "../outside")]),
        )
        .unwrap_err();
        assert!(
            matches!(error, ConfigError::Invalid(message) if message.contains("server.default_database"))
        );
    }

    #[test]
    fn file_then_env_override_and_sources_are_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(
            &file,
            "[memory]\ncache = \"4GiB\"\n[server]\nlisten = \"0.0.0.0:7687\"\n",
        )
        .unwrap();
        let loaded = load(
            Some(&file),
            &env(&[("BRAINWIRE_MEMORY_MEMTABLES", "512MiB")]),
        )
        .unwrap();
        assert_eq!(loaded.config.memory.cache.0, 4 << 30);
        assert_eq!(loaded.config.memory.memtables.0, 512 << 20);
        assert_eq!(loaded.config.server.listen, "0.0.0.0:7687");
        assert!(matches!(loaded.sources["memory.cache"], Source::File(_)));
        assert!(
            matches!(&loaded.sources["memory.memtables"], Source::Env(v) if v == "BRAINWIRE_MEMORY_MEMTABLES")
        );
        assert!(matches!(loaded.sources["memory.query"], Source::Default));
    }

    #[test]
    fn memtables_must_fit_inside_the_cache() {
        let err = load(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_CACHE", "1GiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "1GiB"),
            ]),
        )
        .unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)));
    }

    #[test]
    fn shutdown_grace_has_file_env_provenance_and_rejects_invalid_bounds() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("brainwire.toml");
        std::fs::write(&path, "[server]\nshutdown_grace_ms=0\n").unwrap();
        let loaded = load(Some(&path), &BTreeMap::new()).unwrap();
        assert_eq!(loaded.config.server.shutdown_grace_ms, 0);
        let env = BTreeMap::from([("BRAINWIRE_SERVER_SHUTDOWN_GRACE_MS".into(), "25000".into())]);
        let loaded = load(Some(&path), &env).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.shutdown_grace_ms"
                && value == "25000"
                && source.starts_with("env ")));
        for bad in ["3600001", "oops", "-1"] {
            let env = BTreeMap::from([("BRAINWIRE_SERVER_SHUTDOWN_GRACE_MS".into(), bad.into())]);
            assert!(load(None, &env).is_err(), "{bad}");
        }
        assert_eq!(Config::default().server.shutdown_grace_ms, 8_000);
    }

    #[test]
    fn who_may_name_the_client_is_a_list_of_networks() {
        let server = Config::default().server;
        assert!(server.proxy_protocol_from.is_empty() && server.max_connections_per_peer == 0);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        let text = "[server]\nmax_connections_per_peer=20\n\
                    proxy_protocol_from=[\"10.0.4.0/24\", \"::1\"]\n";
        std::fs::write(&path, text).unwrap();
        let shown = |loaded: &Loaded, key: &str| {
            let mut all = describe(loaded).into_iter();
            all.find(|(k, ..)| *k == key).unwrap().1
        };
        let loaded = load(Some(&path), &BTreeMap::new()).unwrap();
        assert_eq!(shown(&loaded, "server.max_connections_per_peer"), "20");
        assert_eq!(
            shown(&loaded, "server.proxy_protocol_from"),
            "10.0.4.0/24,::1/128"
        );
        let env =
            |v: &str| BTreeMap::from([(env_var_name("server.proxy_protocol_from"), v.into())]);
        let loaded = load(Some(&path), &env("192.0.2.1, 10.0.0.0/8")).unwrap();
        assert_eq!(
            shown(&loaded, "server.proxy_protocol_from"),
            "192.0.2.1/32,10.0.0.0/8"
        );
        let loaded = load(Some(&path), &env("")).unwrap();
        assert_eq!(shown(&loaded, "server.proxy_protocol_from"), "");
        for bad in ["proxy.internal", "10.0.0.1/8", "10.0.0.0/8 10.1.0.0/16"] {
            assert!(load(None, &env(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_number_of_connections_can_be_set() {
        assert_eq!(Config::default().server.max_connections, 256);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("brainwire.toml");
        std::fs::write(&path, "[server]\nmax_connections=2000\n").unwrap();
        let loaded = load(Some(&path), &BTreeMap::new()).unwrap();
        assert_eq!(loaded.config.server.max_connections, 2000);
        let env = |v: &str| BTreeMap::from([(env_var_name("server.max_connections"), v.into())]);
        let loaded = load(Some(&path), &env("500")).unwrap();
        assert_eq!(loaded.config.server.max_connections, 500);
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, _)| *key == "server.max_connections" && value == "500"));
        for bad in ["0", "10001", "many"] {
            assert!(load(None, &env(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn admission_wait_reads_file_and_env_and_zero_turns_it_off() {
        assert_eq!(Config::default().server.admission_wait_ms, 900_000);
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("brainwire.toml");
        std::fs::write(&path, "[server]\nadmission_wait_ms=0\n").unwrap();
        let loaded = load(Some(&path), &BTreeMap::new()).unwrap();
        assert_eq!(loaded.config.server.admission_wait_ms, 0);
        let env = |value: &str| {
            BTreeMap::from([("BRAINWIRE_SERVER_ADMISSION_WAIT_MS".into(), value.into())])
        };
        let loaded = load(Some(&path), &env("250")).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, _)| *key == "server.admission_wait_ms" && value == "250"));
        assert!(load(None, &env("3600001")).is_err());
    }

    #[test]
    fn query_timeout_has_file_env_provenance_and_rejects_invalid_bounds() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("brainwire.toml");
        std::fs::write(&path, "[server]\nquery_timeout_ms=750\n").unwrap();
        let loaded = load(Some(&path), &BTreeMap::new()).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.query_timeout_ms"
                && value == "750"
                && source.starts_with("file ")));
        let env = BTreeMap::from([("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS".into(), "1250".into())]);
        let loaded = load(Some(&path), &env).unwrap();
        assert!(describe(&loaded)
            .iter()
            .any(|(key, value, source)| *key == "server.query_timeout_ms"
                && value == "1250"
                && source.starts_with("env ")));
        for bad in ["0", "3600001", "oops", "-1"] {
            assert!(
                load(
                    None,
                    &BTreeMap::from([("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS".into(), bad.into())])
                )
                .is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn query_allocation_guard_must_be_positive() {
        let err = load(None, &env(&[("BRAINWIRE_MEMORY_QUERY", "0")])).unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(message) if message.contains("memory.query")));
    }

    #[test]
    fn a_bad_value_names_its_key() {
        let err = load(None, &env(&[("BRAINWIRE_MEMORY_CACHE", "lots")])).unwrap_err();
        assert!(matches!(err, ConfigError::BadValue { ref key, .. } if key == "memory.cache"));
    }

    #[test]
    fn the_default_file_loads_back_to_the_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, default_file()).unwrap();
        let from_file = load(Some(&file), &env(&[])).unwrap().config;
        let defaults = load(None, &env(&[])).unwrap().config;
        assert_eq!(from_file, defaults);
    }

    // Beyond the brief: fill in coverage for the remaining public functions,
    // the remaining validation rules and the remaining ConfigError variants.

    #[test]
    fn find_file_locates_brainwire_toml_in_cwd() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(find_file(dir.path()), None);
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "").unwrap();
        assert_eq!(find_file(dir.path()), Some(file));
    }

    #[test]
    fn cache_below_the_floor_is_invalid() {
        let err = load(
            None,
            &env(&[
                ("BRAINWIRE_MEMORY_CACHE", "32MiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "1MiB"),
            ]),
        )
        .unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)));
    }

    #[test]
    fn listen_must_parse_as_a_socket_address() {
        let err = load(None, &env(&[("BRAINWIRE_SERVER_LISTEN", "not-an-address")])).unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)));
    }

    #[test]
    fn malformed_toml_is_a_parse_error() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "this is not [[[ valid toml").unwrap();
        let err = load(Some(&file), &env(&[])).unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)));
    }

    #[test]
    fn wrong_type_for_a_known_key_is_a_parse_error_not_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[memory]\ncache = true\n").unwrap();
        let err = load(Some(&file), &env(&[])).unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)));
    }

    #[test]
    fn config_error_messages_are_human_readable() {
        assert_eq!(
            ConfigError::BadValue {
                key: "memory.cache".to_string(),
                message: "bad".to_string()
            }
            .to_string(),
            "bad value for `memory.cache`: bad"
        );
        assert_eq!(
            ConfigError::Io("boom".to_string()).to_string(),
            "cannot read the config file: boom"
        );
        assert_eq!(
            ConfigError::Parse("boom".to_string()).to_string(),
            "cannot parse the config file: boom"
        );
        assert_eq!(
            ConfigError::Invalid("boom".to_string()).to_string(),
            "invalid configuration: boom"
        );
    }

    #[test]
    fn request_ledger_is_explicit_authenticated_and_disables_checkpoints() {
        assert!(!load(None, &env(&[])).unwrap().config.server.request_ledger);
        assert!(load(None, &env(&[("BRAINWIRE_SERVER_REQUEST_LEDGER", "true")])).is_err());
        let loaded = load(
            None,
            &env(&[
                ("BRAINWIRE_SERVER_REQUEST_LEDGER", "true"),
                ("BRAINWIRE_SERVER_AUTH_FILE", "/run/secrets/policy.json"),
            ]),
        )
        .unwrap();
        assert!(loaded.config.server.request_ledger);
        assert!(matches!(
            &loaded.sources["server.request_ledger"],
            Source::Env(_)
        ));
        assert!(load(None, &env(&[("BRAINWIRE_SERVER_REQUEST_LEDGER", "yes")])).is_err());
        assert!(load(
            None,
            &env(&[
                ("BRAINWIRE_SERVER_REQUEST_LEDGER", "true"),
                ("BRAINWIRE_SERVER_AUTH_FILE", "/run/secrets/policy.json"),
                ("BRAINWIRE_SERVER_CHECKPOINT_DIR", "/backup")
            ])
        )
        .is_err());
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("config.toml");
        std::fs::write(
            &file,
            "[server]\nrequest_ledger = true\nauth_file = '/run/secrets/policy.json'\n",
        )
        .unwrap();
        assert!(
            load(Some(&file), &env(&[]))
                .unwrap()
                .config
                .server
                .request_ledger
        );
        assert!(
            !load(
                Some(&file),
                &env(&[("BRAINWIRE_SERVER_REQUEST_LEDGER", "false")])
            )
            .unwrap()
            .config
            .server
            .request_ledger
        );
    }

    #[test]
    fn env_overrides_every_key() {
        let loaded = load(
            None,
            &env(&[
                ("BRAINWIRE_SERVER_LISTEN", "0.0.0.0:9999"),
                ("BRAINWIRE_SERVER_DATA_DIR", "/tmp/brainwire-data"),
                ("BRAINWIRE_SERVER_METRICS_LISTEN", "127.0.0.1:2004"),
                ("BRAINWIRE_SERVER_DEFAULT_DATABASE", "other_db"),
                ("BRAINWIRE_SERVER_MAX_MESSAGE", "512MiB"),
                ("BRAINWIRE_SERVER_MAX_DECODED_MESSAGE", "32MiB"),
                ("BRAINWIRE_SERVER_MAX_QUERY_TEXT", "2MiB"),
                ("BRAINWIRE_SERVER_IO_TIMEOUT_MS", "12000"),
                ("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS", "1250"),
                ("BRAINWIRE_SERVER_MAX_CONNECTIONS", "77"),
                ("BRAINWIRE_SERVER_MAX_CONNECTIONS_PER_PEER", "7"),
                ("BRAINWIRE_SERVER_PROXY_PROTOCOL_FROM", "10.0.0.0/8"),
                ("BRAINWIRE_SERVER_ADMISSION_WAIT_MS", "250"),
                ("BRAINWIRE_SERVER_SHUTDOWN_GRACE_MS", "20000"),
                ("BRAINWIRE_SERVER_AUTH_FILE", "/run/secrets/policy.json"),
                ("BRAINWIRE_SERVER_TLS_CERT_FILE", "/run/secrets/chain.pem"),
                ("BRAINWIRE_SERVER_TLS_KEY_FILE", "/run/secrets/key.pem"),
                ("BRAINWIRE_SERVER_CHECKPOINT_DIR", "/backups"),
                ("BRAINWIRE_SERVER_REQUEST_LEDGER", "false"),
                ("BRAINWIRE_SERVER_RELATIONSHIP_INDEXES", "true"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_MEMORY_MIB", "512"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_THREADS", "4"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_SPILL_MIB", "128"),
                ("BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_MAX_ROWS", "5000"),
                ("BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_POOL_IDLE_SECS", "15"),
                ("BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_POOL_SIZE", "3"),
                ("BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR", "/ext"),
                ("BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS", "3"),
                ("BRAINWIRE_SERVER_QUERY_SPILL_MIB", "64"),
                ("BRAINWIRE_MEMORY_CACHE", "1GiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "64MiB"),
                ("BRAINWIRE_MEMORY_QUERY", "128MiB"),
                ("BRAINWIRE_MEMORY_INGRESS", "16MiB"),
                ("BRAINWIRE_MEMORY_LIMIT", "3GiB"),
                ("BRAINWIRE_HOUSEKEEPING_ENABLED", "false"),
                ("BRAINWIRE_HOUSEKEEPING_INTERVAL_SECS", "7"),
                ("BRAINWIRE_HOUSEKEEPING_COMPACT_L0_FILES", "0"),
                ("BRAINWIRE_HOUSEKEEPING_COMPACT_TOMBSTONE_PERCENT", "50"),
                ("BRAINWIRE_HOUSEKEEPING_SCAN_INTERVAL_SECS", "60"),
                ("BRAINWIRE_HOUSEKEEPING_ORPHAN_REPAIR", "false"),
                ("BRAINWIRE_HOUSEKEEPING_SCHEMA_PRUNE", "true"),
                ("BRAINWIRE_HOUSEKEEPING_SCHEMA_PRUNE_GRACE_SECS", "5"),
                ("BRAINWIRE_HOUSEKEEPING_ROCKSDB_LOG_KEEP", "3"),
                ("BRAINWIRE_HOUSEKEEPING_ROCKSDB_LOG_MAX_SIZE", "1MiB"),
                ("BRAINWIRE_HOUSEKEEPING_BULK_SESSION_IDLE_SECS", "30"),
                (
                    "BRAINWIRE_HOUSEKEEPING_BULK_PUBLISH_DRAIN_TIMEOUT_SECS",
                    "9",
                ),
                ("BRAINWIRE_AUDIT_FILE", "/log/audit.log"),
                ("BRAINWIRE_AUDIT_LEVEL", "all"),
                ("BRAINWIRE_AUDIT_SLOW_MS", "250"),
                ("BRAINWIRE_AUDIT_STATEMENT_TEXT", "true"),
                ("BRAINWIRE_AUDIT_MAX_SIZE", "2MiB"),
                ("BRAINWIRE_AUDIT_KEEP", "3"),
                ("BRAINWIRE_JWT_JWKS_FILE", "/run/jwks.json"),
                ("BRAINWIRE_JWT_ISSUER", "https://idp.example.com/"),
                ("BRAINWIRE_JWT_AUDIENCE", "graph"),
                ("BRAINWIRE_JWT_CLAIM", "email"),
                ("BRAINWIRE_MEMORY_VIRTUAL", "1GiB"),
                ("BRAINWIRE_MEMORY_TOTAL", "8GiB"),
            ]),
        )
        .unwrap();
        assert_eq!(loaded.config.server.listen, "0.0.0.0:9999");
        assert_eq!(
            loaded.config.server.data_dir,
            PathBuf::from("/tmp/brainwire-data")
        );
        assert_eq!(loaded.config.server.metrics_listen, "127.0.0.1:2004");
        assert_eq!(loaded.config.server.default_database, "other_db");
        assert_eq!(loaded.config.server.max_message.0, 512 << 20);
        assert_eq!(loaded.config.server.max_decoded_message.0, 32 << 20);
        assert_eq!(loaded.config.server.io_timeout_ms, 12000);
        assert_eq!(loaded.config.server.max_connections, 77);
        assert_eq!(loaded.config.server.query_timeout_ms, 1250);
        assert_eq!(loaded.config.server.admission_wait_ms, 250);
        assert_eq!(loaded.config.server.shutdown_grace_ms, 20000);
        assert!(loaded.config.server.relationship_indexes);
        assert_eq!(loaded.config.server.fulltext_build_threads, 3);
        assert_eq!(loaded.config.server.virtual_warehouse_max_rows, 5000);
        assert_eq!(loaded.config.server.virtual_warehouse_pool_idle_secs, 15);
        assert_eq!(loaded.config.server.virtual_warehouse_pool_size, 3);
        assert_eq!(
            loaded.config.server.auth_file.as_deref(),
            Some(Path::new("/run/secrets/policy.json"))
        );
        assert_eq!(
            loaded.config.server.tls_cert_file.as_deref(),
            Some(Path::new("/run/secrets/chain.pem"))
        );
        assert_eq!(
            loaded.config.server.tls_key_file.as_deref(),
            Some(Path::new("/run/secrets/key.pem"))
        );
        assert_eq!(
            loaded.config.server.checkpoint_dir.as_deref(),
            Some(Path::new("/backups"))
        );
        assert_eq!(loaded.config.memory.cache.0, 1 << 30);
        assert_eq!(loaded.config.memory.memtables.0, 64 << 20);
        assert_eq!(loaded.config.memory.query.0, 128 << 20);
        assert_eq!(loaded.config.memory.ingress.0, 16 << 20);
        assert_eq!(loaded.config.memory.limit.0, 3 << 30);
        assert_eq!(
            loaded.config.audit,
            AuditSection {
                file: Some("/log/audit.log".into()),
                level: Level::All,
                slow_ms: 250,
                statement_text: true,
                max_size: ByteSize(2 << 20),
                keep: 3,
            }
        );
        assert_eq!(
            loaded.config.jwt,
            JwtSection {
                jwks_file: Some("/run/jwks.json".into()),
                issuer: "https://idp.example.com/".into(),
                audience: "graph".into(),
                claim: "email".into(),
            }
        );
        // The keys of a mode: `every_setting_of_a_mode_comes_from_the_environment`.
        for key in KEYS {
            assert!(
                matches!(&loaded.sources[key], Source::Env(_)) || mode_key(key),
                "key {key} was not sourced from env"
            );
        }
    }

    // Fix round 1 (reviewer findings): unknown TOML keys must be refused,
    // and `config show`'s key/value/source listing must come from one
    // function in this module with no panicking indexing, rather than a
    // second hand-copied key list in main.rs.

    #[test]
    fn housekeeping_keys_load_from_the_file_and_are_checked() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(
            &file,
            "[housekeeping]\nschema_prune = true\ninterval_secs = 30\nrocksdb_log_max_size = \"4MiB\"\n",
        )
        .unwrap();
        let loaded = load(Some(&file), &env(&[])).unwrap();
        let h = &loaded.config.housekeeping;
        assert!(h.schema_prune && h.enabled);
        assert_eq!((h.interval_secs, h.rocksdb_log_max_size.0), (30, 4 << 20));
        assert!(matches!(
            loaded.sources["housekeeping.interval_secs"],
            Source::File(_)
        ));
        let shown = describe(&loaded);
        assert!(shown.contains(&(
            "housekeeping.schema_prune",
            "true".into(),
            source_text(&Source::File(file.clone()))
        )));
        std::fs::write(&file, "[housekeeping]\nintervall_secs = 30\n").unwrap();
        assert!(
            matches!(load(Some(&file), &env(&[])), Err(ConfigError::Parse(m)) if m.contains("intervall_secs"))
        );
        std::fs::write(&file, "[housekeeping]\ninterval_secs = 0\n").unwrap();
        assert!(matches!(
            load(Some(&file), &env(&[])),
            Err(ConfigError::Invalid(_))
        ));
        std::fs::write(&file, "[housekeeping]\norphan_repair = 3\n").unwrap();
        assert!(matches!(
            load(Some(&file), &env(&[])),
            Err(ConfigError::BadValue { .. })
        ));
    }

    #[test]
    fn audit_keys_are_checked_and_slow_statements_need_a_file() {
        assert_eq!(load(None, &env(&[])).unwrap().config.audit.file, None);
        for (key, value) in [
            ("BRAINWIRE_AUDIT_LEVEL", "everything"),
            ("BRAINWIRE_AUDIT_FILE", " "),
            ("BRAINWIRE_AUDIT_MAX_SIZE", "1KiB"),
            ("BRAINWIRE_AUDIT_SLOW_MS", "100"),
        ] {
            assert!(load(None, &env(&[(key, value)])).is_err(), "{key}");
        }
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[audit]\nfile = \"/log/a\"\nslow_ms = 9\n").unwrap();
        let audit = load(Some(&file), &env(&[])).unwrap().config.audit;
        assert_eq!((audit.slow_ms, audit.level), (9, Level::Write));
        std::fs::write(&file, "[audit]\nfiles = \"/log/a\"\n").unwrap();
        assert!(matches!(
            load(Some(&file), &env(&[])),
            Err(ConfigError::Parse(_))
        ));
    }

    #[test]
    fn token_login_is_configured_whole_and_with_a_policy_or_not_at_all() {
        let policy = ("BRAINWIRE_SERVER_AUTH_FILE", "/run/policy.json");
        let whole = [
            ("BRAINWIRE_JWT_JWKS_FILE", "/run/jwks.json"),
            ("BRAINWIRE_JWT_ISSUER", "https://idp.example.com/"),
            ("BRAINWIRE_JWT_AUDIENCE", "brainwire"),
        ];
        let load_with = |pairs: &[(&str, &str)]| load(None, &env(pairs));
        assert_eq!(
            load(None, &env(&[])).unwrap().config.jwt,
            JwtSection::default()
        );
        let [keys, issuer, audience] = whole;
        let jwt = load_with(&[policy, keys, issuer, audience])
            .unwrap()
            .config
            .jwt;
        assert_eq!((jwt.issuer.as_str(), jwt.claim.as_str()), (issuer.1, "sub"));
        for (part, wanted) in [
            (vec![policy, keys], "together"),
            (vec![policy, issuer, audience], "together"),
            (vec![policy, keys, issuer], "together"),
            (vec![policy, keys, audience], "together"),
            (
                vec![policy, keys, issuer, ("BRAINWIRE_JWT_AUDIENCE", " ")],
                "together",
            ),
            (vec![keys, issuer, audience], "server.auth_file"),
            (
                vec![policy, keys, issuer, audience, ("BRAINWIRE_JWT_CLAIM", "")],
                "jwt.claim",
            ),
        ] {
            let error = load_with(&part).unwrap_err().to_string();
            assert!(error.contains(wanted), "{part:?}: {error}");
        }
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        let text = "[server]\nauth_file='/p'\n[jwt]\njwks_file='/k'\nissuer='i'\naudience='a'\nclaim='email'\n";
        std::fs::write(&file, text).unwrap();
        assert_eq!(
            load(Some(&file), &env(&[])).unwrap().config.jwt.claim,
            "email"
        );
    }

    #[test]
    fn an_unknown_key_in_a_known_section_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[memory]\nchace = \"4GiB\"\n").unwrap();
        let err = load(Some(&file), &env(&[])).unwrap_err();
        assert!(matches!(err, ConfigError::Parse(ref msg) if msg.contains("chace")));
    }

    #[test]
    fn an_unknown_top_level_section_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[bogus]\nx = 1\n").unwrap();
        let err = load(Some(&file), &env(&[])).unwrap_err();
        assert!(matches!(err, ConfigError::Parse(_)));
    }

    #[test]
    fn describe_returns_one_row_per_key_in_order() {
        let loaded = load(None, &env(&[])).unwrap();
        let rows = describe(&loaded);
        let keys: Vec<&str> = rows.iter().map(|(k, _, _)| *k).collect();
        let every: Vec<&str> = KEYS.into_iter().filter(|key| !mode_key(key)).collect();
        // The 58 that a server with nothing set has always shown.
        assert_eq!((keys.len(), &keys), (58, &every));
        assert!(!default_file().contains("availability"));
    }

    fn mode_key(key: &str) -> bool {
        ["availability.", "standby.", "quorum."]
            .iter()
            .any(|section| key.starts_with(section))
    }

    const VOTER: [(&str, &str); 6] = [
        ("BRAINWIRE_AVAILABILITY_MODE", "quorum"),
        ("BRAINWIRE_AVAILABILITY_CLUSTER_ID", "graphs"),
        ("BRAINWIRE_AVAILABILITY_LISTEN", "127.0.0.1:19002"),
        ("BRAINWIRE_AVAILABILITY_TOKEN_FILE", "/run/peer-token"),
        ("BRAINWIRE_QUORUM_NODE_ID", "2"),
        (
            "BRAINWIRE_QUORUM_PEERS",
            "3=127.0.0.1:19003/c:7687, 1=127.0.0.1:19001/a:7687,2=127.0.0.1:19002/b:7687",
        ),
    ];
    const PRIMARY: [(&str, &str); 6] = [
        ("BRAINWIRE_AVAILABILITY_MODE", "standby"),
        ("BRAINWIRE_AVAILABILITY_CLUSTER_ID", "graphs"),
        ("BRAINWIRE_AVAILABILITY_LISTEN", "127.0.0.1:7690"),
        ("BRAINWIRE_AVAILABILITY_TOKEN_FILE", "/run/peer-token"),
        ("BRAINWIRE_STANDBY_ROLE", "primary"),
        ("BRAINWIRE_STANDBY_PEER", "127.0.0.1:7691"),
    ];

    /// `base` with some variables set, or taken away where the value is empty.
    fn with(base: &[(&str, &str)], more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let mut all = env(base);
        for (name, value) in more {
            match *value {
                "" => all.remove(*name),
                value => all.insert((*name).into(), value.into()),
            };
        }
        all
    }

    fn refused(env: &BTreeMap<String, String>) -> String {
        load(None, env).unwrap_err().to_string()
    }

    #[test]
    fn every_setting_of_a_mode_comes_from_the_environment() {
        let tls = [
            ("BRAINWIRE_AVAILABILITY_TLS_CERT_FILE", "/run/own.crt"),
            ("BRAINWIRE_AVAILABILITY_TLS_KEY_FILE", "/run/own.key"),
            ("BRAINWIRE_AVAILABILITY_TLS_CA_FILE", "/run/ca.crt"),
        ];
        let tuned = [
            ("BRAINWIRE_QUORUM_MAX_LOG", "256MiB"),
            ("BRAINWIRE_QUORUM_HEARTBEAT_MS", "200"),
            ("BRAINWIRE_QUORUM_ELECTION_TIMEOUT_MS", "1500"),
            ("BRAINWIRE_QUORUM_HAND_OVER_MS", "9000"),
        ];
        let loaded = load(None, &with(&VOTER, &[&tls[..], &tuned].concat())).unwrap();
        let voter = crate::cluster::ClusterConfig::of(&loaded.config).unwrap();
        assert_eq!((voter.node_id, voter.cluster_id.as_str()), (2, "graphs"));
        assert_eq!(voter.max_log_bytes, 256 << 20);
        assert_eq!(voter.election_timeout_ms, 1500);
        assert_eq!((voter.heartbeat_ms, voter.hand_over_ms), (200, 9000));
        assert_eq!(voter.tls.unwrap().key, Path::new("/run/own.key"));
        let rows = describe(&loaded);
        let of = |section: &str| rows.iter().filter(|r| r.0.starts_with(section)).count();
        assert_eq!(
            (of("availability."), of("quorum."), of("standby.")),
            (7, 6, 0)
        );
        for (key, value, source) in rows.iter().filter(|row| mode_key(row.0)) {
            assert_eq!(*source, format!("env {}", env_var_name(key)), "{value}");
        }
        assert!(rows.iter().any(|row| row.1
            == "1=127.0.0.1:19001/a:7687,2=127.0.0.1:19002/b:7687,3=127.0.0.1:19003/c:7687"));

        let tuned = [
            ("BRAINWIRE_STANDBY_RETENTION_SECS", "60"),
            ("BRAINWIRE_STANDBY_MIN_FREE", "1GiB"),
            ("BRAINWIRE_STANDBY_CHECK_MIB_PER_SEC", "9"),
        ];
        let loaded = load(None, &with(&PRIMARY, &[&tls[..], &tuned].concat())).unwrap();
        let pair = crate::standby::StandbyConfig::of(&loaded.config).unwrap();
        assert_eq!((pair.retention_secs, pair.min_free.0), (60, 1 << 30));
        assert_eq!((pair.check_mib_per_sec, pair.listen.is_some()), (9, true));
        for (key, _, source) in describe(&loaded).iter().filter(|row| mode_key(row.0)) {
            assert_eq!(*source, format!("env {}", env_var_name(key)));
        }
        // The same settings but for the role: it listens when it is the primary.
        let standby = with(&PRIMARY, &[("BRAINWIRE_STANDBY_ROLE", "standby")]);
        let config = load(None, &standby).unwrap().config;
        let pair = crate::standby::StandbyConfig::of(&config).unwrap();
        assert!(pair.listen.is_none());
    }

    #[test]
    fn a_mode_without_its_settings_keeps_the_defaults_there_were() {
        let voter = crate::cluster::ClusterConfig::of(&load(None, &env(&VOTER)).unwrap().config);
        let voter = voter.unwrap();
        assert_eq!((voter.max_log_bytes, voter.heartbeat_ms), (1 << 30, 100));
        assert_eq!((voter.election_timeout_ms, voter.hand_over_ms), (500, 3000));
        let pair = load(None, &env(&PRIMARY)).unwrap().config;
        let pair = crate::standby::StandbyConfig::of(&pair).unwrap();
        assert_eq!((pair.retention_secs, pair.min_free.0), (3600, 10 << 30));
        assert_eq!(pair.check_mib_per_sec, 4);
    }

    #[test]
    fn a_pod_name_is_a_voter() {
        for (name, id) in [("brainwire-0", 1), ("a-b-2", 3), ("3", 3)] {
            let set = with(&VOTER, &[("BRAINWIRE_QUORUM_NODE_ID", name)]);
            assert_eq!(load(None, &set).unwrap().config.quorum.node_id.0, id);
        }
        for wrong in ["0", "-1", "brainwire", "brainwire-", "brainwire-x"] {
            let set = with(&VOTER, &[("BRAINWIRE_QUORUM_NODE_ID", wrong)]);
            assert!(refused(&set).contains("quorum.node_id"), "{wrong}");
        }
    }

    #[test]
    fn a_mode_that_cannot_work_is_refused_with_the_setting_to_change() {
        for (base, name, value, wanted) in [
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_MODE",
                "on",
                "off, standby or quorum",
            ),
            // Settings of a mode that is not on.
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_MODE",
                "",
                "BRAINWIRE_AVAILABILITY_CLUSTER_ID",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_MODE",
                "standby",
                "BRAINWIRE_QUORUM_NODE_ID",
            ),
            (
                &PRIMARY,
                "BRAINWIRE_AVAILABILITY_MODE",
                "quorum",
                "BRAINWIRE_STANDBY_ROLE",
            ),
            (&VOTER, "BRAINWIRE_STANDBY_PEER", "a:1", "standby.peer"),
            // Settings that are missing, or not well written.
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_CLUSTER_ID",
                "",
                "availability.cluster_id",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_LISTEN",
                "",
                "availability.listen",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_TOKEN_FILE",
                "",
                "availability.token_file",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_TOKEN_FILE",
                " ",
                "availability.token_file",
            ),
            (&VOTER, "BRAINWIRE_QUORUM_NODE_ID", "", "quorum.node_id"),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_NODE_ID",
                "4",
                "not a configured voter",
            ),
            (&VOTER, "BRAINWIRE_QUORUM_PEERS", "", "quorum.peers"),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_PEERS",
                "a:1,b:1,c:1",
                "ID=HOST:PORT",
            ),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_PEERS",
                "1=a:1,2=b:1",
                "exactly three",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_TLS_KEY_FILE",
                "/k",
                "together",
            ),
            (
                &VOTER,
                "BRAINWIRE_AVAILABILITY_LISTEN",
                "0.0.0.0:19002",
                "mutual TLS",
            ),
            (&PRIMARY, "BRAINWIRE_STANDBY_ROLE", "", "standby.role"),
            (&PRIMARY, "BRAINWIRE_STANDBY_PEER", "", "standby.peer"),
            (
                &PRIMARY,
                "BRAINWIRE_AVAILABILITY_LISTEN",
                "",
                "availability.listen",
            ),
            (
                &PRIMARY,
                "BRAINWIRE_AVAILABILITY_LISTEN",
                "db1:7690",
                "IP:PORT",
            ),
            // Values out of bounds, or that break the protocol.
            (&VOTER, "BRAINWIRE_QUORUM_MAX_LOG", "1KiB", "quorum.max_log"),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_HEARTBEAT_MS",
                "10",
                "quorum.heartbeat_ms",
            ),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_HEARTBEAT_MS",
                "200",
                "three times",
            ),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_ELECTION_TIMEOUT_MS",
                "150",
                "three times",
            ),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_ELECTION_TIMEOUT_MS",
                "1000",
                "quorum.hand_over_ms",
            ),
            (
                &VOTER,
                "BRAINWIRE_QUORUM_HAND_OVER_MS",
                "1000",
                "four times",
            ),
            (
                &PRIMARY,
                "BRAINWIRE_STANDBY_RETENTION_SECS",
                "0",
                "standby.retention_secs",
            ),
            (
                &PRIMARY,
                "BRAINWIRE_STANDBY_CHECK_MIB_PER_SEC",
                "2048",
                "check_mib_per_sec",
            ),
        ] {
            let error = refused(&with(base, &[(name, value)]));
            assert!(error.contains(wanted), "{name}={value}: {error}");
        }
    }

    #[test]
    fn a_file_of_a_mode_and_a_variable_must_say_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("cluster.toml");
        let text = "node_id = 2\ncluster_id = 'graphs'\nlisten = '127.0.0.1:19002'\n\
                    token_file = '/run/peer-token'\nheartbeat_ms = 90\n\
                    [[peers]]\nid = 1\naddress = '127.0.0.1:19001'\n\
                    [[peers]]\nid = 2\naddress = '127.0.0.1:19002'\n\
                    [[peers]]\nid = 3\naddress = '127.0.0.1:19003'\n";
        std::fs::write(&file, text).unwrap();
        let read = |set: &[(&str, &str)]| {
            load_all(None, &env(set), None, Some((Mode::Quorum, file.as_path())))
        };
        let loaded = read(&[
            // The same, written in another way, and what the file does not say.
            ("BRAINWIRE_QUORUM_NODE_ID", "brainwire-1"),
            ("BRAINWIRE_QUORUM_MAX_LOG", "2GiB"),
        ])
        .unwrap();
        assert_eq!(loaded.config.quorum.max_log.0, 2 << 30);
        assert_eq!(loaded.config.quorum.heartbeat_ms, 90);
        assert_eq!(loaded.sources["quorum.peers"], Source::File(file.clone()));
        for (name, value) in [
            ("BRAINWIRE_AVAILABILITY_MODE", "off"),
            ("BRAINWIRE_AVAILABILITY_MODE", "standby"),
            ("BRAINWIRE_AVAILABILITY_CLUSTER_ID", "others"),
            ("BRAINWIRE_QUORUM_NODE_ID", "3"),
            ("BRAINWIRE_QUORUM_HEARTBEAT_MS", "100"),
        ] {
            let error = read(&[(name, value)]).unwrap_err().to_string();
            let both = error.contains(name) && error.contains(&file.display().to_string());
            assert!(both && error.contains("keep one of them"), "{error}");
        }
        std::fs::write(&file, format!("max_log_byte = 1\n{text}")).unwrap();
        let error = read(&[]).unwrap_err().to_string();
        assert!(error.contains("max_log_byte"), "{error}");
    }

    #[test]
    fn the_config_file_sets_a_mode_too_and_a_variable_overrides_it() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        let text = "[availability]\nmode = 'quorum'\ncluster_id = 'graphs'\n\
                    listen = '127.0.0.1:19002'\ntoken_file = '/run/peer-token'\n\
                    [quorum]\nnode_id = 2\nmax_log = '2GiB'\n\
                    peers = '1=127.0.0.1:19001,2=127.0.0.1:19002,3=127.0.0.1:19003'\n";
        std::fs::write(&file, text).unwrap();
        let set = env(&[("BRAINWIRE_QUORUM_MAX_LOG", "3GiB")]);
        let quorum = load(Some(&file), &set).unwrap().config.quorum;
        assert_eq!((quorum.node_id.0, quorum.max_log.0), (2, 3 << 30));
    }

    #[test]
    fn a_misspelled_setting_of_a_mode_is_named() {
        let names = [
            "BRAINWIRE_QUORUM_ELECTION_TIMEOUT",
            "BRAINWIRE_QUORUM_CLUSTER_ID",
            "BRAINWIRE_STANDBY_PEERS",
            "BRAINWIRE_AVAILABILITY_ROLE",
            // A Kubernetes service of that name.
            "BRAINWIRE_QUORUM_SERVICE_HOST",
            "BRAINWIRE_QUORUM_PORT_7687_TCP",
        ];
        let is_not = "is not a setting and is ignored";
        assert_eq!(
            unknown_settings(names.into_iter()),
            [
                format!("BRAINWIRE_AVAILABILITY_ROLE {is_not}; did you mean BRAINWIRE_STANDBY_ROLE?"),
                format!("BRAINWIRE_QUORUM_CLUSTER_ID {is_not}; did you mean BRAINWIRE_AVAILABILITY_CLUSTER_ID?"),
                format!("BRAINWIRE_QUORUM_ELECTION_TIMEOUT {is_not}"),
                format!("BRAINWIRE_STANDBY_PEERS {is_not}; did you mean BRAINWIRE_QUORUM_PEERS?"),
            ]
        );
    }

    #[test]
    fn describe_reports_value_and_source_text() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("brainwire.toml");
        std::fs::write(&file, "[memory]\ncache = \"4GiB\"\n").unwrap();
        let loaded = load(
            Some(&file),
            &env(&[("BRAINWIRE_MEMORY_MEMTABLES", "512MiB")]),
        )
        .unwrap();
        let rows: BTreeMap<&str, (String, String)> = describe(&loaded)
            .into_iter()
            .map(|(k, v, s)| (k, (v, s)))
            .collect();
        assert_eq!(
            rows["memory.cache"],
            ("4 GiB".to_string(), format!("file {}", file.display()))
        );
        assert_eq!(
            rows["memory.memtables"],
            (
                "512 MiB".to_string(),
                "env BRAINWIRE_MEMORY_MEMTABLES".to_string()
            )
        );
        assert_eq!(
            rows["memory.query"],
            ("2 GiB".to_string(), "default".to_string())
        );
    }
}
