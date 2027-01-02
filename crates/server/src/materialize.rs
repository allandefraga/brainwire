//! Offline copy of a virtual graph into a stored graph. The first run writes every row; later
//! runs compare each key's content hash with the one kept from the last run and write only the
//! keys that changed. The comparison runs inside the source's DuckDB: the state is one Parquet
//! file per mapped table (`key, hash, source, target`) in a private directory next to the virtual
//! definitions. A run writes the current keys of each table to a new directory and joins it with
//! the previous one, so only changed and deleted keys reach this process; full rows are read in
//! one streaming scan per table. The new directory replaces the old one only after every graph
//! batch of the run committed. A marker file next to it is created before the first commit and
//! removed after the new state is in place. Each run stores a random token in the state and, in
//! its last transaction, in the target store. A run that finds the marker (a previous run stopped
//! after writing), runs with `--full`, finds a different token (the target was recreated or
//! restored from a copy), lacks a table's state, or is the first load reconciles the whole graph:
//! its previous state is read from the graph itself, keys without hashes, so it rewrites every
//! row and deletes what the source no longer has. A first run into a graph that already holds
//! nodes of a mapped label, or a run whose state lacks a label that already holds nodes, refuses
//! unless `--full`. The first load (no state, no marker, not `--full`, no node of a mapped label)
//! goes through the store's bulk loader instead of transactions unless `--no-bulk`: the same keys
//! and values, written to SST files and published as one commit. If the store or the input does
//! not qualify (see `Database::bulk_loader`), the run starts over through transactions.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Instant;

use brainwire_core::ids::NodeId;
use brainwire_core::schema::{Catalog, GraphMapping};
use brainwire_core::value::Value;
use brainwire_store::bulk::{BulkError, BulkLoader, EdgeRow, NodeRow};
use brainwire_store::db::Database;
use brainwire_store::graph::{self as store, NodeRecord};
use brainwire_store::txn::{Cf, Txn};
use brainwire_virtual::duck::{DuckSource, SourceTxn};
use brainwire_virtual::export::{self, FullRow, Order, Table};
use brainwire_virtual::mapping::{SourceSpec, VirtualMapping};
use serde::Serialize;

use crate::config::Config;
use crate::databases::Databases;

pub struct MaterializeOptions {
    pub full: bool,
    pub batch_size: usize,
    /// Use the bulk loader for a first load (`--no-bulk` turns it off).
    pub bulk: bool,
    /// Memory budget of the bulk loader's buffers and key maps, in bytes.
    pub bulk_memory: usize,
    /// Read a DuckLake source's change feed and skip unchanged DuckDB files (`--no-feed` turns
    /// it off: every row is hashed).
    pub feed: bool,
}

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct TableReport {
    pub upserted: u64,
    pub deleted: u64,
    pub unchanged: u64,
    pub dangling: u64,
    /// How the changed keys were found: `hash`, `ducklake_feed` or `file_fingerprint`.
    pub change_detection: &'static str,
    /// Why the table's keys were not read at all (`file unchanged`, `no changes`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<&'static str>,
    /// Why a table that had a state was hashed instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    /// `bulk` (a first load published as one commit) or `transactional`.
    pub mode: &'static str,
    /// Why a first load eligible for the bulk loader went through transactions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_fallback: Option<String>,
    pub tables: BTreeMap<String, TableReport>,
    pub seconds: f64,
}

/// A run's failure; `Refused` means the bulk loader declined before writing anything.
enum RunError {
    Refused(String),
    Failed(String),
}

impl From<String> for RunError {
    fn from(e: String) -> Self {
        Self::Failed(e)
    }
}

impl From<brainwire_virtual::error::VirtualError> for RunError {
    fn from(e: brainwire_virtual::error::VirtualError) -> Self {
        Self::Failed(e.to_string())
    }
}

fn bulk_err(e: BulkError) -> RunError {
    match e {
        BulkError::Refused(reason) => RunError::Refused(reason),
        BulkError::MissingEndpoint { label, key } => RunError::Failed(format!(
            "node {label} {key:?} is missing from the graph; rerun with --full"
        )),
        other => RunError::Failed(other.to_string()),
    }
}

fn node_table(label: &str) -> String {
    format!("node:{label}")
}

fn edge_table(rel: &str) -> String {
    format!("edge:{rel}")
}

/// The state directory: one `<table>.parquet` per mapped table.
fn state_path(data_dir: &Path, virtual_name: &str, target: &str) -> PathBuf {
    data_dir
        .join(".vgraphs")
        .join("materialized")
        .join(format!("{virtual_name}@{target}"))
}

/// `<state>.<suffix>`, next to the state directory.
fn sibling(state: &Path, suffix: &str) -> PathBuf {
    let mut name = state.as_os_str().to_owned();
    name.push(format!(".{suffix}"));
    PathBuf::from(name)
}

fn marker_path(state: &Path) -> PathBuf {
    sibling(state, "inprogress")
}

/// Hex, so names that differ only in case stay apart on a case-insensitive filesystem.
fn file_of(table: &str) -> String {
    let hex: String = table.bytes().map(|b| format!("{b:02x}")).collect();
    format!("{hex}.parquet")
}

/// An edge table's rows whose endpoints are not current nodes, kept so a later run can bring
/// them back without reading the source.
fn dangling_of(table: &str) -> String {
    file_of(table).replace(".parquet", ".dangling.parquet")
}

/// What the state was built from: the mapping, the DuckLake snapshot, and each DuckDB file's
/// fingerprint (`None`: it could not be proven unchanged later). A state without it, written
/// by an older version, is hashed once.
const SOURCE_FILE: &str = "source.json";

#[derive(Serialize, serde::Deserialize, PartialEq)]
struct SourceRecord {
    mapping: serde_json::Value,
    snapshot: Option<u64>,
    /// The DuckLake snapshot's time and schema version: a catalog rebuilt or restored reuses
    /// snapshot ids, not these.
    #[serde(default)]
    snapshot_mark: Option<String>,
    /// Each mapped DuckLake table's `table_uuid` at that snapshot: a table dropped and created
    /// again, or renamed and replaced, has another.
    #[serde(default)]
    lake_tables: BTreeMap<String, String>,
    files: BTreeMap<String, Option<String>>,
    /// A Databricks source: each mapped table's pinned Delta version and its commit time
    /// (`None`: no Delta history); a table replaced since has another time for that version.
    #[serde(default)]
    delta_pins: BTreeMap<String, Option<(u64, String)>>,
    /// The Brainwire and DuckDB versions: another one may convert or hash a row differently,
    /// so a kept state is hashed once after an upgrade.
    #[serde(default)]
    engine: String,
}

/// `(schema, table)` of a mapped DuckLake table name.
fn lake_parts(name: &str) -> Option<(&str, &str)> {
    match name.split('.').collect::<Vec<_>>().as_slice() {
        [t] => Some(("main", t)),
        [s, t] | ["lake", s, t] => Some((s, t)),
        _ => None,
    }
}

/// The time and schema version of `snapshot`, if the catalog has it.
fn snapshot_mark(stxn: &mut SourceTxn, snapshot: u64) -> Result<Option<String>, String> {
    let mut mark = None;
    stxn.for_each(
        &format!(
            "SELECT snapshot_time::VARCHAR || ' ' || schema_version FROM lake.snapshots() \
             WHERE snapshot_id = {snapshot}"
        ),
        &[],
        &mut |row: Vec<Value>| {
            mark = Some(text_at(&row, 0));
            Ok::<_, String>(())
        },
    )?;
    Ok(mark)
}

/// The run's snapshot mark and each mapped table's `table_uuid` (empty when not found), from
/// the DuckLake metadata catalog; nothing for another source, or when it cannot be read (the
/// next run then hashes).
fn lake_identity(
    stxn: &mut SourceTxn,
    mapping: &VirtualMapping,
) -> Result<(Option<String>, BTreeMap<String, String>), String> {
    let (SourceSpec::DuckLake { .. }, Some(cur)) = (&mapping.source, stxn.snapshot()) else {
        return Ok((None, BTreeMap::new()));
    };
    let read = |stxn: &mut SourceTxn| -> Result<_, String> {
        let mark = snapshot_mark(stxn, cur)?;
        let live = |a: &str| {
            format!("{a}.begin_snapshot <= {cur} AND ({a}.end_snapshot IS NULL OR {a}.end_snapshot > {cur})")
        };
        let mut uuids = HashMap::new();
        stxn.for_each(
            &format!(
                "SELECT s.schema_name, t.table_name, t.table_uuid::VARCHAR \
                 FROM __ducklake_metadata_lake.ducklake_table AS t \
                 JOIN __ducklake_metadata_lake.ducklake_schema AS s ON s.schema_id = t.schema_id \
                 WHERE {} AND {}",
                live("t"),
                live("s")
            ),
            &[],
            &mut |row: Vec<Value>| {
                let key = (
                    text_at(&row, 0).to_lowercase(),
                    text_at(&row, 1).to_lowercase(),
                );
                uuids.insert(key, text_at(&row, 2));
                Ok::<_, String>(())
            },
        )?;
        let tables = tables(mapping)
            .into_iter()
            .map(|(_, t)| {
                let name = source_name(t);
                let uuid = lake_parts(name)
                    .and_then(|(s, b)| uuids.get(&(s.to_lowercase(), b.to_lowercase())))
                    .cloned()
                    .unwrap_or_default();
                (name.to_string(), uuid)
            })
            .collect();
        Ok((mark, tables))
    };
    match read(stxn) {
        Ok(identity) => Ok(identity),
        Err(_) => {
            stxn.restart().map_err(src_err)?;
            Ok((None, BTreeMap::new()))
        }
    }
}

/// How a table's current keys are found this run.
enum Plan {
    /// Every source row hashed; why, when the state could have been used.
    Hash(Option<String>),
    /// The previous state with the DuckLake feed's touched keys applied (`Some(i)`: its
    /// temporary tables `bw_keys_i`, `bw_cur_i` and `bw_rows_i`), or as it was (`None`).
    Delta {
        detect: &'static str,
        feed: Option<usize>,
    },
}

/// A DuckDB file's fingerprint: device, inode, size, modification and status-change times, and
/// a digest of its first 12 KiB, the main header and both database headers, whose checkpoint
/// counter changes at every checkpoint. A commit DuckDB has not checkpointed sits in the
/// write-ahead log, so a file with a `.wal` next to it has none. The status-change time cannot
/// be set back, so a file rewritten with its old modification time differs too.
#[cfg(unix)]
fn fingerprint(path: &Path) -> Option<String> {
    use sha2::Digest;
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    if Path::new(&wal).exists() {
        return None;
    }
    let mut head = Vec::with_capacity(12 << 10);
    let file = std::fs::File::open(path).ok()?;
    let m = file.metadata().ok()?;
    file.take(12 << 10).read_to_end(&mut head).ok()?;
    Some(format!(
        "{}:{}:{}:{}.{}:{}.{}:{:x}",
        m.dev(),
        m.ino(),
        m.size(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
        sha2::Sha256::digest(&head)
    ))
}

#[cfg(not(unix))]
fn fingerprint(_: &Path) -> Option<String> {
    None
}

/// Fingerprints of the DuckDB files a source reads, by path; taken before the source is opened,
/// so a write after it shows up in the next run.
fn fingerprints(source: &SourceSpec) -> BTreeMap<String, Option<String>> {
    let SourceSpec::DuckDb { path } = source else {
        return BTreeMap::new();
    };
    let files: Vec<PathBuf> = if path.is_dir() {
        std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && p.extension().is_some_and(|x| x == "duckdb"))
            .collect()
    } else {
        vec![path.clone()]
    };
    files
        .iter()
        .map(|f| (f.display().to_string(), fingerprint(f)))
        .collect()
}

/// The run's token, in the state and in the target store (its last transaction): a mismatch
/// means the target is not the graph the state describes (recreated, or restored from a copy).
const TOKEN_FILE: &str = "token";

fn token_key(virtual_name: &str) -> Vec<u8> {
    format!("materialized/{virtual_name}").into_bytes()
}

/// A path as a SQL string literal.
fn lit(p: &Path) -> String {
    format!("'{}'", p.to_string_lossy().replace('\'', "''"))
}

fn scan(p: &Path) -> String {
    format!("read_parquet({})", lit(p))
}

fn duck(e: duckdb::Error) -> String {
    format!("materialize state: {e}")
}

fn remove_dir(dir: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("cannot remove {}: {e}", dir.display()))
        }
        _ => Ok(()),
    }
}

/// Makes every file of `dir` private, and all of it safe from a power cut: once it has its name,
/// the next run trusts it.
fn seal_files(dir: &Path) -> Result<(), String> {
    let state = |e: std::io::Error| format!("materialize state: {e}");
    for entry in std::fs::read_dir(dir).map_err(state)? {
        let path = entry.map_err(state)?.path();
        #[cfg(unix)]
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .map_err(|e| format!("cannot restrict {}: {e}", path.display()))?;
        std::fs::File::open(&path)
            .and_then(|file| file.sync_all())
            .map_err(state)?;
    }
    #[cfg(unix)]
    std::fs::File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(state)?;
    Ok(())
}

fn create_private_dir(dir: &Path) -> Result<(), String> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(dir)
        .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    // An existing directory keeps its mode under `create`: tighten it.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("cannot restrict {}: {e}", dir.display()))?;
    }
    Ok(())
}

fn create_marker(path: &Path) -> Result<(), String> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .open(path)
        .map(drop)
        .map_err(|e| format!("cannot create {}: {e}", path.display()))
}

fn remove_marker(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("cannot remove {}: {e}", path.display()))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
thread_local! {
    /// Test hook: end the run with an error right after its first committed batch.
    static STOP_AFTER_FIRST_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Full rows read from the source, for the tests.
    static FULL_ROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Test hook: runs once, after the run copied its first warehouse table.
    static AFTER_FIRST_COPY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    /// Test hook: the next Databricks feed plan fails after its change rows were read.
    static FAIL_FEED_PLAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Store writes in batches of one transaction each. The state file stops describing the graph
/// at the first commit, so the in-progress marker is created just before it.
struct Writer<'a> {
    db: &'a Database,
    marker: &'a Path,
    marker_created: bool,
    /// A first load: rows go to the bulk loader, published at the end of the run.
    bulk: Option<BulkLoader>,
}

impl Writer<'_> {
    fn commit(&mut self, write: impl FnOnce(&mut Txn) -> Result<(), String>) -> Result<(), String> {
        if self.bulk.is_some() {
            return Err("a bulk first load has nothing to delete".into());
        }
        let mut txn = self.db.begin();
        write(&mut txn)?;
        if !self.marker_created {
            create_marker(self.marker)?;
            self.marker_created = true;
        }
        txn.commit()
            .map_err(|e| format!("cannot commit a batch: {e}"))?;
        #[cfg(test)]
        if STOP_AFTER_FIRST_BATCH.with(|s| s.replace(false)) {
            return Err("stopped by the test hook".into());
        }
        Ok(())
    }
}

fn graph_err(e: store::GraphError) -> String {
    e.to_string()
}

fn src_err(e: brainwire_virtual::error::VirtualError) -> String {
    e.to_string()
}

/// The stored relationship's `edge_key`.
fn edge_key_of(
    txn: &Txn,
    catalog: &Catalog,
    rel: &str,
    (src, dst, id): (NodeId, NodeId, brainwire_core::ids::EdgeId),
) -> Result<Option<String>, String> {
    let ty = catalog.edge_type(rel).expect("checked");
    let row =
        store::edge_row_with_control::<store::GraphError>(txn, (src, ty.id, dst, id), |_| Ok(()))
            .map_err(graph_err)?;
    let column = ty
        .columns
        .iter()
        .find(|c| c.name == "edge_key")
        .map(|c| c.id);
    Ok(row.and_then(|row| {
        match column
            .and_then(|c| row.columns.get(&c))
            .or(row.extra.get("edge_key"))
        {
            Some(Value::Str(s)) => Some(s.clone()),
            _ => None,
        }
    }))
}

/// Deletes the relationship `rel` with this `edge_key` between the two keyed nodes; false when
/// there is none (already gone, or an endpoint is gone).
fn delete_keyed_edge(
    txn: &mut Txn,
    catalog: &Catalog,
    rel: &str,
    (src_label, src_key): (&str, &str),
    (dst_label, dst_key): (&str, &str),
    key: &str,
) -> Result<bool, String> {
    let find = |txn: &Txn, label: &str, key: &str| {
        let ty = catalog.node_type(label).expect("checked").id;
        store::find_typed_entity_id(txn, key, ty).map_err(graph_err)
    };
    let (Some(src), Some(dst)) = (
        find(txn, src_label, src_key)?,
        find(txn, dst_label, dst_key)?,
    ) else {
        return Ok(false);
    };
    let et = catalog.edge_type(rel).expect("checked").id;
    let mut ids = Vec::new();
    store::visit_edges_of_type::<store::GraphError>(txn, Cf::Out, src, et, |e| {
        if e.other == dst {
            ids.push(e.id);
        }
        Ok(())
    })
    .map_err(graph_err)?;
    let mut deleted = false;
    for id in ids {
        if edge_key_of(txn, catalog, rel, (src, dst, id))?.as_deref() == Some(key) {
            deleted |= store::delete_edge(txn, src, et, dst, id).map_err(graph_err)?;
        }
    }
    Ok(deleted)
}

fn entity_id(txn: &Txn, id: NodeId) -> Result<String, String> {
    store::get_node(txn, id)
        .map_err(graph_err)?
        .map(|NodeRecord { entity_id, .. }| entity_id)
        .ok_or_else(|| format!("node {id:?} vanished"))
}

fn ontology_props(ontology: &GraphMapping) -> HashMap<String, Vec<String>> {
    ontology
        .nodes
        .iter()
        .map(|n| (node_table(&n.label), n.properties.clone()))
        .chain(
            ontology
                .edges
                .iter()
                .map(|e| (edge_table(&e.name), e.properties.clone())),
        )
        .collect()
}

/// Every exported property, NULL where the row has none so a stale value is removed.
fn with_nulls(names: &[String], mut props: BTreeMap<String, Value>) -> BTreeMap<String, Value> {
    for n in names {
        props.entry(n.clone()).or_insert(Value::Null);
    }
    props
}

/// The target graph, created with the virtual graph's ontology when it does not exist.
fn open_target(config: &Config, target: &str, ontology: &GraphMapping) -> Result<Database, String> {
    if !config.server.data_dir.join(target).exists() {
        Databases::create_with_ontology(config, target, ontology)?;
    }
    Databases::open_existing(config, target)
}

fn check_catalog(catalog: &Catalog, mapping: &VirtualMapping, target: &str) -> Result<(), String> {
    for n in &mapping.nodes {
        if catalog.node_type(&n.label).is_none() {
            return Err(format!("graph {target:?} has no label {}", n.label));
        }
    }
    for e in &mapping.edges {
        match catalog.edge_type(&e.rel_type) {
            None => {
                return Err(format!(
                    "graph {target:?} has no relationship type {}",
                    e.rel_type
                ))
            }
            Some(t) if t.merge_key_fields != ["edge_key"] => {
                return Err(format!(
                    "relationship type {} of graph {target:?} must have the merge key edge_key",
                    e.rel_type
                ))
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// The first of `labels` that holds a node in the graph.
fn label_with_nodes<'a>(
    db: &Database,
    catalog: &Catalog,
    labels: impl IntoIterator<Item = &'a str>,
) -> Result<Option<&'a str>, String> {
    let txn = db.begin();
    for label in labels {
        let ty = catalog.node_type(label).expect("checked").id;
        // Stop at the first node instead of walking the label.
        let mut found = false;
        let walked = store::visit_nodes_of_type::<store::GraphError>(&txn, ty, |_| {
            found = true;
            Err(store::GraphError::UnknownLabel(String::new()))
        });
        match walked {
            Err(_) if found => return Ok(Some(label)),
            Err(e) => return Err(graph_err(e)),
            Ok(()) => {}
        }
    }
    Ok(None)
}

/// Rows of one bulk-loaded table: the source scan runs on this thread and hands batches to a
/// loader thread, so reading DuckDB and encoding overlap. Returns the rows handed over.
fn pipeline(
    load: &mut BulkLoader,
    scan: impl FnOnce(&mut dyn FnMut(FullRow) -> Result<(), RunError>) -> Result<(), RunError>,
    add: impl Fn(&mut BulkLoader, Vec<FullRow>) -> Result<(), BulkError> + Sync,
) -> Result<u64, RunError> {
    const BATCH: usize = 4096;
    use brainwire_core::threads::spawn_scoped;
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<FullRow>>(4);
        let add = &add;
        let worker = spawn_scoped(scope, move || {
            for batch in rx {
                add(load, batch).map_err(bulk_err)?;
            }
            Ok::<_, RunError>(())
        })
        .map_err(|refused| RunError::Failed(refused.to_string()))?;
        let mut rows = 0;
        let mut buf = Vec::with_capacity(BATCH);
        let send = |buf: Vec<FullRow>| {
            tx.send(buf)
                .map_err(|_| RunError::Failed("the bulk loader stopped".into()))
        };
        let scanned = scan(&mut |row| {
            #[cfg(test)]
            FULL_ROWS.with(|c| c.set(c.get() + 1));
            rows += 1;
            buf.push(row);
            if buf.len() == BATCH {
                send(std::mem::replace(&mut buf, Vec::with_capacity(BATCH)))?;
            }
            Ok(())
        })
        .and_then(|()| send(buf));
        drop(tx);
        // The loader's own error explains a scan stopped by a closed channel.
        worker.join().expect("bulk loader thread")?;
        scanned.map(|()| rows)
    })
}

/// Source order when keys repeat, so the last row of a key is the one kept; any order otherwise.
fn scan_order(repeated: &HashSet<String>) -> Order<'static> {
    if repeated.is_empty() {
        Order::Any
    } else {
        Order::Scan
    }
}

/// Keys that occur in more than one row of a keys file: the bulk loader merges their rows.
fn repeated_keys(stxn: &mut SourceTxn, file: &Path) -> Result<HashSet<String>, String> {
    let sql = format!(
        "SELECT key FROM {} GROUP BY key HAVING count(*) > 1",
        scan(file)
    );
    let mut keys = HashSet::new();
    stxn.for_each(&sql, &[], &mut |row: Vec<Value>| {
        keys.insert(text_at(&row, 0));
        Ok::<_, String>(())
    })?;
    Ok(keys)
}

/// The one integer `sql` returns (a count, or the rows a `COPY` wrote).
fn count(stxn: &mut SourceTxn, sql: &str) -> Result<u64, String> {
    let rows = stxn.query(sql, &[], &mut |_| Ok(())).map_err(src_err)?;
    match rows.first().and_then(|r| r.first()) {
        Some(Value::Int(n)) => Ok(*n as u64),
        other => Err(format!("materialize state: unexpected count {other:?}")),
    }
}

/// Writes the result of `query` to a Parquet file in the source transaction; returns its rows.
fn copy(stxn: &mut SourceTxn, query: &str, to: &Path) -> Result<u64, String> {
    count(
        stxn,
        &format!("COPY ({query}) TO {} (FORMAT parquet)", lit(to)),
    )
}

/// Hands what `feed` pushes to `commit`, `size` items at a time.
fn in_batches<T>(
    size: usize,
    feed: impl FnOnce(&mut dyn FnMut(T) -> Result<(), String>) -> Result<(), String>,
    mut commit: impl FnMut(Vec<T>) -> Result<(), String>,
) -> Result<(), String> {
    let mut buf = Vec::with_capacity(size);
    feed(&mut |item| {
        buf.push(item);
        if buf.len() >= size {
            commit(std::mem::replace(&mut buf, Vec::with_capacity(size)))?;
        }
        Ok(())
    })?;
    if !buf.is_empty() {
        commit(buf)?;
    }
    Ok(())
}

fn text_at(row: &[Value], i: usize) -> String {
    match row.get(i) {
        Some(Value::Str(s)) => s.clone(),
        _ => String::new(),
    }
}

/// A graph walk's error: the store's, or the state file's.
struct WalkError(String);

impl From<store::GraphError> for WalkError {
    fn from(e: store::GraphError) -> Self {
        Self(e.to_string())
    }
}

impl From<brainwire_store::db::StoreError> for WalkError {
    fn from(e: brainwire_store::db::StoreError) -> Self {
        Self(e.to_string())
    }
}

impl From<String> for WalkError {
    fn from(e: String) -> Self {
        Self(e)
    }
}

impl From<duckdb::Error> for WalkError {
    fn from(e: duckdb::Error) -> Self {
        Self(duck(e))
    }
}

/// The state the graph itself holds, for a reconciling run: the key of every node of each mapped
/// label and of every relationship of each mapped type with its endpoints, without hashes, so
/// every current row counts as changed and every other key as gone. Keys are appended as the
/// graph is walked to a DuckDB file in the private `work` directory, under the source's memory
/// and thread limits (spilling inside `work`), so the graph never sits in memory.
fn graph_state(
    db: &Database,
    catalog: &Catalog,
    mapping: &VirtualMapping,
    (dir, work): (&Path, &Path),
    limits: &brainwire_virtual::duck::DuckOptions,
) -> Result<(), String> {
    let conn = duckdb::Connection::open(work.join("graph.duckdb")).map_err(duck)?;
    conn.execute_batch(&format!(
        "SET memory_limit='{}MiB'; SET threads={}; SET temp_directory={};",
        limits.memory_limit_mib.max(1),
        limits.threads.max(1),
        lit(&work.join("tmp"))
    ))
    .map_err(duck)?;
    type Fill<'a> = &'a mut dyn FnMut(&mut duckdb::Appender) -> Result<(), WalkError>;
    let write = |table: &str, fill: Fill| -> Result<(), String> {
        conn.execute_batch(
            "CREATE OR REPLACE TABLE s(key VARCHAR, hash UBIGINT, source VARCHAR, target VARCHAR)",
        )
        .map_err(duck)?;
        {
            let mut app = conn.appender("s").map_err(duck)?;
            fill(&mut app).map_err(|e| e.0)?;
            app.flush().map_err(duck)?;
        }
        let to = dir.join(file_of(table));
        conn.execute_batch(&format!(
            "COPY s TO {} (FORMAT parquet); DROP TABLE s; CHECKPOINT;",
            lit(&to)
        ))
        .map_err(duck)
    };
    let none = None::<String>;
    let txn = db.begin();
    for v in &mapping.nodes {
        let ty = catalog.node_type(&v.label).expect("checked").id;
        write(&node_table(&v.label), &mut |app| {
            store::visit_nodes_of_type::<WalkError>(&txn, ty, |id| {
                let key = entity_id(&txn, id)?;
                app.append_row(duckdb::params![key, None::<u64>, none, none])?;
                Ok(())
            })
        })?;
    }
    for e in &mapping.edges {
        let et = catalog.edge_type(&e.rel_type).expect("checked").id;
        let st = catalog.node_type(&e.source.label).expect("checked").id;
        write(&edge_table(&e.rel_type), &mut |app| {
            store::visit_nodes_of_type::<WalkError>(&txn, st, |src| {
                let mut source = None;
                store::visit_edges_of_type::<WalkError>(&txn, Cf::Out, src, et, |r| {
                    let Some(key) = edge_key_of(&txn, catalog, &e.rel_type, (src, r.other, r.id))?
                    else {
                        return Ok(());
                    };
                    if source.is_none() {
                        source = Some(entity_id(&txn, src)?);
                    }
                    let target = entity_id(&txn, r.other)?;
                    app.append_row(duckdb::params![key, None::<u64>, source, target])?;
                    Ok(())
                })
            })
        })?;
    }
    Ok(())
}

const FEED: &str = "ducklake_feed";
const CDF: &str = "databricks_cdf";
/// Delta operations that only add, change or remove rows (or rewrite files without changing
/// them): any other one in a range (a schema change, a replace, a restore) hashes the table.
const DELTA_ROW_OPS: [&str; 9] = [
    "WRITE",
    "MERGE",
    "UPDATE",
    "DELETE",
    "STREAMING UPDATE",
    "COPY INTO",
    "OPTIMIZE",
    "VACUUM START",
    "VACUUM END",
];
/// A mapped warehouse table copied into the run's scratch database.
const WH_DB: &str = "bw_wh";
const FILE: &str = "file_fingerprint";

/// Snapshot changes that only add or remove rows; anything else in the range (a table created,
/// altered or dropped, a compaction) makes the run hash.
const FEED_CHANGES: [&str; 4] = [
    "tables_inserted_into",
    "tables_deleted_from",
    "inlined_insert",
    "inlined_delete",
];

/// Columns `ducklake_table_changes` puts before the table's own.
const FEED_COLUMNS: [&str; 3] = ["snapshot_id", "rowid", "change_type"];

fn source_name<'a>(t: Table<'a>) -> &'a str {
    match t {
        Table::Vertex(v) => &v.table,
        Table::Edge(e) => &e.table,
    }
}

/// Every mapped table: its state name and its mapping.
fn tables(mapping: &VirtualMapping) -> Vec<(String, Table<'_>)> {
    mapping
        .nodes
        .iter()
        .map(|n| (node_table(&n.label), Table::Vertex(n)))
        .chain(
            mapping
                .edges
                .iter()
                .map(|e| (edge_table(&e.rel_type), Table::Edge(e))),
        )
        .collect()
}

/// The state files of a table: its keys, and an edge table's dangling rows.
fn state_files(table: &str) -> Vec<String> {
    let mut files = vec![file_of(table)];
    if table.starts_with("edge:") {
        files.push(dangling_of(table));
    }
    files
}

fn scan_all(dir: &Path, files: &[String]) -> String {
    let list: Vec<String> = files.iter().map(|f| lit(&dir.join(f))).collect();
    format!("read_parquet([{}])", list.join(", "))
}

/// How each table's keys are found, for a run that starts from a complete state of its own.
fn plan(
    stxn: &mut SourceTxn,
    mapping: &VirtualMapping,
    state: &Path,
    now: &SourceRecord,
) -> Result<BTreeMap<String, Plan>, String> {
    let all = tables(mapping);
    let hash = |why: String| -> BTreeMap<String, Plan> {
        all.iter()
            .map(|(t, _)| (t.clone(), Plan::Hash(Some(why.clone()))))
            .collect()
    };
    let previous: Option<SourceRecord> = std::fs::read(state.join(SOURCE_FILE))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok());
    let dangling_kept = mapping
        .edges
        .iter()
        .all(|e| state.join(dangling_of(&edge_table(&e.rel_type))).is_file());
    let Some(previous) = previous.filter(|_| dangling_kept) else {
        return Ok(hash(
            "the state has no source record (an older version wrote it)".into(),
        ));
    };
    if previous.mapping != now.mapping {
        return Ok(hash("the mapping changed".into()));
    }
    if previous.engine != now.engine {
        return Ok(hash(
            "the Brainwire or DuckDB version changed since the state".into(),
        ));
    }
    match &mapping.source {
        SourceSpec::DuckLake { .. } => {
            match lake_plan(stxn, &all, state, &previous, now) {
                Ok(Ok(plans)) => Ok(plans),
                Ok(Err(why)) => Ok(hash(why)),
                Err(e) => {
                    // An error aborts the source transaction; the pinned snapshot stays.
                    stxn.restart().map_err(src_err)?;
                    Ok(hash(format!("the change feed failed: {e}")))
                }
            }
        }
        SourceSpec::DuckDb { path } => file_plan(stxn, &all, path, &previous.files, &now.files),
        SourceSpec::Files { .. } | SourceSpec::Unity { .. } | SourceSpec::Fabric { .. } => {
            Ok(hash("Parquet and Delta tables are always hashed".into()))
        }
        SourceSpec::Redshift { .. } => Ok(hash(
            "Redshift has no change feed: every row is hashed".into(),
        )),
        SourceSpec::Databricks { .. } => cdf_plan(stxn, &all, state, &previous, now),
    }
}

/// The DuckLake change feed between the state's snapshot and this run's, per table, in
/// temporary tables: `bw_feed_i` (the change rows), `bw_keys_i` (their keys and hashes),
/// `bw_cur_i` (each touched key's row at this run's snapshot, if it has one) and `bw_rows_i`
/// (those rows' columns). `Ok(Err(why))`: the run hashes instead.
fn lake_plan(
    stxn: &mut SourceTxn,
    all: &[(String, Table<'_>)],
    state: &Path,
    previous: &SourceRecord,
    now: &SourceRecord,
) -> Result<Result<BTreeMap<String, Plan>, String>, String> {
    let (Some(prev), Some(cur)) = (previous.snapshot, now.snapshot) else {
        return Ok(Err("the state records no snapshot".into()));
    };
    if prev > cur {
        return Ok(Err(format!(
            "snapshot {cur} is older than the state's {prev}"
        )));
    }
    // The same snapshot, not one with the same id in a catalog rebuilt or restored since.
    match snapshot_mark(stxn, prev)? {
        None => return Ok(Err(format!("snapshot {prev} is no longer in the catalog"))),
        Some(mark) if previous.snapshot_mark.as_ref() != Some(&mark) => {
            return Ok(Err(format!(
                "snapshot {prev} is not the one the state was built from (the catalog was \
                 rebuilt or restored)"
            )))
        }
        Some(_) => {}
    }
    // Every snapshot of the range: an expired one could hide a table dropped and created again.
    let range = format!(
        "SELECT count(*) FROM lake.snapshots() WHERE snapshot_id > {prev} AND snapshot_id <= {cur}"
    );
    if count(stxn, &range)? != cur - prev {
        return Ok(Err(format!(
            "snapshots between {prev} and {cur} were expired"
        )));
    }
    if now.lake_tables.is_empty() {
        return Ok(Err("the DuckLake table ids could not be read".into()));
    }
    if let Some((name, _)) = now
        .lake_tables
        .iter()
        .find(|(n, uuid)| uuid.is_empty() || previous.lake_tables.get(*n) != Some(uuid))
    {
        return Ok(Err(format!(
            "table {name} was dropped, created again or renamed since the state"
        )));
    }
    let data = FEED_CHANGES.map(|k| format!("'{k}'")).join(", ");
    let catalog = format!(
        "SELECT snapshot_id, k FROM (SELECT snapshot_id, unnest(map_keys(changes)) AS k \
         FROM lake.snapshots() WHERE snapshot_id > {prev} AND snapshot_id <= {cur}) \
         WHERE k NOT IN ({data}) ORDER BY snapshot_id LIMIT 1"
    );
    let mut ddl = None;
    stxn.for_each(&catalog, &[], &mut |row: Vec<Value>| {
        ddl = Some(format!("snapshot {:?} has {}", row[0], text_at(&row, 1)));
        Ok::<_, String>(())
    })?;
    if let Some(what) = ddl {
        return Ok(Err(format!("{what}, not only row changes")));
    }
    let mut plans = BTreeMap::new();
    for (i, (table, t)) in all.iter().enumerate() {
        let name = source_name(*t);
        let columns = stxn.columns(name).map_err(src_err)?;
        if let Some((c, _)) = columns
            .iter()
            .find(|(c, _)| FEED_COLUMNS.contains(&c.as_str()))
        {
            return Ok(Err(format!(
                "table {name} has a column {c}, a name the change feed uses"
            )));
        }
        let Some((schema, base)) = lake_parts(name) else {
            return Ok(Err(format!("table {name} is not in the lake")));
        };
        let delta = |feed| Plan::Delta { detect: FEED, feed };
        if prev == cur {
            plans.insert(table.clone(), delta(None));
            continue;
        }
        let q = |s: &str| format!("'{}'", s.replace('\'', "''"));
        stxn.execute(&format!(
            "CREATE OR REPLACE TEMP TABLE bw_feed_{i} AS SELECT * FROM \
             ducklake_table_changes('lake', {}, {}, {}, {cur})",
            q(schema),
            q(base),
            prev + 1
        ))
        .map_err(src_err)?;
        let plan = feed_plan(stxn, i, *t, table, state, FEED)?;
        plans.insert(table.clone(), plan);
    }
    Ok(Ok(plans))
}

/// Databricks: each table's change data feed between the state's pinned version and this run's,
/// in `bw_feed_i` as `lake_plan` has it. A table hashes, with the reason, when it has no Delta
/// history, the state's version is no longer in its history with the same commit time (the
/// table was replaced, or its history expired), a commit of the range did more than change rows
/// (a schema change, a replace, a restore), or the feed is not available (not enabled for the
/// whole range, vacuumed).
fn cdf_plan(
    stxn: &mut SourceTxn,
    all: &[(String, Table<'_>)],
    state: &Path,
    previous: &SourceRecord,
    now: &SourceRecord,
) -> Result<BTreeMap<String, Plan>, String> {
    let columns = warehouse_columns(all);
    let mut plans = BTreeMap::new();
    for (i, (table, t)) in all.iter().enumerate() {
        let name = source_name(*t);
        let hash = |why: String| Plan::Hash(Some(why));
        let (Some(Some((pv, pts))), Some(Some((cv, cts)))) =
            (previous.delta_pins.get(name), now.delta_pins.get(name))
        else {
            let why = match now.delta_pins.get(name) {
                Some(Some(_)) => format!("the state records no Delta version of table {name}"),
                _ => format!("table {name} has no Delta history (a view or another format)"),
            };
            plans.insert(table.clone(), hash(why));
            continue;
        };
        let plan = if cv < pv {
            hash(format!(
                "version {cv} of table {name} is older than the state's {pv}"
            ))
        } else if cv == pv && cts == pts {
            Plan::Delta {
                detect: CDF,
                feed: None,
            }
        } else if let Some((c, _)) = stxn
            .columns(name)
            .map_err(src_err)?
            .iter()
            .find(|(c, _)| FEED_COLUMNS.contains(&c.as_str()))
        {
            hash(format!(
                "table {name} has a column {c}, a name the change feed uses"
            ))
        } else {
            match stxn.warehouse_history(name) {
                Err(e) => hash(format!(
                    "the history of table {name} could not be read: {e}"
                )),
                Ok(history) => {
                    let history = history.unwrap_or_default();
                    let other = history
                        .iter()
                        .filter(|(v, ..)| v > pv && v <= cv)
                        .find(|(.., op)| !DELTA_ROW_OPS.contains(&op.as_str()));
                    if !history.iter().any(|(v, at, _)| v == pv && at == pts) {
                        hash(format!(
                            "version {pv} of table {name} is no longer in its history with the \
                             state's commit time (the table was replaced, or its history expired)"
                        ))
                    } else if let Some((v, _, op)) = other {
                        hash(format!(
                            "version {v} of table {name} is a {op}, not only row changes"
                        ))
                    } else {
                        let feed = format!("bw_feed_{i}");
                        match stxn.warehouse_changes(name, &columns[name], (pv + 1, *cv), &feed) {
                            Err(e) => hash(format!(
                                "the change data feed of table {name} is not available: {e}"
                            )),
                            Ok(_) => {
                                #[cfg(test)]
                                let injected = FAIL_FEED_PLAN.with(|c| c.replace(false));
                                #[cfg(not(test))]
                                let injected = false;
                                let plan = if injected {
                                    Err("injected".to_string())
                                } else {
                                    feed_plan(stxn, i, *t, table, state, CDF)
                                };
                                // As the DuckLake feed: an error aborts at most this table's
                                // temporary state (earlier tables' committed with the next
                                // feed read), and the table is hashed.
                                match plan {
                                    Ok(plan) => plan,
                                    Err(e) => {
                                        stxn.restart().map_err(src_err)?;
                                        hash(format!("the change feed failed: {e}"))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        };
        plans.insert(table.clone(), plan);
    }
    Ok(plans)
}

/// The columns a mapping reads from each warehouse table (a table mapped twice reads both
/// mappings' columns): keys, properties, ACL columns, edge endpoints.
fn warehouse_columns(all: &[(String, Table<'_>)]) -> BTreeMap<String, Vec<String>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (_, t) in all {
        let (key, props, extra): (&[String], _, Vec<&String>) = match t {
            Table::Vertex(v) => (
                &v.key,
                &v.properties,
                v.acl
                    .iter()
                    .flat_map(|a| a.node_columns())
                    .flatten()
                    .collect(),
            ),
            Table::Edge(e) => (
                &e.key,
                &e.properties,
                e.source.columns.iter().chain(&e.target.columns).collect(),
            ),
        };
        let cols = out.entry(source_name(*t).to_string()).or_default();
        for c in key.iter().chain(props.values()).chain(extra) {
            if !cols.contains(c) {
                cols.push(c.clone());
            }
        }
    }
    out
}

/// A table's plan once its change rows are in `bw_feed_i` (`snapshot_id, rowid, change_type`
/// and the table's columns): the touched keys' rows now in `bw_keys_i`, `bw_cur_i` and
/// `bw_rows_i`, or hashing when keys do not identify rows.
fn feed_plan(
    stxn: &mut SourceTxn,
    i: usize,
    t: Table<'_>,
    table: &str,
    state: &Path,
    detect: &'static str,
) -> Result<Plan, String> {
    if count(stxn, &format!("SELECT count(*) FROM bw_feed_{i}"))? == 0 {
        return Ok(Plan::Delta { detect, feed: None });
    }
    let keys = export::keys_sql_from(stxn, t, Some(&format!("bw_feed_{i}")), &FEED_COLUMNS)
        .map_err(src_err)?;
    // A key's row now: an inserted or updated row of the last snapshot that touched the key.
    stxn.execute(&format!(
        "CREATE OR REPLACE TEMP TABLE bw_keys_{i} AS {keys};
         CREATE OR REPLACE TEMP TABLE bw_cur_{i} AS SELECT * EXCLUDE (bw_last) FROM \
           (SELECT *, max(snapshot_id) OVER (PARTITION BY key) AS bw_last FROM bw_keys_{i}) \
           WHERE snapshot_id = bw_last AND change_type IN ('insert', 'update_postimage');
         CREATE OR REPLACE TEMP TABLE bw_rows_{i} AS \
           SELECT f.* EXCLUDE (snapshot_id, rowid, change_type) FROM bw_feed_{i} AS f \
           SEMI JOIN bw_cur_{i} AS c ON f.snapshot_id = c.snapshot_id \
           AND f.rowid = c.rowid AND f.change_type = c.change_type;"
    ))
    .map_err(src_err)?;
    // Rows per touched key before (the state) and after (before, plus inserted, minus
    // deleted rows): a repeated key, or a count that disagrees with the row found, means
    // keys do not identify rows, and only hashing every row is exact.
    let before = scan_all(state, &state_files(table));
    let repeated = count(
        stxn,
        &format!(
            "SELECT count(*) FROM (SELECT coalesce(p.n, 0) AS before, \
             coalesce(p.n, 0) + f.net AS after, f.key IN (SELECT key FROM bw_cur_{i}) AS now \
             FROM (SELECT key, sum(CASE WHEN change_type IN ('insert', 'update_postimage') \
             THEN 1 ELSE -1 END) AS net FROM bw_keys_{i} GROUP BY key) AS f \
             LEFT JOIN (SELECT key, count(*) AS n FROM {before} \
             WHERE key IN (SELECT key FROM bw_keys_{i}) GROUP BY key) AS p USING (key)) \
             WHERE before > 1 OR after <> now::INTEGER"
        ),
    )?;
    Ok(if repeated > 0 {
        Plan::Hash(Some(
            "a key changed by the feed repeats in the source".into(),
        ))
    } else {
        Plan::Delta {
            detect,
            feed: Some(i),
        }
    })
}

/// Databases (files) with a view whose result may not be fixed by the file alone: one that
/// reads anything but a table or view of its own database or a CTE (a table function, a file
/// by its path, the catalog, another database), a function whose result can change between
/// calls (`now`, `random`, a macro), or a `CURRENT_*` value. Read from each view's parsed SQL.
fn open_views(stxn: &mut SourceTxn) -> Result<HashSet<String>, String> {
    // Every table and view by (database, schema, name), lower case as DuckDB resolves them.
    let mut objects = HashSet::new();
    stxn.for_each(
        "SELECT database_name, schema_name, table_name FROM duckdb_tables() \
         UNION ALL SELECT database_name, schema_name, view_name FROM duckdb_views()",
        &[],
        &mut |row: Vec<Value>| {
            let part = |i| text_at(&row, i).to_lowercase();
            objects.insert((part(0), part(1), part(2)));
            Ok::<_, String>(())
        },
    )?;
    let mut views = Vec::new();
    stxn.for_each(
        "SELECT database_name, schema_name, sql FROM duckdb_views() WHERE NOT internal",
        &[],
        &mut |row: Vec<Value>| {
            views.push((text_at(&row, 0), text_at(&row, 1), text_at(&row, 2)));
            Ok::<_, String>(())
        },
    )?;
    // `sql` is the `CREATE VIEW name AS query;` DuckDB writes; only the query parses to JSON.
    for (_, _, sql) in &mut views {
        let query = view_query(sql).unwrap_or_default();
        // The function wants a constant, not a bound parameter.
        let literal = format!("'{}'", query.replace('\'', "''"));
        let parsed = stxn
            .query(
                &format!("SELECT json_serialize_sql({literal})"),
                &[],
                &mut |_| Ok(()),
            )
            .map_err(src_err)?;
        *sql = parsed.first().map(|r| text_at(r, 0)).unwrap_or_default();
    }
    let mut open = HashSet::new();
    let mut functions = BTreeMap::<String, Vec<String>>::new();
    for (db, schema, sql) in views {
        let ast: serde_json::Value = serde_json::from_str(&sql).unwrap_or_default();
        let mut ctes = HashSet::new();
        cte_names(&ast, &mut ctes);
        let (db_l, schema_l) = (db.to_lowercase(), schema.to_lowercase());
        // A table of this database, or a CTE of the query; a path, the catalog or another
        // database is not.
        let own = |catalog: &str, from: &str, table: &str| {
            let (catalog, from, table) = (
                catalog.to_lowercase(),
                from.to_lowercase(),
                table.to_lowercase(),
            );
            if !(catalog.is_empty() || catalog == db_l) {
                return false;
            }
            // CTE names are not tracked by scope: one that looks like a path is not trusted.
            let path_like = table.contains(['.', '/', '\\', ':', '*']);
            if catalog.is_empty() && from.is_empty() && ctes.contains(&table) && !path_like {
                return true;
            }
            let schemas = if from.is_empty() {
                vec![schema_l.clone(), "main".into()]
            } else {
                vec![from]
            };
            schemas
                .into_iter()
                .any(|s| objects.contains(&(db_l.clone(), s, table.clone())))
        };
        let mut names = Vec::new();
        let closed = ast["error"] == false && walk_view(&ast, &mut names, &own);
        if closed {
            functions.entry(db).or_default().extend(names);
        } else {
            open.insert(db);
        }
    }
    // A function is fixed when every overload of it is (`CONSISTENT`); a macro has none.
    let mut fixed = HashSet::new();
    stxn.for_each(
        "SELECT function_name FROM duckdb_functions() GROUP BY function_name \
         HAVING bool_and(coalesce(stability = 'CONSISTENT', false))",
        &[],
        &mut |row: Vec<Value>| {
            fixed.insert(text_at(&row, 0));
            Ok::<_, String>(())
        },
    )?;
    for (db, names) in functions {
        if names.iter().any(|n| !fixed.contains(n)) {
            open.insert(db);
        }
    }
    Ok(open)
}

/// The names of every CTE of a parsed query, lower case.
fn cte_names(node: &serde_json::Value, out: &mut HashSet<String>) {
    use serde_json::Value as J;
    match node {
        J::Object(map) => {
            if let Some(J::Array(ctes)) = map.get("cte_map").and_then(|m| m.get("map")) {
                for c in ctes {
                    if let Some(name) = c.get("key").and_then(J::as_str) {
                        out.insert(name.to_lowercase());
                    }
                }
            }
            map.values().for_each(|v| cte_names(v, out));
        }
        J::Array(items) => items.iter().for_each(|v| cte_names(v, out)),
        _ => {}
    }
}

/// The query of a `CREATE VIEW name [(columns)] AS query;` statement: after the first ` AS `
/// outside double quotes.
fn view_query(sql: &str) -> Option<&str> {
    let mut quoted = false;
    for (i, c) in sql.char_indices() {
        match c {
            '"' => quoted = !quoted,
            ' ' if !quoted && sql[i..].starts_with(" AS ") => {
                return Some(sql[i + 4..].trim_end().trim_end_matches(';'));
            }
            _ => {}
        }
    }
    None
}

/// Walks a parsed view: false at a table function, a table `own` refuses (by catalog, schema
/// and name) or a `CURRENT_*` keyword; collects the functions it calls.
fn walk_view(
    node: &serde_json::Value,
    functions: &mut Vec<String>,
    own: &dyn Fn(&str, &str, &str) -> bool,
) -> bool {
    use serde_json::Value as J;
    const KEYWORDS: [&str; 11] = [
        "current_timestamp",
        "current_date",
        "current_time",
        "localtime",
        "localtimestamp",
        "current_user",
        "session_user",
        "user",
        "current_role",
        "current_catalog",
        "current_schema",
    ];
    match node {
        J::Object(map) => {
            let field = |k: &str| map.get(k).and_then(J::as_str).unwrap_or_default();
            match field("type") {
                // `SHOW_REF`: `FROM (SHOW …)` reads the catalog, which other files change.
                "TABLE_FUNCTION" | "SHOW_REF" => return false,
                "BASE_TABLE"
                    if !own(
                        field("catalog_name"),
                        field("schema_name"),
                        field("table_name"),
                    ) =>
                {
                    return false
                }
                "COLUMN_REF" => {
                    if let Some([J::String(name)]) = map
                        .get("column_names")
                        .and_then(J::as_array)
                        .map(Vec::as_slice)
                    {
                        if KEYWORDS.contains(&name.to_ascii_lowercase().as_str()) {
                            return false;
                        }
                    }
                }
                _ => {}
            }
            if field("class") == "FUNCTION" {
                if !field("catalog").is_empty() || !field("schema").is_empty() {
                    return false;
                }
                functions.push(field("function_name").to_ascii_lowercase());
            }
            map.values().all(|v| walk_view(v, functions, own))
        }
        J::Array(items) => items.iter().all(|v| walk_view(v, functions, own)),
        _ => true,
    }
}

/// A DuckDB source: tables whose file has the fingerprint the state recorded keep their state.
/// A table names its file by its first part in a directory (`file.schema.table`); a file with a
/// view that can read more than the file (see `open_views`) is always hashed.
fn file_plan(
    stxn: &mut SourceTxn,
    all: &[(String, Table<'_>)],
    path: &Path,
    previous: &BTreeMap<String, Option<String>>,
    now: &BTreeMap<String, Option<String>>,
) -> Result<BTreeMap<String, Plan>, String> {
    let views = open_views(stxn)?;
    let hash = |why: &str| Plan::Hash(Some(why.into()));
    Ok(all
        .iter()
        .map(|(table, t)| {
            let name = source_name(*t);
            let file = if path.is_dir() {
                let parts: Vec<&str> = name.split('.').collect();
                (parts.len() >= 2).then(|| path.join(format!("{}.duckdb", parts[0])))
            } else {
                Some(path.to_path_buf())
            };
            let plan = match file {
                None => hash("the table names no file of the directory"),
                Some(f) => {
                    let stem = f.file_stem().unwrap_or_default().to_string_lossy();
                    let key = f.display().to_string();
                    match (previous.get(&key), now.get(&key)) {
                        _ if views.contains(stem.as_ref()) => {
                            hash("a view of its file reads more than the file's tables")
                        }
                        (_, Some(None)) => {
                            hash("its file has a write-ahead log or cannot be fingerprinted")
                        }
                        (Some(Some(a)), Some(Some(b))) if a == b => Plan::Delta {
                            detect: FILE,
                            feed: None,
                        },
                        _ => hash("its file changed"),
                    }
                }
            };
            (table.clone(), plan)
        })
        .collect())
}

/// Materialize is an offline batch job: unless the operator set them (config file or
/// environment), the target store's block cache is capped at 1 GiB and its memtables at
/// 256 MiB instead of the server's sizes. Memtables set at or above the cap keep the cache as
/// loaded, which already holds them.
pub fn offline_budget(loaded: &crate::config::Loaded) -> Config {
    use crate::config::Source;
    let explicit = |key| {
        matches!(
            loaded.sources.get(key),
            Some(Source::File(_) | Source::Env(_))
        )
    };
    let mut config = loaded.config.clone();
    let memory = &mut config.memory;
    if !explicit("memory.memtables") {
        memory.memtables.0 = memory.memtables.0.min(256 << 20);
    }
    if !explicit("memory.cache") && memory.memtables.0 < 1 << 30 {
        memory.cache.0 = memory.cache.0.min(1 << 30);
    }
    config
}

pub fn materialize(
    config: &Config,
    virtual_name: &str,
    target: &str,
    options: &MaterializeOptions,
) -> Result<Report, String> {
    let started = Instant::now();
    if !(1..=100_000).contains(&options.batch_size) {
        return Err("batch size must be between 1 and 100000".into());
    }
    let run = |bulk| run_once(config, virtual_name, target, options, bulk);
    match run(options.bulk) {
        Ok(report) => Ok(report),
        Err(RunError::Failed(e)) => Err(e),
        // Nothing was written: the same run through transactions.
        Err(RunError::Refused(reason)) => match run(false) {
            Ok(report) => Ok(Report {
                bulk_fallback: Some(reason),
                seconds: started.elapsed().as_secs_f64(),
                ..report
            }),
            Err(RunError::Failed(e) | RunError::Refused(e)) => Err(e),
        },
    }
}

fn run_once(
    config: &Config,
    virtual_name: &str,
    target: &str,
    options: &MaterializeOptions,
    bulk: bool,
) -> Result<Report, RunError> {
    let started = Instant::now();
    let data_dir = &config.server.data_dir;
    let state = state_path(data_dir, virtual_name, target);
    // `read_parquet` expands these as a glob pattern, and DuckDB has no way to escape them.
    if state.to_string_lossy().contains(['*', '?', '[']) {
        return Err(format!(
            "materialize keeps its state in {}, whose path has *, ? or [ (a glob pattern \
             to DuckDB); use a data directory without them",
            state.display()
        )
        .into());
    }
    if brainwire_virtual::catalog::exists(data_dir, target) {
        return Err(format!("{target:?} is a virtual graph, not a stored graph").into());
    }
    let mapping =
        brainwire_virtual::catalog::load_one(data_dir, virtual_name).map_err(|e| e.to_string())?;
    let files = fingerprints(&mapping.source);
    let source = DuckSource::open_with_lists(
        &mapping.source,
        &crate::databases::duck_options(config, crate::databases::CLI_SPILL),
        brainwire_virtual::warehouse::list_columns(&mapping),
    )
    .map_err(src_err)?;
    // One pinned source transaction for the whole run. A warehouse source reads one snapshot
    // too: Redshift one transaction for the run, Databricks every table at the version pinned
    // here.
    let mut stxn = source.begin(None).map_err(src_err)?;
    let warehouse = stxn.warehouse_kind().is_some();
    let delta_pins = if warehouse {
        let names: std::collections::BTreeSet<String> = tables(&mapping)
            .into_iter()
            .map(|(_, t)| source_name(t).to_string())
            .collect();
        let names: Vec<String> = names.into_iter().collect();
        stxn.warehouse_pins(&names).map_err(src_err)?
    } else {
        BTreeMap::new()
    };
    let (snapshot_mark, lake_tables) = lake_identity(&mut stxn, &mapping)?;
    let duckdb = stxn
        .query(
            "SELECT library_version FROM pragma_version()",
            &[],
            &mut |_| Ok(()),
        )
        .map_err(src_err)?;
    let engine = format!(
        "brainwire {} duckdb {}",
        env!("CARGO_PKG_VERSION"),
        duckdb.first().map(|r| text_at(r, 0)).unwrap_or_default()
    );
    let record = SourceRecord {
        engine,
        mapping: serde_json::to_value(&mapping).map_err(|e| e.to_string())?,
        snapshot: stxn.snapshot(),
        snapshot_mark,
        lake_tables,
        files,
        delta_pins,
    };
    let ontology = export::ontology(
        &mapping,
        &export::property_types(&stxn, &mapping).map_err(src_err)?,
    );
    let mut db = open_target(config, target, &ontology)?;
    let catalog = db
        .catalog()
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("graph {target:?} has no ontology"))?;
    check_catalog(&catalog, &mapping, target)?;
    create_private_dir(state.parent().expect("has a parent"))?;
    let marker = marker_path(&state);
    let key = token_key(virtual_name);
    let stored = db.begin().get(Cf::Meta, &key).map_err(|e| e.to_string())?;
    let matches = stored.is_some() && std::fs::read(state.join(TOKEN_FILE)).ok() == stored;
    // A state missing a mapped table cannot say what that table's last run wrote.
    let missing = |t: &str| !state.join(file_of(t)).is_file();
    let complete = mapping
        .nodes
        .iter()
        .map(|n| node_table(&n.label))
        .chain(mapping.edges.iter().map(|e| edge_table(&e.rel_type)))
        .all(|t| !missing(&t));
    let reconcile = options.full || marker.exists() || !state.is_dir() || !matches || !complete;
    if !options.full && !marker.exists() {
        // No state: nothing here is ours. A matching state without a label's table (a newly
        // mapped label): that label's nodes are not ours.
        let unowned = if !state.is_dir() {
            label_with_nodes(
                &db,
                &catalog,
                mapping.nodes.iter().map(|n| n.label.as_str()),
            )?
        } else if matches {
            label_with_nodes(
                &db,
                &catalog,
                mapping
                    .nodes
                    .iter()
                    .map(|n| n.label.as_str())
                    .filter(|l| missing(&node_table(l))),
            )?
        } else {
            None
        };
        if let Some(label) = unowned {
            return Err(format!(
                "graph {target:?} already holds {label} nodes that materialize did not write; \
                 rerun with --full to take them over"
            )
            .into());
        }
    }
    // A first load into labels that hold nothing: the bulk loader, unless it declines.
    let first_load = !options.full && !marker.exists() && !state.is_dir();
    let bulk = if bulk && first_load {
        let labels: Vec<&str> = mapping.nodes.iter().map(|n| n.label.as_str()).collect();
        let rels: Vec<&str> = mapping.edges.iter().map(|e| e.rel_type.as_str()).collect();
        Some(
            db.bulk_loader(&catalog, &labels, &rels, options.bulk_memory)
                .map_err(bulk_err)?,
        )
    } else {
        None
    };
    // This run's state, and its working files; a stopped run's leftovers are discarded.
    let (next, scratch) = (sibling(&state, "next"), sibling(&state, "scratch"));
    for dir in [&next, &scratch] {
        remove_dir(dir)?;
        create_private_dir(dir)?;
    }
    if warehouse {
        // The run's copies of warehouse tables: on disk, not in DuckDB's memory.
        stxn.execute(&format!(
            "COMMIT; ATTACH {} AS {WH_DB}; BEGIN TRANSACTION;",
            lit(&scratch.join("warehouse.duckdb"))
        ))
        .map_err(src_err)?;
    }
    let previous = if reconcile {
        let (dir, work) = (scratch.join("graph"), scratch.join("work"));
        create_private_dir(&dir)?;
        create_private_dir(&work)?;
        graph_state(
            &db,
            &catalog,
            &mapping,
            (&dir, &work),
            &crate::databases::duck_options(config, crate::databases::CLI_SPILL),
        )?;
        dir
    } else {
        state.clone()
    };
    let plans = if reconcile {
        tables(&mapping)
            .into_iter()
            .map(|(t, _)| (t, Plan::Hash(None)))
            .collect()
    } else if !options.feed {
        tables(&mapping)
            .into_iter()
            .map(|(t, _)| (t, Plan::Hash(Some("--no-feed".into()))))
            .collect()
    } else {
        plan(&mut stxn, &mapping, &state, &record)?
    };
    let names = ontology_props(&ontology);
    let mut writer = Writer {
        db: &db,
        marker: &marker,
        marker_created: false,
        bulk,
    };
    let mut run = Run {
        stxn: &mut stxn,
        mapping: &mapping,
        catalog: &catalog,
        batch: options.batch_size,
        names: &names,
        previous: &previous,
        next: &next,
        scratch: &scratch,
        plans: &plans,
        ordered: !reconcile,
        moved: HashSet::new(),
        reports: BTreeMap::new(),
        copies: warehouse.then(|| (warehouse_columns(&tables(&mapping)), HashSet::new())),
    };
    run.nodes(&mut writer)?;
    run.edges(&mut writer)?;
    run.delete_nodes(&mut writer)?;
    let reports = run.reports;
    if warehouse {
        stxn.execute(&format!("COMMIT; DETACH {WH_DB}; BEGIN TRANSACTION;"))
            .map_err(src_err)?;
    }
    drop(stxn);
    remove_dir(&scratch)?;
    // The run's last transaction; its marker also covers the swap below, which is not atomic.
    let token = uuid::Uuid::new_v4().to_string().into_bytes();
    std::fs::write(next.join(TOKEN_FILE), &token).map_err(|e| format!("materialize state: {e}"))?;
    let record = serde_json::to_vec(&record).map_err(|e| e.to_string())?;
    std::fs::write(next.join(SOURCE_FILE), record)
        .map_err(|e| format!("materialize state: {e}"))?;
    let Writer {
        marker_created,
        bulk,
        ..
    } = writer;
    let mode = match bulk {
        Some(load) => {
            let prepared = load.finish().map_err(bulk_err)?;
            create_marker(&marker)?;
            db.publish_bulk(prepared).map_err(bulk_err)?;
            "bulk"
        }
        None => "transactional",
    };
    let mut writer = Writer {
        db: &db,
        marker: &marker,
        marker_created: marker_created || mode == "bulk",
        bulk: None,
    };
    writer.commit(|txn| {
        txn.put(Cf::Meta, key, token);
        Ok(())
    })?;
    seal_files(&next)?;
    remove_dir(&state)?;
    std::fs::rename(&next, &state).map_err(|e| format!("materialize state: {e}"))?;
    remove_marker(&marker)?;
    Ok(Report {
        mode,
        bulk_fallback: None,
        tables: reports,
        seconds: started.elapsed().as_secs_f64(),
    })
}

/// A diff row whose relationship is written anew (a new id): a new key, or new endpoints.
const MOVED: &str = "old_key IS NULL OR source IS DISTINCT FROM old_source \
                     OR target IS DISTINCT FROM old_target";

/// Streams the changed rows of `t` (the keys of `diff`) from `relation` (the mapped table when
/// `None`) to `f`. In a run that does not reconcile, the rows that take a new id (`fresh`, a
/// condition on the diff) come first, in key order and then source order, so a feed run and a
/// hashing run of the same changes give them the same ids; the others follow in source order,
/// which keeps the store's writes close together (key order measured about 2 s slower on
/// 110,000 updates). A first load or a reconciling run streams in source order, with no join
/// when every key changed. Either way a key that repeats keeps its last row.
fn changed_rows(
    stxn: &mut SourceTxn,
    t: Table<'_>,
    relation: Option<&str>,
    (diff, fresh): (&str, &str),
    (ordered, all_changed): (bool, bool),
    f: &mut dyn FnMut(FullRow) -> Result<(), String>,
) -> Result<(), String> {
    let only = format!("(SELECT key FROM {diff} WHERE key IS NOT NULL)");
    if !ordered {
        // Source order only where it decides something: a key that repeats keeps its last row.
        let repeats = count(
            stxn,
            &format!("SELECT count(key) - count(DISTINCT key) FROM {diff}"),
        )? > 0;
        let order = if repeats { Order::Scan } else { Order::Any };
        let only = (!all_changed || relation.is_some()).then_some(only.as_str());
        return export::full_rows_from(stxn, t, relation, only, order, f);
    }
    // The changed rows once, numbered in source order at the scan, then read twice: a key that
    // repeats keeps its last row, as a first load does.
    let rows = export::rows_sql(stxn, t, relation, &only).map_err(src_err)?;
    stxn.execute(&format!(
        "CREATE OR REPLACE TEMP TABLE bw_changed AS {rows}"
    ))
    .map_err(src_err)?;
    let part = |c: String| format!("(SELECT key FROM {diff} WHERE key IS NOT NULL AND {c})");
    for (keys, sorted) in [
        (part(format!("({fresh})")), true),
        (part(format!("NOT coalesce(({fresh}), false)")), false),
    ] {
        export::full_rows_from(
            stxn,
            t,
            Some("bw_changed"),
            Some(&keys),
            Order::Column("bw_ord", sorted),
            f,
        )?;
    }
    stxn.execute("DROP TABLE bw_changed").map_err(src_err)
}

/// A warehouse run's copies: the columns read from each table, and the tables copied so far.
type Copies = (BTreeMap<String, Vec<String>>, HashSet<String>);

struct Run<'a> {
    stxn: &'a mut SourceTxn,
    mapping: &'a VirtualMapping,
    catalog: &'a Catalog,
    batch: usize,
    names: &'a HashMap<String, Vec<String>>,
    /// The last run's state directory (or the graph's own, when reconciling).
    previous: &'a Path,
    /// This run's state directory.
    next: &'a Path,
    scratch: &'a Path,
    /// By table (`node:Label`, `edge:TYPE`).
    plans: &'a BTreeMap<String, Plan>,
    /// Rows that take a new id go to the store first, in key order: every run that does not
    /// reconcile (see `changed_rows`).
    ordered: bool,
    /// Labels that gained or lost keys in this run.
    moved: HashSet<String>,
    /// By label or relationship type.
    reports: BTreeMap<String, TableReport>,
    /// A warehouse source: the columns read from each table, and the tables copied so far.
    copies: Option<Copies>,
}

impl Run<'_> {
    /// A warehouse table is read from the run's copy of it, made on its first use at the run's
    /// snapshot. A table whose plan is the change feed is never copied, unless its edges need
    /// rows the feed did not touch.
    fn source(&mut self, t: Table<'_>) -> Result<(), String> {
        let Some((columns, done)) = self.copies.as_mut() else {
            return Ok(());
        };
        let name = source_name(t);
        if !done.insert(name.to_string()) {
            return Ok(());
        }
        let dest = format!("{WH_DB}.main.\"{}\"", name.replace('"', "\"\""));
        self.stxn
            .warehouse_copy(name, &columns[name], &dest)
            .map_err(src_err)?;
        #[cfg(test)]
        if let Some(hook) = AFTER_FIRST_COPY.with(|h| h.borrow_mut().take()) {
            hook();
        }
        Ok(())
    }

    fn current_of(&self, table: &str) -> PathBuf {
        self.next.join(file_of(table))
    }

    fn diff_of(&self, table: &str) -> PathBuf {
        self.scratch.join(format!("diff-{}", file_of(table)))
    }

    /// Joins this run's keys of `table` with the last run's and writes every key that is new,
    /// gone or whose hash differs to a scratch file, old and current side by side: `old_key,
    /// old_source, old_target, key, source, target` (a side is NULL where the key is absent).
    /// Returns how many current keys changed, and the file.
    fn diff(&mut self, table: &str) -> Result<(u64, String), String> {
        // Every mapped table has one: a run reconciles when the state misses any.
        let previous = scan(&self.previous.join(file_of(table)));
        let query = format!(
            "SELECT p.key AS old_key, p.source AS old_source, p.target AS old_target, \
             c.key AS key, c.source AS source, c.target AS target \
             FROM {previous} AS p FULL JOIN {} AS c ON p.key = c.key \
             WHERE p.key IS NULL OR c.key IS NULL OR p.hash IS DISTINCT FROM c.hash",
            scan(&self.current_of(table))
        );
        let file = self.diff_of(table);
        copy(self.stxn, &query, &file)?;
        let diff = scan(&file);
        let changed = count(
            self.stxn,
            &format!("SELECT count(DISTINCT key) FROM {diff}"),
        )?;
        Ok((changed, diff))
    }

    /// A table whose keys did not change: the last run's state files, linked into this run's,
    /// and an empty diff. Returns the kept keys and the dangling rows.
    fn carry(&mut self, table: &str) -> Result<(u64, u64), String> {
        for f in state_files(table) {
            let (from, to) = (self.previous.join(&f), self.next.join(&f));
            if std::fs::hard_link(&from, &to).is_err() {
                std::fs::copy(&from, &to).map_err(|e| format!("materialize state: {e}"))?;
            }
        }
        let none = "NULL::VARCHAR";
        copy(
            self.stxn,
            &format!(
                "SELECT {none} AS old_key, {none} AS old_source, {none} AS old_target, \
                 {none} AS key, {none} AS source, {none} AS target WHERE false"
            ),
            &self.diff_of(table),
        )?;
        let rows = |f: String| format!("SELECT count(*) FROM {}", scan(&self.next.join(f)));
        let kept = count(self.stxn, &rows(file_of(table)))?;
        let dangling = if table.starts_with("edge:") {
            count(self.stxn, &rows(dangling_of(table)))?
        } else {
            0
        };
        Ok((kept, dangling))
    }

    /// The report's detection fields for a table.
    fn report_of(&self, table: &str, carried: bool) -> TableReport {
        let (change_detection, reason) = match &self.plans[table] {
            Plan::Hash(why) => ("hash", why.clone()),
            Plan::Delta { detect, .. } => (*detect, None),
        };
        let skipped = carried.then_some(if change_detection == FILE {
            "file unchanged"
        } else {
            "no changes"
        });
        TableReport {
            change_detection,
            skipped,
            reason,
            ..TableReport::default()
        }
    }

    /// The SQL of this run's keys of a table that has a feed: the last run's (`files` of the
    /// state) without the touched keys, and the touched keys' rows now.
    fn delta_keys(&self, table: &str, i: usize) -> String {
        format!(
            "SELECT key, hash, source, target FROM {} WHERE key NOT IN (SELECT key FROM bw_keys_{i}) \
             UNION ALL SELECT key, hash, source, target FROM bw_cur_{i}",
            scan_all(self.previous, &state_files(table))
        )
    }

    /// Upserts new and changed nodes and writes each label's current keys.
    fn nodes(&mut self, w: &mut Writer) -> Result<(), RunError> {
        for v in &self.mapping.nodes {
            let table = node_table(&v.label);
            let feed = match &self.plans[&table] {
                Plan::Delta { feed: None, .. } => {
                    let (kept, _) = self.carry(&table)?;
                    let mut report = self.report_of(&table, true);
                    report.unchanged = kept;
                    self.reports.insert(v.label.clone(), report);
                    continue;
                }
                Plan::Delta { feed: Some(i), .. } => Some(*i),
                Plan::Hash(_) => None,
            };
            if feed.is_none() {
                self.source(Table::Vertex(v))?;
            }
            let keys = match feed {
                Some(i) => self.delta_keys(&table, i),
                None => export::keys_sql(self.stxn, Table::Vertex(v)).map_err(src_err)?,
            };
            let current = copy(self.stxn, &keys, &self.current_of(&table))?;
            let (changed, diff) = self.diff(&table)?;
            let presence =
                format!("SELECT count(*) FROM {diff} WHERE old_key IS NULL OR key IS NULL");
            if count(self.stxn, &presence)? > 0 {
                self.moved.insert(v.label.clone());
            }
            let only = format!("(SELECT key FROM {diff} WHERE key IS NOT NULL)");
            let mut report = TableReport {
                unchanged: current.saturating_sub(changed),
                ..self.report_of(&table, false)
            };
            let governed = self.mapping.governed && v.acl.is_some();
            let names = &self.names[&table];
            let rows = feed.map(|i| format!("bw_rows_{i}"));
            let ordered = self.ordered;
            if let (true, Some(load)) = (changed > 0, w.bulk.as_mut()) {
                // The transactional branch's scan, so rows (and ids) come in the same order.
                let only = (changed < current).then_some(only.as_str());
                let repeated = repeated_keys(self.stxn, &self.current_of(&table))?;
                let order = scan_order(&repeated);
                report.upserted = pipeline(
                    load,
                    |push| {
                        export::full_rows_from(self.stxn, Table::Vertex(v), None, only, order, push)
                    },
                    |load, rows| {
                        let rows: Vec<_> = rows
                            .into_iter()
                            .map(|row| {
                                let acl = row.acl.filter(|_| governed);
                                (row.key, with_nulls(names, row.props), acl)
                            })
                            .collect();
                        let rows = rows.iter().map(|(key, props, acl)| NodeRow {
                            key,
                            props,
                            acl: acl.clone(),
                            repeated: repeated.contains(key),
                        });
                        let batch = load.reader().nodes(&v.label, rows);
                        load.add_nodes(batch).1
                    },
                )?;
            } else if changed > 0 {
                in_batches(
                    self.batch,
                    |push| {
                        changed_rows(
                            self.stxn,
                            Table::Vertex(v),
                            rows.as_deref(),
                            (&diff, "old_key IS NULL"),
                            (ordered, changed == current),
                            push,
                        )
                    },
                    |full| {
                        #[cfg(test)]
                        FULL_ROWS.with(|c| c.set(c.get() + full.len() as u64));
                        report.upserted += full.len() as u64;
                        w.commit(|txn| {
                            for row in full {
                                let props = with_nulls(names, row.props);
                                let id = store::merge_node(
                                    txn,
                                    self.catalog,
                                    &v.label,
                                    &row.key,
                                    &props,
                                )
                                .map_err(graph_err)?;
                                if governed {
                                    match &row.acl {
                                        Some(acl) => store::set_node_acl(txn, id, acl),
                                        None => store::clear_node_acl(txn, id),
                                    }
                                    .map_err(graph_err)?;
                                }
                            }
                            Ok(())
                        })
                    },
                )?;
            }
            self.reports.insert(v.label.clone(), report);
        }
        Ok(())
    }

    /// Deletes removed and moved relationships, then upserts new and changed ones. A row whose
    /// endpoint is NULL or not a current node is dangling: skipped, and deleted if written before.
    fn edges(&mut self, w: &mut Writer) -> Result<(), RunError> {
        for e in &self.mapping.edges {
            let table = edge_table(&e.rel_type);
            let (sl, tl) = (e.source.label.as_str(), e.target.label.as_str());
            if matches!(self.plans[&table], Plan::Hash(_)) {
                self.source(Table::Edge(e))?;
            }
            // Every keyed row, as the source has them or as the state and the feed give them.
            let (keys, feed) = match &self.plans[&table] {
                Plan::Hash(_) => (
                    export::keys_sql(self.stxn, Table::Edge(e)).map_err(src_err)?,
                    None,
                ),
                Plan::Delta { feed: Some(i), .. } => (self.delta_keys(&table, *i), Some(*i)),
                // Untouched, and so are its endpoints' key sets: nothing to read.
                Plan::Delta { feed: None, .. }
                    if !self.moved.contains(sl) && !self.moved.contains(tl) =>
                {
                    let (kept, dangling) = self.carry(&table)?;
                    let mut report = self.report_of(&table, true);
                    (report.unchanged, report.dangling) = (kept, dangling);
                    self.reports.insert(e.rel_type.clone(), report);
                    continue;
                }
                Plan::Delta { feed: None, .. } => (
                    format!(
                        "SELECT key, hash, source, target FROM {}",
                        scan_all(self.previous, &state_files(&table))
                    ),
                    None,
                ),
            };
            let mut report = self.report_of(&table, false);
            // Those whose endpoints are both current nodes are kept; the others are dangling.
            let both = format!(
                "k.source IN (SELECT key FROM {}) AND k.target IN (SELECT key FROM {})",
                scan(&self.current_of(&node_table(sl))),
                scan(&self.current_of(&node_table(tl)))
            );
            let kept = copy(
                self.stxn,
                &format!("SELECT * FROM ({keys}) AS k WHERE {both}"),
                &self.current_of(&table),
            )?;
            report.dangling = copy(
                self.stxn,
                &format!("SELECT * FROM ({keys}) AS k WHERE NOT coalesce({both}, false)"),
                &self.next.join(dangling_of(&table)),
            )?;
            let (changed, diff) = self.diff(&table)?;
            // Written before, and now gone, dangling or moved: (source, target, key, gone).
            let stale = format!(
                "SELECT old_source, old_target, old_key, key IS NULL FROM {diff} \
                     WHERE old_source IS NOT NULL AND old_target IS NOT NULL \
                     AND (key IS NULL OR source IS DISTINCT FROM old_source \
                     OR target IS DISTINCT FROM old_target)"
            );
            in_batches(
                self.batch,
                |push| self.stxn.for_each(&stale, &[], push),
                |chunk| {
                    w.commit(|txn| {
                        for row in &chunk {
                            let (s, t, key) = (text_at(row, 0), text_at(row, 1), text_at(row, 2));
                            let gone = matches!(row.get(3), Some(Value::Bool(true)));
                            let deleted = delete_keyed_edge(
                                txn,
                                self.catalog,
                                &e.rel_type,
                                (sl, &s),
                                (tl, &t),
                                &key,
                            )?;
                            if deleted && gone {
                                report.deleted += 1;
                            }
                        }
                        Ok(())
                    })
                },
            )?;
            let only = format!("(SELECT key FROM {diff} WHERE key IS NOT NULL)");
            report.unchanged = kept.saturating_sub(changed);
            // A feed's changed rows are in `bw_rows_i`, except rows it did not touch that are
            // no longer dangling: those are read from the source with them.
            let rows = match feed {
                Some(i) if changed > 0 => {
                    let back = format!(
                        "(SELECT key FROM {diff} WHERE key IS NOT NULL \
                         AND key NOT IN (SELECT key FROM bw_keys_{i}))"
                    );
                    if count(self.stxn, &format!("SELECT count(*) FROM {back}"))? > 0 {
                        self.source(Table::Edge(e))?;
                        let source = export::rows_sql(self.stxn, Table::Edge(e), None, &back)
                            .map_err(src_err)?;
                        self.stxn
                            .execute(&format!(
                                "CREATE OR REPLACE TEMP TABLE bw_back_{i} AS \
                                 SELECT * FROM bw_rows_{i} \
                                 UNION ALL SELECT * EXCLUDE (bw_ord) FROM ({source})"
                            ))
                            .map_err(src_err)?;
                        Some(format!("bw_back_{i}"))
                    } else {
                        Some(format!("bw_rows_{i}"))
                    }
                }
                // Rows come from the mapped table: on a warehouse, a table without a commit of
                // its own (an endpoint label moved) has no copy yet.
                _ => {
                    if changed > 0 {
                        self.source(Table::Edge(e))?;
                    }
                    None
                }
            };
            let names = &self.names[&table];
            let ordered = self.ordered;
            let db = w.db;
            if let (true, Some(load)) = (changed > 0, w.bulk.as_mut()) {
                let repeated = repeated_keys(self.stxn, &self.current_of(&table))?;
                let order = scan_order(&repeated);
                report.upserted = pipeline(
                    load,
                    |push| {
                        export::full_rows_from(
                            self.stxn,
                            Table::Edge(e),
                            None,
                            Some(&only),
                            order,
                            push,
                        )
                    },
                    |load, rows| {
                        let rows: Vec<_> = rows
                            .into_iter()
                            .map(|row| {
                                let again = repeated.contains(&row.key);
                                let mut props = with_nulls(names, row.props);
                                props.insert("edge_key".into(), Value::Str(row.key));
                                let ends = (row.source, row.target);
                                (
                                    ends.0.unwrap_or_default(),
                                    ends.1.unwrap_or_default(),
                                    props,
                                    again,
                                )
                            })
                            .collect();
                        let rows: Vec<_> = rows
                            .iter()
                            .map(|(src, dst, props, repeated)| EdgeRow {
                                src,
                                dst,
                                props,
                                repeated: *repeated,
                            })
                            .collect();
                        load.edges(db, &e.rel_type, (sl, tl), &rows)
                    },
                )?;
            } else if changed > 0 {
                in_batches(
                    self.batch,
                    |push| {
                        changed_rows(
                            self.stxn,
                            Table::Edge(e),
                            rows.as_deref(),
                            (&diff, MOVED),
                            (ordered, false),
                            push,
                        )
                    },
                    |full| {
                        #[cfg(test)]
                        FULL_ROWS.with(|c| c.set(c.get() + full.len() as u64));
                        report.upserted += full.len() as u64;
                        w.commit(|txn| {
                            for row in full {
                                let find = |label: &str, key: &Option<String>| {
                                    let key = key.as_deref().unwrap_or_default();
                                    let ty = self.catalog.node_type(label).expect("checked").id;
                                    store::find_typed_entity_id(txn, key, ty)
                                        .map_err(graph_err)?
                                        .ok_or_else(|| {
                                            format!(
                                                "node {label} {key:?} is missing from the graph; \
                                             rerun with --full"
                                            )
                                        })
                                };
                                let (src, dst) = (find(sl, &row.source)?, find(tl, &row.target)?);
                                let mut props = with_nulls(names, row.props);
                                props.insert("edge_key".into(), Value::Str(row.key));
                                store::merge_keyed_edge::<store::GraphError>(
                                    txn,
                                    self.catalog,
                                    src,
                                    &e.rel_type,
                                    dst,
                                    false,
                                    &props,
                                    |_| Ok(()),
                                )
                                .map_err(graph_err)?;
                            }
                            Ok(())
                        })
                    },
                )?;
            }
            self.reports.insert(e.rel_type.clone(), report);
        }
        Ok(())
    }

    /// Deletes nodes whose keys left the source: those of the last run's state (or, when
    /// reconciling, of the graph) that are not current.
    fn delete_nodes(&mut self, w: &mut Writer) -> Result<(), String> {
        for v in &self.mapping.nodes {
            let table = node_table(&v.label);
            let ty = self.catalog.node_type(&v.label).expect("checked").id;
            let diff = self.scratch.join(format!("diff-{}", file_of(&table)));
            let gone = format!("SELECT old_key FROM {} WHERE key IS NULL", scan(&diff));
            let mut deleted = 0;
            in_batches(
                self.batch,
                |push| self.stxn.for_each(&gone, &[], push),
                |chunk| {
                    w.commit(|txn| {
                        for row in &chunk {
                            if let Some(id) = store::find_typed_entity_id(txn, &text_at(row, 0), ty)
                                .map_err(graph_err)?
                            {
                                store::detach_delete(txn, id).map_err(graph_err)?;
                                deleted += 1;
                            }
                        }
                        Ok(())
                    })
                },
            )?;
            self.reports.entry(v.label.clone()).or_default().deleted += deleted;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_core::acl::NodeAcl;

    const SETUP: &str = "
        CREATE TABLE customers(id VARCHAR, name VARCHAR, city VARCHAR, acl VARCHAR[]);
        INSERT INTO customers VALUES ('c1','Ann','Rio',['user:a']), ('c2','Bob','Lima',['user:b']),
            ('c3','Cy',NULL,NULL);
        CREATE TABLE products(sku VARCHAR, title VARCHAR, acl VARCHAR[]);
        INSERT INTO products VALUES ('p1','Anvil',['user:a']), ('p2','Bolt',['user:b']);
        CREATE TABLE bought(line BIGINT, customer VARCHAR, sku VARCHAR, qty BIGINT);
        INSERT INTO bought VALUES (1,'c1','p1',5), (2,'c2','p1',1), (3,'c2','p2',NULL),
            (4,NULL,'p1',1);
    ";

    const MAPPING: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
     "governed":true,
     "nodes":[
      {"label":"Customer","table":"customers","key":["id"],
       "properties":{"name":"name","city":"city"},"acl":{"allow":"acl"}},
      {"label":"Product","table":"products","key":["sku"],"properties":{"title":"title"},
       "acl":{"allow":"acl"}}],
     "edges":[{"type":"BOUGHT","table":"bought","key":["line"],
       "source":{"label":"Customer","columns":["customer"]},
       "target":{"label":"Product","columns":["sku"]},
       "properties":{"qty":"qty"}}]}"#;

    struct Fx {
        config: Config,
        source: PathBuf,
        _dir: tempfile::TempDir,
    }

    fn fixture() -> Fx {
        fixture_of(SETUP, MAPPING)
    }

    /// A source built by `setup`, mapped as the virtual graph `shop`.
    fn fixture_of(setup: &str, mapping: &str) -> Fx {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("shop.duckdb");
        exec(&source, setup);
        let mut config = Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let json = mapping.replace("PATH", &source.display().to_string());
        brainwire_virtual::catalog::save(
            &config.server.data_dir,
            "shop",
            &VirtualMapping::from_json(&json).unwrap(),
        )
        .unwrap();
        Fx {
            config,
            source,
            _dir: dir,
        }
    }

    fn exec(path: &Path, sql: &str) {
        duckdb::Connection::open(path)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    fn opts(full: bool, batch_size: usize) -> MaterializeOptions {
        MaterializeOptions {
            full,
            batch_size,
            bulk: true,
            bulk_memory: brainwire_store::bulk::DEFAULT_BUDGET,
            feed: true,
        }
    }

    fn run_into(fx: &Fx, target: &str, full: bool, batch_size: usize) -> Result<Report, String> {
        materialize(&fx.config, "shop", target, &opts(full, batch_size))
    }

    fn run(fx: &Fx) -> Report {
        run_into(fx, "mat", false, 2000).unwrap()
    }

    fn counts(r: &Report, table: &str) -> (u64, u64, u64, u64) {
        let t = &r.tables[table];
        (t.upserted, t.deleted, t.unchanged, t.dangling)
    }

    type Props = BTreeMap<String, Value>;

    #[derive(Debug, PartialEq)]
    struct Graph {
        /// (label, entity_id) → properties and ACL.
        nodes: BTreeMap<(String, String), (Props, Option<NodeAcl>)>,
        /// (edge_key, source entity_id, target entity_id, properties), sorted.
        edges: Vec<(String, String, String, Props)>,
    }

    fn graph(fx: &Fx, target: &str) -> Graph {
        let db = Databases::open_existing(&fx.config, target).unwrap();
        let catalog = db.catalog().unwrap().unwrap();
        let txn = db.begin();
        let mut nodes = BTreeMap::new();
        let mut edges = Vec::new();
        for ty in &catalog.node_types {
            for id in store::nodes_of_type(&txn, ty.id).unwrap() {
                let rec = store::get_node(&txn, id).unwrap().unwrap();
                let mut props = rec.row.extra.clone();
                for c in &ty.columns {
                    if let Some(v) = rec.row.columns.get(&c.id) {
                        props.insert(c.name.clone(), v.clone());
                    }
                }
                let acl = store::get_node_acl(&txn, id).unwrap();
                nodes.insert((ty.label.clone(), rec.entity_id.clone()), (props, acl));
                for e in store::out_edges(&txn, id).unwrap() {
                    let et = catalog
                        .edge_types
                        .iter()
                        .find(|t| t.id == e.edge_type)
                        .unwrap();
                    let row = store::edge_row_with_control::<store::GraphError>(
                        &txn,
                        (id, e.edge_type, e.other, e.id),
                        |_| Ok(()),
                    )
                    .unwrap()
                    .unwrap();
                    let mut props: Props = row.extra.clone();
                    for c in &et.columns {
                        if let Some(v) = row.columns.get(&c.id) {
                            props.insert(c.name.clone(), v.clone());
                        }
                    }
                    let Some(Value::Str(key)) = props.remove("edge_key") else {
                        panic!("edge without edge_key")
                    };
                    let dst = store::get_node(&txn, e.other).unwrap().unwrap().entity_id;
                    edges.push((key, rec.entity_id.clone(), dst, props));
                }
            }
        }
        edges.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        Graph { nodes, edges }
    }

    fn node(g: &Graph, label: &str, key: &str) -> (Props, Option<NodeAcl>) {
        g.nodes[&(label.to_string(), key.to_string())].clone()
    }

    fn ends(g: &Graph) -> Vec<(String, String, String)> {
        g.edges
            .iter()
            .map(|(k, s, t, _)| (k.clone(), s.clone(), t.clone()))
            .collect()
    }

    fn set(items: &[(&str, &str, &str)]) -> Vec<(String, String, String)> {
        items
            .iter()
            .map(|(a, b, c)| (a.to_string(), b.to_string(), c.to_string()))
            .collect()
    }

    fn s(v: &str) -> Value {
        Value::Str(v.into())
    }

    #[test]
    fn a_first_run_loads_every_row() {
        let fx = fixture();
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (3, 0, 0, 0));
        assert_eq!(counts(&r, "Product"), (2, 0, 0, 0));
        assert_eq!(counts(&r, "BOUGHT"), (3, 0, 0, 1));
        let g = graph(&fx, "mat");
        assert_eq!(g.nodes.len(), 5);
        let (props, acl) = node(&g, "Customer", "c1");
        assert_eq!(
            props,
            Props::from([
                ("id".into(), s("c1")),
                ("name".into(), s("Ann")),
                ("city".into(), s("Rio"))
            ])
        );
        assert_eq!(acl.unwrap().allow, vec!["user:a".to_string()]);
        assert_eq!(node(&g, "Customer", "c3").1, None);
        assert_eq!(
            ends(&g),
            set(&[("1", "c1", "p1"), ("2", "c2", "p1"), ("3", "c2", "p2")])
        );
        assert_eq!(g.edges[0].3.get("qty"), Some(&Value::Int(5)));
        assert!(!g.edges[2].3.contains_key("qty"));
    }

    #[test]
    fn a_run_without_changes_writes_nothing() {
        let fx = fixture();
        run(&fx);
        let before = graph(&fx, "mat");
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (0, 0, 3, 0));
        assert_eq!(counts(&r, "Product"), (0, 0, 2, 0));
        assert_eq!(counts(&r, "BOUGHT"), (0, 0, 3, 1));
        assert_eq!(graph(&fx, "mat"), before);
    }

    #[test]
    fn a_property_set_to_null_is_removed() {
        let fx = fixture();
        run(&fx);
        exec(
            &fx.source,
            "UPDATE customers SET city = NULL, acl = NULL WHERE id = 'c1'",
        );
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (1, 0, 2, 0));
        let (props, acl) = node(&graph(&fx, "mat"), "Customer", "c1");
        assert!(!props.contains_key("city"), "{props:?}");
        assert_eq!(props["name"], s("Ann"));
        assert_eq!(acl, None, "an ACL that became NULL is removed");
    }

    #[test]
    fn a_moved_edge_is_deleted_and_recreated() {
        let fx = fixture();
        run(&fx);
        exec(&fx.source, "UPDATE bought SET sku = 'p2' WHERE line = 1");
        let r = run(&fx);
        assert_eq!(counts(&r, "BOUGHT"), (1, 0, 2, 1));
        assert_eq!(
            ends(&graph(&fx, "mat")),
            set(&[("1", "c1", "p2"), ("2", "c2", "p1"), ("3", "c2", "p2")])
        );
    }

    #[test]
    fn edges_of_a_deleted_node_are_dangling_not_fatal() {
        let fx = fixture();
        run(&fx);
        exec(&fx.source, "DELETE FROM customers WHERE id = 'c2'");
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (0, 1, 2, 0));
        assert_eq!(counts(&r, "BOUGHT"), (0, 2, 1, 3));
        let g = graph(&fx, "mat");
        assert!(!g.nodes.contains_key(&("Customer".into(), "c2".into())));
        assert_eq!(ends(&g), set(&[("1", "c1", "p1")]));
        // The dangling rows stay out on the next run too.
        let r = run(&fx);
        assert_eq!(counts(&r, "BOUGHT"), (0, 0, 1, 3));
    }

    #[test]
    fn a_run_interrupted_before_the_state_file_converges_on_the_next_run() {
        let fx = fixture();
        run(&fx);
        exec(
            &fx.source,
            "UPDATE customers SET name = name || '!';
             DELETE FROM products WHERE sku = 'p2';
             UPDATE bought SET customer = 'c3' WHERE line = 2;
             INSERT INTO customers VALUES ('c4','Di','Oslo',['user:d']);",
        );
        STOP_AFTER_FIRST_BATCH.with(|s| s.set(true));
        let stopped = run_into(&fx, "mat", false, 1);
        assert_eq!(stopped.unwrap_err(), "stopped by the test hook");
        run(&fx);
        run_into(&fx, "fresh", false, 2000).unwrap();
        let (g, fresh) = (graph(&fx, "mat"), graph(&fx, "fresh"));
        assert_eq!(g, fresh);
        assert_eq!(ends(&g), set(&[("1", "c1", "p1"), ("2", "c3", "p1")]));
        assert_eq!(node(&g, "Customer", "c1").0["name"], s("Ann!"));
        // Converged: the run after reports nothing to write.
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (0, 0, 4, 0));
    }

    #[test]
    fn full_deletes_keys_missing_from_the_source() {
        let fx = fixture();
        run(&fx);
        {
            let db = Databases::open_existing(&fx.config, "mat").unwrap();
            let catalog = db.catalog().unwrap().unwrap();
            let mut txn = db.begin();
            store::merge_node(&mut txn, &catalog, "Customer", "stray", &Props::new()).unwrap();
            txn.commit().unwrap();
        }
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (0, 0, 3, 0));
        assert!(graph(&fx, "mat")
            .nodes
            .contains_key(&("Customer".into(), "stray".into())));
        let r = run_into(&fx, "mat", true, 2000).unwrap();
        assert_eq!(counts(&r, "Customer"), (3, 1, 0, 0));
        let g = graph(&fx, "mat");
        assert!(!g.nodes.contains_key(&("Customer".into(), "stray".into())));
        assert_eq!(g.nodes.len(), 5);
    }

    #[test]
    fn a_first_run_refuses_a_graph_it_did_not_write() {
        let fx = fixture();
        run(&fx);
        // A graph holding a mapped-label node but no state: not ours.
        let other = run_into(&fx, "other", false, 2000);
        assert!(other.is_ok());
        let state = state_path(&fx.config.server.data_dir, "shop", "other");
        std::fs::remove_dir_all(&state).unwrap();
        {
            let db = Databases::open_existing(&fx.config, "other").unwrap();
            let catalog = db.catalog().unwrap().unwrap();
            let mut txn = db.begin();
            store::merge_node(&mut txn, &catalog, "Customer", "stray", &Props::new()).unwrap();
            txn.commit().unwrap();
        }
        let err = run_into(&fx, "other", false, 2000).unwrap_err();
        assert!(err.contains("--full"), "{err}");
        let r = run_into(&fx, "other", true, 2000).unwrap();
        assert_eq!(counts(&r, "Customer"), (3, 1, 0, 0));
        assert!(!graph(&fx, "other")
            .nodes
            .contains_key(&("Customer".into(), "stray".into())));
    }

    #[test]
    fn the_marker_is_gone_after_a_complete_run() {
        let fx = fixture();
        run(&fx);
        let state = state_path(&fx.config.server.data_dir, "shop", "mat");
        assert!(state.exists());
        assert!(!marker_path(&state).exists());
    }

    #[cfg(unix)]
    #[test]
    fn the_state_directory_and_file_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let fx = fixture();
        let state = state_path(&fx.config.server.data_dir, "shop", "mat");
        let dir = state.parent().unwrap();
        std::fs::create_dir_all(dir).unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        run(&fx);
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(dir), 0o700);
        assert_eq!(mode(&state), 0o700);
        let files: Vec<_> = std::fs::read_dir(&state)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(
            files.len(),
            6,
            "one file per mapped table, the dangling rows, the token and the source record"
        );
        for f in files {
            assert_eq!(mode(&f), 0o600, "{}", f.display());
        }
        // The marker is private as well while a run is stopped.
        exec(&fx.source, "UPDATE customers SET name = name || '!'");
        STOP_AFTER_FIRST_BATCH.with(|s| s.set(true));
        run_into(&fx, "mat", false, 1).unwrap_err();
        assert_eq!(mode(&marker_path(&state)), 0o600);
    }

    #[test]
    fn an_edge_endpoint_missing_from_the_graph_suggests_full() {
        let fx = fixture();
        run(&fx);
        {
            let db = Databases::open_existing(&fx.config, "mat").unwrap();
            let catalog = db.catalog().unwrap().unwrap();
            let mut txn = db.begin();
            let ty = catalog.node_type("Product").unwrap().id;
            let id = store::find_typed_entity_id(&txn, "p1", ty)
                .unwrap()
                .unwrap();
            store::detach_delete(&mut txn, id).unwrap();
            txn.commit().unwrap();
        }
        exec(&fx.source, "UPDATE bought SET qty = 9 WHERE line = 1");
        let err = run_into(&fx, "mat", false, 2000).unwrap_err();
        assert!(err.contains("--full"), "{err}");
        run_into(&fx, "mat", true, 2000).unwrap();
        assert_eq!(graph(&fx, "mat").edges.len(), 3);
    }

    #[test]
    fn a_large_table_fits_a_small_source_memory_and_no_change_reads_no_rows() {
        let fx = fixture();
        exec(
            &fx.source,
            "INSERT INTO customers SELECT 'x' || i, 'name ' || i, 'city', ['user:a', 'user:' || i]
             FROM range(50000) AS r(i);
             INSERT INTO bought SELECT 100 + i, 'x' || i, 'p1', i FROM range(50000) AS r(i);",
        );
        let mut config = fx.config.clone();
        config.server.virtual_duckdb_memory_mib = 64;
        let go = || {
            FULL_ROWS.with(|c| c.set(0));
            let r = materialize(&config, "shop", "mat", &opts(false, 2000)).unwrap();
            (r, FULL_ROWS.with(|c| c.get()))
        };
        let (r, read) = go();
        assert_eq!(counts(&r, "Customer"), (50_003, 0, 0, 0));
        assert_eq!(counts(&r, "BOUGHT"), (50_003, 0, 0, 1));
        assert_eq!(read, 50_003 + 2 + 50_003);
        let (r, read) = go();
        assert_eq!(counts(&r, "Customer"), (0, 0, 50_003, 0));
        assert_eq!(counts(&r, "BOUGHT"), (0, 0, 50_003, 1));
        assert_eq!(read, 0, "a run without changes reads no full rows");
        exec(
            &fx.source,
            "UPDATE customers SET city = 'moved' WHERE id = 'x7'",
        );
        let (r, read) = go();
        assert_eq!(counts(&r, "Customer"), (1, 0, 50_002, 0));
        assert_eq!(read, 1);
    }

    #[test]
    fn a_data_directory_with_glob_characters_is_refused() {
        let fx = fixture();
        for name in ["da[ta", "da*ta", "da?ta"] {
            let mut config = fx.config.clone();
            config.server.data_dir = fx._dir.path().join(name);
            let err = materialize(&config, "shop", "mat", &opts(false, 2000)).unwrap_err();
            assert!(err.contains("glob"), "{err}");
        }
    }

    #[test]
    fn a_state_missing_a_table_file_reconciles_the_run() {
        let fx = fixture();
        run(&fx);
        let state = state_path(&fx.config.server.data_dir, "shop", "mat");
        std::fs::remove_file(state.join(file_of("edge:BOUGHT"))).unwrap();
        exec(&fx.source, "DELETE FROM products WHERE sku = 'p2'");
        let r = run(&fx);
        // Every row rewritten, and the deleted product found from the graph.
        assert_eq!(counts(&r, "Customer"), (3, 0, 0, 0));
        assert_eq!(counts(&r, "Product"), (1, 1, 0, 0));
        assert!(!graph(&fx, "mat")
            .nodes
            .contains_key(&("Product".into(), "p2".into())));
        let r = run(&fx);
        assert_eq!(counts(&r, "Product"), (0, 0, 1, 0));
    }

    #[test]
    fn a_full_run_over_a_loaded_graph_converges() {
        let fx = fixture();
        run(&fx);
        let before = graph(&fx, "mat");
        let r = run_into(&fx, "mat", true, 1).unwrap();
        assert_eq!(counts(&r, "Customer"), (3, 0, 0, 0));
        assert_eq!(counts(&r, "BOUGHT"), (3, 0, 0, 1));
        assert_eq!(graph(&fx, "mat"), before);
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let (src, dst) = (entry.path(), to.join(entry.file_name()));
            if src.is_dir() {
                copy_dir(&src, &dst);
            } else {
                std::fs::copy(&src, &dst).unwrap();
            }
        }
    }

    #[test]
    fn a_recreated_target_is_reloaded() {
        let fx = fixture();
        run(&fx);
        std::fs::remove_dir_all(fx.config.server.data_dir.join("mat")).unwrap();
        let r = run(&fx);
        assert_eq!(counts(&r, "Customer"), (3, 0, 0, 0));
        assert_eq!(counts(&r, "Product"), (2, 0, 0, 0));
        assert_eq!(counts(&r, "BOUGHT"), (3, 0, 0, 1));
        run_into(&fx, "fresh", false, 2000).unwrap();
        assert_eq!(graph(&fx, "mat"), graph(&fx, "fresh"));
    }

    #[test]
    fn a_target_restored_from_an_older_checkpoint_is_reconciled() {
        let fx = fixture();
        run(&fx);
        let store = fx.config.server.data_dir.join("mat");
        let older = fx._dir.path().join("older");
        copy_dir(&store, &older);
        exec(
            &fx.source,
            "UPDATE customers SET name = name || '!';
             DELETE FROM products WHERE sku = 'p2';
             INSERT INTO customers VALUES ('c4','Di','Oslo',['user:d']);",
        );
        run(&fx);
        std::fs::remove_dir_all(&store).unwrap();
        copy_dir(&older, &store);
        run(&fx);
        run_into(&fx, "fresh", false, 2000).unwrap();
        assert_eq!(graph(&fx, "mat"), graph(&fx, "fresh"));
    }

    #[test]
    fn labels_differing_only_in_case_keep_separate_state() {
        let fx = fixture_of(
            "CREATE TABLE big(id VARCHAR); INSERT INTO big VALUES ('u1'), ('u2');
             CREATE TABLE small(id VARCHAR); INSERT INTO small VALUES ('l1');
             CREATE TABLE link(id VARCHAR, u VARCHAR, l VARCHAR);
             INSERT INTO link VALUES ('k1', 'u1', 'l1');",
            r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
             "nodes":[{"label":"Item","table":"big","key":["id"],"properties":{}},
                      {"label":"item","table":"small","key":["id"],"properties":{}}],
             "edges":[{"type":"LINK","table":"link","key":["id"],
               "source":{"label":"Item","columns":["u"]},
               "target":{"label":"item","columns":["l"]},"properties":{}}]}"#,
        );
        let r = run(&fx);
        assert_eq!(counts(&r, "Item"), (2, 0, 0, 0));
        assert_eq!(counts(&r, "item"), (1, 0, 0, 0));
        assert_eq!(counts(&r, "LINK"), (1, 0, 0, 0));
        let r = run(&fx);
        assert_eq!(counts(&r, "Item"), (0, 0, 2, 0));
        assert_eq!(counts(&r, "item"), (0, 0, 1, 0));
        assert_eq!(counts(&r, "LINK"), (0, 0, 1, 0));
        let g = graph(&fx, "mat");
        assert_eq!(g.nodes.len(), 3);
        assert_eq!(ends(&g), set(&[("k1", "u1", "l1")]));
    }

    #[test]
    fn a_newly_mapped_label_with_existing_nodes_needs_full() {
        let fx = fixture();
        run(&fx);
        let data_dir = &fx.config.server.data_dir;
        let full = brainwire_virtual::catalog::load_one(data_dir, "shop").unwrap();
        let mut customers = full.clone();
        customers.nodes.retain(|n| n.label == "Customer");
        customers.edges.clear();
        let go = |full: bool| materialize(&fx.config, "shop2", "mat", &opts(full, 2000));
        brainwire_virtual::catalog::save(data_dir, "shop2", &customers).unwrap();
        go(true).unwrap();
        // The mapping grows a label whose nodes another virtual graph wrote.
        brainwire_virtual::catalog::remove(data_dir, "shop2").unwrap();
        brainwire_virtual::catalog::save(data_dir, "shop2", &full).unwrap();
        let err = go(false).unwrap_err();
        assert!(err.contains("Product") && err.contains("--full"), "{err}");
        go(true).unwrap();
    }

    #[test]
    fn the_store_budget_is_capped_unless_set() {
        use crate::config::load;
        let env = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let budget = |pairs: &[(&str, &str)]| {
            let c = offline_budget(&load(None, &env(pairs)).unwrap());
            (c.memory.cache.0, c.memory.memtables.0)
        };
        let (cache, memtables) = budget(&[]);
        assert!(
            cache <= 1 << 30 && memtables <= 256 << 20,
            "{cache} {memtables}"
        );
        assert_eq!(
            budget(&[
                ("BRAINWIRE_MEMORY_CACHE", "4GiB"),
                ("BRAINWIRE_MEMORY_MEMTABLES", "512MiB")
            ]),
            (4 << 30, 512 << 20)
        );
        assert_eq!(
            budget(&[("BRAINWIRE_MEMORY_CACHE", "4GiB")]).0,
            4 << 30,
            "an explicit cache wins"
        );
        let (cache, memtables) = budget(&[("BRAINWIRE_MEMORY_MEMTABLES", "1GiB")]);
        assert_eq!(memtables, 1 << 30, "explicit memtables win");
        assert!(cache > memtables, "the cache still holds them: {cache}");
    }

    /// Every family of a stored graph, without the values that must differ between a bulk and a
    /// transactional load: id counters (transactions reserve blocks), the commit sequence and
    /// the run's random token.
    type Family = (Cf, Vec<(Vec<u8>, Vec<u8>)>);

    fn content(fx: &Fx, target: &str) -> Vec<Family> {
        let db = Databases::open_existing(&fx.config, target).unwrap();
        brainwire_store::graph::check_invariants(&db).unwrap();
        let txn = db.begin();
        [
            Cf::Meta,
            Cf::Node,
            Cf::Pk,
            Cf::Out,
            Cf::In,
            Cf::Lbl,
            Cf::Idx,
            Cf::Ident,
            Cf::Event,
            Cf::Acl,
            Cf::Note,
        ]
        .into_iter()
        .map(|cf| {
            let mut rows = txn.scan_prefix(cf, &[]).unwrap();
            if cf == Cf::Meta {
                // Derived counts: a bulk load leaves them to the background recount.
                rows.retain(|(k, _)| !k.starts_with(b"counts/"));
            }
            for (k, v) in &mut rows {
                if cf == Cf::Meta
                    && (k.starts_with(b"seq/")
                        || k == b"commit/sequence"
                        || k.starts_with(b"materialized/"))
                {
                    v.clear();
                }
            }
            (cf, rows)
        })
        .collect()
    }

    fn cypher(fx: &Fx, target: &str, query: &str) -> String {
        let db = Databases::open_existing(&fx.config, target).unwrap();
        let out = brainwire_cypher::execute(&db, query, &BTreeMap::new()).unwrap();
        format!("{:?}", out.rows)
    }

    #[test]
    fn a_bulk_first_load_stores_what_transactions_store() {
        // Repeated node and edge keys (last row wins, a repeated edge key on another pair is a
        // second relationship), a dangling edge, NULLs and ACL lists.
        let fx = fixture_of(
            &format!(
                "{SETUP}
                INSERT INTO customers VALUES ('c2','Bobby',NULL,['user:z']), ('c4','Di','Oslo',NULL);
                INSERT INTO bought VALUES (3,'c2','p2',7), (5,'c1','p2',1), (5,'c4','p1',2);"
            ),
            MAPPING,
        );
        let bulk = run_into(&fx, "bulk", false, 2).unwrap();
        let mut options = opts(false, 2);
        options.bulk = false;
        let txn = materialize(&fx.config, "shop", "txn", &options).unwrap();
        assert_eq!((bulk.mode, txn.mode), ("bulk", "transactional"));
        assert_eq!(bulk.tables, txn.tables);
        assert_eq!(counts(&bulk, "BOUGHT").3, 1, "one dangling edge");
        assert_eq!(content(&fx, "bulk"), content(&fx, "txn"));
        assert_eq!(graph(&fx, "bulk"), graph(&fx, "txn"));
        assert_eq!(
            node(&graph(&fx, "bulk"), "Customer", "c2").0,
            BTreeMap::from([("id".into(), s("c2")), ("name".into(), s("Bobby"))])
        );
        for query in [
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c.name, b.edge_key, b.qty, p.title \
             ORDER BY b.edge_key, c.name",
            "MATCH (c:Customer) RETURN c.name, c.city ORDER BY c.name",
            "MATCH (n) RETURN count(n)",
        ] {
            assert_eq!(
                cypher(&fx, "bulk", query),
                cypher(&fx, "txn", query),
                "{query}"
            );
        }
    }

    #[test]
    fn after_a_bulk_first_load_runs_are_incremental() {
        let fx = fixture();
        assert_eq!(run(&fx).mode, "bulk");
        exec(
            &fx.source,
            "UPDATE customers SET name = 'Annie' WHERE id = 'c1'; DELETE FROM bought WHERE line = 1;
             INSERT INTO customers VALUES ('c9','Neo','Lima',NULL);",
        );
        let r = run(&fx);
        assert_eq!(r.mode, "transactional");
        assert_eq!(counts(&r, "Customer"), (2, 0, 2, 0));
        assert_eq!(counts(&r, "BOUGHT"), (0, 1, 2, 1));
        let g = graph(&fx, "mat");
        assert_eq!(node(&g, "Customer", "c1").0["name"], s("Annie"));
        assert!(g.nodes.contains_key(&("Customer".into(), "c9".into())));
        // Later transactions never reuse an id the bulk load used.
        let db = Databases::open_existing(&fx.config, "mat").unwrap();
        let ids: std::collections::HashSet<_> = db
            .begin()
            .scan_prefix(Cf::Node, &[])
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(ids.len(), g.nodes.len());
        brainwire_store::graph::check_invariants(&db).unwrap();
    }

    #[test]
    fn no_bulk_and_a_refused_bulk_load_go_through_transactions() {
        let fx = fixture();
        let mut options = opts(false, 2000);
        options.bulk = false;
        let r = materialize(&fx.config, "shop", "plain", &options).unwrap();
        assert_eq!(
            (r.mode, r.bulk_fallback.as_deref()),
            ("transactional", None)
        );
        // The least budget there is still loads in bulk.
        options.bulk = true;
        options.bulk_memory = 1;
        let r = materialize(&fx.config, "shop", "small", &options).unwrap();
        assert_eq!((r.mode, r.bulk_fallback), ("bulk", None));
        assert_eq!(graph(&fx, "small"), graph(&fx, "plain"));
        assert_eq!(content(&fx, "small"), content(&fx, "plain"));
        // A full-text index, which the loader does not build: refused, then transactions.
        let mapping = brainwire_virtual::catalog::load_one(&fx.config.server.data_dir, "shop");
        let mut ontology = export::ontology(&mapping.unwrap(), &Default::default());
        let customer = ontology.nodes.iter_mut().find(|n| n.label == "Customer");
        customer.unwrap().fulltext_fields = vec!["name".into()];
        Databases::create_with_ontology(&fx.config, "text", &ontology).unwrap();
        let r = materialize(&fx.config, "shop", "text", &options).unwrap();
        assert_eq!(r.mode, "transactional");
        assert!(r.bulk_fallback.unwrap().contains("full-text"));
        assert_eq!(graph(&fx, "text"), graph(&fx, "plain"));
    }

    fn no_feed(fx: &Fx, target: &str) -> Report {
        let mut options = opts(false, 2000);
        options.feed = false;
        materialize(&fx.config, "shop", target, &options).unwrap()
    }

    /// `(change_detection, skipped)` of a table.
    fn detect(r: &Report, table: &str) -> (&'static str, Option<&'static str>) {
        (r.tables[table].change_detection, r.tables[table].skipped)
    }

    /// The oracle: a run that used the feed or skipped files left the same stored graph, every
    /// column family, and reported the same counts, as a run that hashed every row.
    fn same(fx: &Fx, fast: &Report, hashed: &Report) {
        assert_eq!(content(fx, "mat"), content(fx, "hash"));
        assert_eq!(graph(fx, "mat"), graph(fx, "hash"));
        for table in hashed.tables.keys() {
            assert_eq!(counts(fast, table), counts(hashed, table), "{table}");
        }
    }

    /// Runs `mat` (feed and fingerprints on) and `hash` (`--no-feed`) and compares them.
    fn step(fx: &Fx) -> Report {
        let fast = run(fx);
        let hashed = no_feed(fx, "hash");
        for t in hashed.tables.values() {
            assert_eq!(t.change_detection, "hash");
        }
        same(fx, &fast, &hashed);
        fast
    }

    /// The same shop as a directory: nodes in `nodes.duckdb`, purchases in `sales.duckdb`.
    fn dir_fixture() -> Fx {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        let (setup, sales) = SETUP.split_once("CREATE TABLE bought").unwrap();
        exec(&src.join("nodes.duckdb"), setup);
        exec(
            &src.join("sales.duckdb"),
            &format!("CREATE TABLE bought{sales}"),
        );
        let mut config = Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let json = MAPPING
            .replace("PATH", &src.display().to_string())
            .replace("\"customers\"", "\"nodes.main.customers\"")
            .replace("\"products\"", "\"nodes.main.products\"")
            .replace("\"bought\"", "\"sales.main.bought\"");
        brainwire_virtual::catalog::save(
            &config.server.data_dir,
            "shop",
            &VirtualMapping::from_json(&json).unwrap(),
        )
        .unwrap();
        Fx {
            config,
            source: src,
            _dir: dir,
        }
    }

    #[test]
    fn a_run_over_an_unchanged_file_reads_no_keys() {
        let fx = fixture();
        run(&fx);
        no_feed(&fx, "hash");
        FULL_ROWS.with(|c| c.set(0));
        let r = step(&fx);
        assert_eq!(FULL_ROWS.with(|c| c.get()), 0);
        for t in ["Customer", "Product", "BOUGHT"] {
            assert_eq!(detect(&r, t), ("file_fingerprint", Some("file unchanged")));
        }
        assert_eq!(counts(&r, "BOUGHT"), (0, 0, 3, 1));
        // One file: any change hashes every table of it.
        exec(
            &fx.source,
            "UPDATE customers SET name = 'Annie' WHERE id = 'c1'",
        );
        let r = step(&fx);
        assert_eq!(detect(&r, "Product"), ("hash", None));
        assert_eq!(
            r.tables["Product"].reason.as_deref(),
            Some("its file changed")
        );
        assert_eq!(counts(&r, "Customer"), (1, 0, 2, 0));
    }

    #[test]
    fn a_directory_rehashes_only_the_tables_of_a_changed_file() {
        let fx = dir_fixture();
        let nodes = fx.source.join("nodes.duckdb");
        let sales = fx.source.join("sales.duckdb");
        run(&fx);
        no_feed(&fx, "hash");
        let r = step(&fx);
        assert_eq!(
            detect(&r, "BOUGHT"),
            ("file_fingerprint", Some("file unchanged"))
        );
        // A file no table names comes and goes: nothing is hashed.
        let other = fx.source.join("other.duckdb");
        exec(&other, "CREATE TABLE t(a INTEGER)");
        let r = step(&fx);
        assert_eq!(
            detect(&r, "Customer"),
            ("file_fingerprint", Some("file unchanged"))
        );
        std::fs::remove_file(&other).unwrap();
        let r = step(&fx);
        assert_eq!(
            detect(&r, "BOUGHT"),
            ("file_fingerprint", Some("file unchanged"))
        );
        // A purchase moves: only the sales file is hashed.
        exec(&sales, "UPDATE bought SET sku = 'p2' WHERE line = 1");
        let r = step(&fx);
        assert_eq!(
            detect(&r, "Customer"),
            ("file_fingerprint", Some("file unchanged"))
        );
        assert_eq!(detect(&r, "BOUGHT"), ("hash", None));
        assert_eq!(counts(&r, "BOUGHT"), (1, 0, 2, 1));
        // A product goes: its purchases dangle although their file did not change.
        exec(&nodes, "DELETE FROM products WHERE sku = 'p2'");
        let r = step(&fx);
        assert_eq!(detect(&r, "Product"), ("hash", None));
        assert_eq!(detect(&r, "BOUGHT"), ("file_fingerprint", None));
        assert_eq!(counts(&r, "BOUGHT"), (0, 2, 1, 3));
        // It comes back: the purchases are read again from the unchanged file.
        exec(
            &nodes,
            "INSERT INTO products VALUES ('p2', 'Bolt', ['user:b'])",
        );
        let r = step(&fx);
        assert_eq!(detect(&r, "BOUGHT"), ("file_fingerprint", None));
        assert_eq!(counts(&r, "BOUGHT"), (2, 0, 1, 1));
        assert_eq!(
            ends(&graph(&fx, "mat")),
            set(&[("1", "c1", "p2"), ("2", "c2", "p1"), ("3", "c2", "p2")])
        );
        // A file rewritten with the same bytes is hashed (and writes nothing).
        let copy = fx._dir.path().join("copy.duckdb");
        std::fs::copy(&nodes, &copy).unwrap();
        std::fs::remove_file(&nodes).unwrap();
        std::fs::copy(&copy, &nodes).unwrap();
        let r = step(&fx);
        assert_eq!(detect(&r, "Customer"), ("hash", None));
        assert_eq!(counts(&r, "Customer"), (0, 0, 3, 0));
        assert_eq!(
            detect(&r, "BOUGHT"),
            ("file_fingerprint", Some("file unchanged"))
        );
        // A change whose modification time is set back is still seen.
        let modified = std::fs::metadata(&nodes).unwrap().modified().unwrap();
        exec(
            &nodes,
            "UPDATE customers SET city = 'Recife' WHERE id = 'c2'",
        );
        std::fs::File::options()
            .write(true)
            .open(&nodes)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        assert_eq!(
            std::fs::metadata(&nodes).unwrap().modified().unwrap(),
            modified
        );
        let r = step(&fx);
        assert_eq!(counts(&r, "Customer"), (1, 0, 2, 0));
        assert_eq!(
            node(&graph(&fx, "mat"), "Customer", "c2").0["city"],
            s("Recife")
        );
        // A view over the file's own tables (or a CTE of them) keeps the file skippable.
        exec(
            &sales,
            "CREATE VIEW recent AS SELECT line, upper(sku) AS sku FROM main.bought WHERE qty > 1;
             CREATE VIEW lines AS WITH x AS (SELECT line FROM bought) SELECT * FROM x, recent;",
        );
        step(&fx);
        let r = step(&fx);
        assert_eq!(
            detect(&r, "BOUGHT"),
            ("file_fingerprint", Some("file unchanged"))
        );
        // One that reads the clock, a table function, a file by its path, the catalog, another
        // file or a macro is always hashed.
        let parquet = fx._dir.path().join("extra.parquet");
        exec(
            &fx._dir.path().join("scratch.duckdb"),
            &format!("COPY (SELECT 1 AS a) TO '{}'", parquet.display()),
        );
        for view in [
            "SELECT * FROM bought WHERE qty < extract(year FROM now())",
            "SELECT current_date AS d",
            "SELECT * FROM range(3)",
            &format!("SELECT * FROM '{}'", parquet.display()),
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM nodes.main.customers",
            "SELECT plus_one(qty) AS q FROM bought",
            &format!(
                "SELECT * FROM '{p}' UNION ALL SELECT * FROM \
                 (WITH \"{p}\" AS (SELECT 1 AS a) SELECT * FROM \"{p}\") WHERE false",
                p = parquet.display()
            ),
            "SELECT * FROM (SHOW ALL TABLES)",
        ] {
            // Both files attached, so a view can name the other one.
            duckdb::Connection::open_in_memory()
                .unwrap()
                .execute_batch(&format!(
                    "ATTACH '{}' AS sales; ATTACH '{}' AS nodes; USE sales;
                     CREATE OR REPLACE MACRO plus_one(a) AS a + 1;
                     CREATE OR REPLACE VIEW later AS {view};",
                    sales.display(),
                    nodes.display()
                ))
                .unwrap();
            step(&fx);
            let r = step(&fx);
            assert_eq!(detect(&r, "BOUGHT"), ("hash", None), "{view}");
            assert!(r.tables["BOUGHT"]
                .reason
                .as_deref()
                .unwrap()
                .contains("view"));
            assert_eq!(
                detect(&r, "Product"),
                ("file_fingerprint", Some("file unchanged"))
            );
        }
    }

    #[test]
    fn a_repeated_key_keeps_its_last_row_in_every_kind_of_run() {
        let fx = fixture();
        let mut config = fx.config.clone();
        config.server.virtual_duckdb_threads = 4;
        let go = |target: &str, full: bool, bulk: bool| {
            let mut options = opts(full, 2000);
            options.bulk = bulk;
            materialize(&config, "shop", target, &options).unwrap();
        };
        go("mat", false, true);
        // Each new key in ten rows, the last one `late` in source order, over more than two
        // row groups so DuckDB scans them in parallel.
        exec(
            &fx.source,
            "INSERT INTO customers SELECT 'k' || (i % 26000), CASE WHEN i < 234000 THEN 'early'
             ELSE 'late' END, NULL, NULL FROM range(260000) AS r(i) ORDER BY i",
        );
        let late = |target: &str| {
            graph(&fx, target)
                .nodes
                .values()
                .filter(|(p, _)| p.get("name") == Some(&s("late")))
                .count()
        };
        go("mat", false, true);
        assert_eq!(late("mat"), 26_000, "a later run keeps the last row");
        go("bulk", false, true);
        assert_eq!(late("bulk"), 26_000, "so does a first load");
        go("txn", false, false);
        assert_eq!(late("txn"), 26_000, "and one through transactions");
        go("mat", true, true);
        assert_eq!(late("mat"), 26_000, "and --full");
    }

    #[test]
    fn a_view_over_a_parquet_file_is_hashed_every_run() {
        let dir = tempfile::tempdir().unwrap();
        let parquet = dir.path().join("customers.parquet");
        let write = |rows: &str| {
            exec(
                &dir.path().join("scratch.duckdb"),
                &format!(
                    "COPY (SELECT * FROM (VALUES {rows}) t(id, name)) TO '{}'",
                    parquet.display()
                ),
            )
        };
        write("('c1', 'Ann')");
        let fx = fixture_of(
            &format!(
                "CREATE VIEW customers AS SELECT * FROM '{}';
                 CREATE TABLE products(sku VARCHAR); CREATE TABLE bought(line BIGINT);",
                parquet.display()
            ),
            r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
             "nodes":[{"label":"Customer","table":"customers","key":["id"],
               "properties":{"name":"name"}}]}"#,
        );
        run(&fx);
        no_feed(&fx, "hash");
        write("('c1', 'Annie'), ('c2', 'Bob')");
        let r = step(&fx);
        assert_eq!(detect(&r, "Customer"), ("hash", None));
        assert_eq!(counts(&r, "Customer"), (2, 0, 0, 0));
        assert_eq!(
            node(&graph(&fx, "mat"), "Customer", "c1").0["name"],
            s("Annie")
        );
    }

    #[test]
    fn a_commit_left_in_the_write_ahead_log_is_hashed_and_read() {
        let fx = fixture();
        run(&fx);
        no_feed(&fx, "hash");
        exec(
            &fx.source,
            "PRAGMA disable_checkpoint_on_shutdown; SET wal_autocheckpoint = '1GB';
             UPDATE customers SET name = 'Annie' WHERE id = 'c1';",
        );
        let mut wal = fx.source.as_os_str().to_owned();
        wal.push(".wal");
        assert!(Path::new(&wal).exists(), "the commit is only in the log");
        for upserted in [1, 0] {
            let r = step(&fx);
            assert_eq!(detect(&r, "Customer"), ("hash", None));
            assert!(reason(&r, "Customer").contains("write-ahead log"), "{r:?}");
            assert_eq!(counts(&r, "Customer").0, upserted);
        }
        assert_eq!(
            node(&graph(&fx, "mat"), "Customer", "c1").0["name"],
            s("Annie")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_file_with_a_write_ahead_log_has_no_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.duckdb");
        std::fs::write(&file, b"data").unwrap();
        let first = fingerprint(&file).unwrap();
        assert_eq!(fingerprint(&file), Some(first.clone()));
        std::fs::write(dir.path().join("a.duckdb.wal"), b"").unwrap();
        assert_eq!(fingerprint(&file), None);
        std::fs::remove_file(dir.path().join("a.duckdb.wal")).unwrap();
        // Same size, same bytes but the first: the header digest differs.
        std::fs::write(&file, b"Data").unwrap();
        assert_ne!(fingerprint(&file), Some(first));
    }

    #[test]
    fn a_state_from_an_older_version_is_hashed_once() {
        let fx = fixture();
        run(&fx);
        let state = state_path(&fx.config.server.data_dir, "shop", "mat");
        std::fs::remove_file(state.join(SOURCE_FILE)).unwrap();
        let r = run(&fx);
        assert_eq!(detect(&r, "Customer"), ("hash", None));
        assert!(r.tables["Customer"]
            .reason
            .as_deref()
            .unwrap()
            .contains("older version"));
        let r = run(&fx);
        assert_eq!(
            detect(&r, "Customer"),
            ("file_fingerprint", Some("file unchanged"))
        );
        // A changed mapping is hashed too.
        let data_dir = &fx.config.server.data_dir;
        let mut mapping = brainwire_virtual::catalog::load_one(data_dir, "shop").unwrap();
        mapping.nodes[0].properties.remove("city");
        brainwire_virtual::catalog::remove(data_dir, "shop").unwrap();
        brainwire_virtual::catalog::save(data_dir, "shop", &mapping).unwrap();
        let r = run(&fx);
        assert_eq!(
            r.tables["Customer"].reason.as_deref(),
            Some("the mapping changed")
        );
        // Another Brainwire or DuckDB version converts and hashes differently: hash once.
        let record = state.join(SOURCE_FILE);
        let mut json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&record).unwrap()).unwrap();
        json["engine"] = "brainwire 0.0.0 duckdb v0.0.0".into();
        std::fs::write(&record, json.to_string()).unwrap();
        let r = run(&fx);
        assert!(reason(&r, "Customer").contains("version"), "{r:?}");
        let r = run(&fx);
        assert_eq!(
            detect(&r, "Customer"),
            ("file_fingerprint", Some("file unchanged"))
        );
    }

    /// The shop in a DuckLake catalog; `exec` commits each statement as its own snapshot.
    struct Lake {
        fx: Fx,
        ext: String,
        meta: PathBuf,
        data: PathBuf,
        /// Small writes stay in the catalog (DuckLake's default) instead of Parquet files.
        inline: bool,
    }

    impl Lake {
        fn exec(&self, sql: &str) {
            duckdb::Connection::open_in_memory()
                .unwrap()
                .execute_batch(&format!(
                    "SET extension_directory='{}'; LOAD ducklake;
                     ATTACH 'ducklake:{}' AS lk (DATA_PATH '{}'{}); USE lk; {sql}",
                    self.ext,
                    self.meta.display(),
                    self.data.display(),
                    if self.inline {
                        ""
                    } else {
                        ", DATA_INLINING_ROW_LIMIT 0"
                    }
                ))
                .unwrap();
        }
    }

    fn lake_fixture() -> Option<Lake> {
        lake_fixture_of(true)
    }

    fn lake_fixture_of(inline: bool) -> Option<Lake> {
        let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
            // CI must never turn a missing extension directory into a silent pass.
            assert!(
                std::env::var_os("CI").is_none(),
                "BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR must be set in CI"
            );
            eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
            return None;
        };
        let dir = tempfile::tempdir().unwrap();
        let (meta, data) = (dir.path().join("meta.ducklake"), dir.path().join("lake"));
        std::fs::create_dir_all(&data).unwrap();
        let mut config = Config::default();
        config.server.data_dir = dir.path().join("data");
        config.server.virtual_duckdb_extension_dir = Some(ext.clone().into());
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let source = format!(
            r#"{{"kind":"ducklake","catalog":"ducklake:{}","data_path":"{}","snapshot":"latest"}}"#,
            meta.display(),
            data.display()
        );
        let json = MAPPING.replace(r#"{"kind":"duckdb","path":"PATH"}"#, &source);
        brainwire_virtual::catalog::save(
            &config.server.data_dir,
            "shop",
            &VirtualMapping::from_json(&json).unwrap(),
        )
        .unwrap();
        let lake = Lake {
            fx: Fx {
                config,
                source: meta.clone(),
                _dir: dir,
            },
            ext,
            meta,
            data,
            inline,
        };
        lake.exec(SETUP);
        Some(lake)
    }

    fn feed_everywhere(r: &Report) {
        for (table, t) in &r.tables {
            assert_eq!(
                t.change_detection, "ducklake_feed",
                "{table}: {:?}",
                t.reason
            );
        }
    }

    fn reason(r: &Report, table: &str) -> String {
        r.tables[table].reason.clone().unwrap_or_default()
    }

    #[test]
    fn a_rebuilt_or_rewritten_lake_is_hashed() {
        let Some(lake) = lake_fixture() else { return };
        let fx = &lake.fx;
        run(fx);
        no_feed(fx, "hash");
        // The lake is rebuilt from scratch: its snapshot ids start again and pass the state's.
        std::fs::remove_file(&lake.meta).unwrap();
        std::fs::remove_dir_all(&lake.data).unwrap();
        std::fs::create_dir_all(&lake.data).unwrap();
        lake.exec(SETUP);
        lake.exec(
            "DELETE FROM customers WHERE id = 'c1';
             INSERT INTO customers VALUES ('x1', 'Xu', 'Lima', ['user:x']);
             INSERT INTO customers VALUES ('x2', 'Yo', 'Rio', NULL);",
        );
        let r = step(fx);
        assert_eq!(detect(&r, "Customer"), ("hash", None));
        assert!(reason(&r, "Customer").contains("not the one"), "{r:?}");
        // A table dropped and created again in a snapshot that is then expired.
        lake.exec("INSERT INTO products VALUES ('p3', 'Cog', NULL)");
        lake.exec(
            "BEGIN; DROP TABLE products; CREATE TABLE products(sku VARCHAR, title VARCHAR, acl VARCHAR[]);
             INSERT INTO products VALUES ('e1', 'Eel', NULL); COMMIT;",
        );
        let gone = {
            let c = duckdb::Connection::open_in_memory().unwrap();
            c.execute_batch(&format!(
                "SET extension_directory='{}'; LOAD ducklake; ATTACH 'ducklake:{}' AS lk (DATA_PATH '{}');",
                lake.ext,
                lake.meta.display(),
                lake.data.display()
            ))
            .unwrap();
            c.query_row("SELECT max(snapshot_id) FROM lk.snapshots()", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        };
        lake.exec(&format!(
            "INSERT INTO products VALUES ('e2', 'Elk', NULL);
             CALL ducklake_expire_snapshots('lk', versions => [{gone}]);"
        ));
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("hash", None));
        assert!(reason(&r, "Product").contains("expired"), "{r:?}");
        // Dropped and created again, nothing expired; then renamed away and recreated.
        lake.exec(
            "DROP TABLE products; CREATE TABLE products(sku VARCHAR, title VARCHAR, acl VARCHAR[]);
             INSERT INTO products VALUES ('f1', 'Fig', NULL);",
        );
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("hash", None));
        lake.exec(
            "ALTER TABLE products RENAME TO old_products;
             CREATE TABLE products AS SELECT * FROM old_products WHERE sku <> 'f1';",
        );
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("hash", None));
        lake.exec("INSERT INTO products VALUES ('g1', 'Gum', NULL)");
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("ducklake_feed", None));
    }

    #[test]
    fn the_ducklake_feed_stores_what_hashing_stores() {
        lake_oracle(true);
    }

    #[test]
    fn the_ducklake_feed_over_parquet_files_stores_what_hashing_stores() {
        lake_oracle(false);
    }

    fn lake_oracle(inline: bool) {
        let Some(lake) = lake_fixture_of(inline) else {
            return;
        };
        let fx = &lake.fx;
        run(fx);
        no_feed(fx, "hash");
        // No new snapshot.
        let r = step(fx);
        feed_everywhere(&r);
        assert_eq!(detect(&r, "BOUGHT"), ("ducklake_feed", Some("no changes")));
        // Inserts, and updates to a property, an ACL and a NULL.
        lake.exec(
            "INSERT INTO customers VALUES ('c4', 'Di', 'Oslo', ['user:d']);
             INSERT INTO bought VALUES (5, 'c4', 'p2', 3);
             UPDATE customers SET name = 'Annie', acl = ['user:a', 'user:z'] WHERE id = 'c1';
             UPDATE bought SET qty = NULL WHERE line = 1;",
        );
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("ducklake_feed", Some("no changes")));
        assert_eq!(detect(&r, "Customer"), ("ducklake_feed", None));
        assert_eq!(counts(&r, "Customer"), (2, 0, 2, 0));
        assert_eq!(counts(&r, "BOUGHT"), (2, 0, 2, 1));
        // A delete: the product's purchases dangle.
        lake.exec("DELETE FROM products WHERE sku = 'p2'");
        let r = step(fx);
        feed_everywhere(&r);
        assert_eq!(
            detect(&r, "Customer"),
            ("ducklake_feed", Some("no changes"))
        );
        assert_eq!(detect(&r, "BOUGHT"), ("ducklake_feed", None));
        assert_eq!(counts(&r, "BOUGHT"), (0, 2, 2, 3));
        // A key changes; an edge moves to a node that is gone, and one back to a live node.
        lake.exec(
            "UPDATE customers SET id = 'c10' WHERE id = 'c1';
             UPDATE bought SET customer = 'c10' WHERE line = 1;
             UPDATE bought SET sku = 'p1' WHERE line = 3;",
        );
        step(fx);
        // The product comes back: purchases the feed did not touch are read from the lake.
        lake.exec(
            "INSERT INTO products VALUES ('p2', 'Bolt', ['user:b']);
             UPDATE bought SET qty = 7 WHERE line = 2;",
        );
        let r = step(fx);
        assert_eq!(counts(&r, "BOUGHT"), (2, 0, 2, 1));
        assert_eq!(detect(&r, "BOUGHT"), ("ducklake_feed", None));
        assert!(graph(fx, "mat")
            .edges
            .iter()
            .any(|(k, _, t, _)| k == "5" && t == "p2"));
        // A delete and an insert of the same key in one commit; an update that changes nothing;
        // two commits between runs.
        lake.exec(
            "BEGIN; DELETE FROM customers WHERE id = 'c2';
             INSERT INTO customers VALUES ('c2', 'Bob', 'Lima', ['user:b']); COMMIT;
             UPDATE customers SET name = name WHERE id = 'c3';
             UPDATE products SET title = 'Anvil 2' WHERE sku = 'p1';",
        );
        let r = step(fx);
        assert_eq!(counts(&r, "Customer"), (0, 0, 4, 0));
        assert_eq!(counts(&r, "Product"), (1, 0, 1, 0));
        // A key deleted and the edge deleted with it in the same run.
        lake.exec("DELETE FROM customers WHERE id = 'c4'; DELETE FROM bought WHERE line = 5;");
        step(fx);
        // A schema change: the run hashes, and the next one reads the feed again.
        lake.exec("ALTER TABLE customers ADD COLUMN note VARCHAR");
        let r = step(fx);
        assert_eq!(detect(&r, "Customer"), ("hash", None));
        assert!(
            r.tables["Customer"]
                .reason
                .as_deref()
                .unwrap()
                .contains("tables_altered"),
            "{:?}",
            r.tables["Customer"].reason
        );
        lake.exec("UPDATE customers SET city = 'Natal' WHERE id = 'c3'");
        let r = step(fx);
        feed_everywhere(&r);
        assert_eq!(counts(&r, "Customer"), (1, 0, 2, 0));
        // A key repeated by an insert: the table is hashed.
        lake.exec("INSERT INTO products VALUES ('p1', 'Twin', NULL)");
        let r = run(fx);
        no_feed(fx, "hash");
        assert_eq!(detect(&r, "Product"), ("hash", None));
        assert!(r.tables["Product"]
            .reason
            .as_deref()
            .unwrap()
            .contains("repeats"));
        lake.exec("DELETE FROM products WHERE title = 'Twin'");
        step(fx);
        // Two updates of one key; a row inserted then deleted; an unmapped column updated.
        lake.exec(
            "UPDATE customers SET city = 'Belem' WHERE id = 'c3';
             UPDATE customers SET city = 'Bage' WHERE id = 'c3';
             INSERT INTO customers VALUES ('t1', 'Tim', NULL, NULL, NULL);
             DELETE FROM customers WHERE id = 't1';
             UPDATE customers SET note = 'n' WHERE id = 'c2';",
        );
        let r = step(fx);
        feed_everywhere(&r);
        assert_eq!(counts(&r, "Customer"), (1, 0, 2, 0));
        // Files added to the lake as they are: fed like an insert.
        let extra = lake.data.join("..").join("extra.parquet");
        exec(
            &lake.data.join("..").join("scratch.duckdb"),
            &format!(
                "COPY (SELECT 'h1' AS sku, 'Hook' AS title, ['user:h'] AS acl) TO '{}'",
                extra.display()
            ),
        );
        lake.exec(&format!(
            "CALL ducklake_add_data_files('lk', 'products', '{}')",
            extra.display()
        ));
        let r = step(fx);
        assert_eq!(detect(&r, "Product"), ("ducklake_feed", None));
        assert_eq!(counts(&r, "Product").0, 1);
        // Moving data between files or out of the catalog is more than row changes: hashed.
        lake.exec("DELETE FROM products WHERE sku = 'h1'; INSERT INTO products VALUES ('h2', 'Hat', NULL);");
        step(fx);
        let mut hashed = 0;
        for call in [
            "ducklake_flush_inlined_data('lk')",
            "ducklake_merge_adjacent_files('lk')",
            "ducklake_rewrite_data_files('lk', delete_threshold => 0)",
        ] {
            lake.exec(&format!("CALL {call}"));
            let r = step(fx);
            for t in r.tables.values().filter(|t| t.change_detection == "hash") {
                assert!(
                    t.reason.as_deref().unwrap().contains("not only row"),
                    "{call}"
                );
                hashed += 1;
            }
        }
        assert!(hashed > 0, "a compaction or flush made a run hash");
        // The state's snapshot expired: the run hashes.
        lake.exec("UPDATE products SET title = 'Anvil 3' WHERE sku = 'p1'");
        lake.exec("CALL ducklake_expire_snapshots('lk', older_than => now())");
        let r = step(fx);
        assert!(
            r.tables["Product"]
                .reason
                .as_deref()
                .unwrap()
                .contains("no longer"),
            "{:?}",
            r.tables["Product"].reason
        );
        assert_eq!(counts(&r, "Product"), (1, 0, 2, 0));
    }

    // Warehouse sources, against the stand-ins of `scripts/warehouse_it.sh`
    // (`BRAINWIRE_WAREHOUSE_IT`): PostgreSQL for Redshift, the mock for Databricks. Each test
    // compares with the same data and changes in a DuckDB file (the oracle).

    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Wh {
        Redshift,
        Databricks,
    }

    struct WhFx {
        kind: Wh,
        schema: String,
        oracle: Fx,
        wh: Fx,
    }

    /// 2,500 more customers: more than one Redshift page and many Databricks chunks.
    const WH_MORE_DUCK: &str =
        "INSERT INTO customers SELECT 'x' || i, 'n' || i, NULL, NULL FROM range(2500) r(i);";
    const WH_MORE_PG: &str =
        "INSERT INTO {s}.customers SELECT 'x' || i, 'n' || i, NULL, NULL FROM generate_series(0, 2499) i;";

    const WH_SETUP_PG: &str = r#"
        DROP SCHEMA IF EXISTS {s} CASCADE; CREATE SCHEMA {s};
        CREATE TABLE {s}.customers(id varchar, name varchar, city varchar, acl varchar);
        INSERT INTO {s}.customers VALUES ('c1','Ann','Rio','["user:a"]'),
            ('c2','Bob','Lima','["user:b"]'), ('c3','Cy',NULL,NULL);
        CREATE TABLE {s}.products(sku varchar, title varchar, acl varchar);
        INSERT INTO {s}.products VALUES ('p1','Anvil','["user:a"]'), ('p2','Bolt','["user:b"]');
        CREATE TABLE {s}.bought(line bigint, customer varchar, sku varchar, qty bigint);
        INSERT INTO {s}.bought VALUES (1,'c1','p1',5), (2,'c2','p1',1), (3,'c2','p2',NULL),
            (4,NULL,'p1',1);
    "#;

    fn wh_var(k: &str) -> String {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} is not set"))
    }

    fn wh_sh(cmd: &mut std::process::Command, stdin: &str) {
        use std::io::Write;
        let mut child = cmd
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(stdin.as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success(), "{cmd:?}");
    }

    fn psql(sql: &str) {
        let container = wh_var("WH_PG_CONTAINER");
        wh_sh(
            std::process::Command::new("docker").args([
                "exec",
                "-i",
                &container,
                "psql",
                "-q",
                "-U",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
            ]),
            sql,
        );
    }

    fn mock(path: &str, body: serde_json::Value) {
        let url = format!("http://{}{path}", wh_var("WH_DATABRICKS_HOST"));
        wh_sh(
            std::process::Command::new("curl").args(["-fsS", "--data-binary", "@-", &url]),
            &body.to_string(),
        );
    }

    /// The shop (`SETUP` plus 2,500 customers) in a DuckDB file mapped as `shop` (the oracle),
    /// and the same rows in a warehouse mapped as `shop` in another data directory. `None`
    /// without the stand-ins.
    fn wh_fixture(kind: Wh) -> Option<WhFx> {
        if std::env::var_os("BRAINWIRE_WAREHOUSE_IT").is_none() {
            eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set");
            return None;
        }
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let schema = format!(
            "mat{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let setup = format!("{SETUP}{WH_MORE_DUCK}");
        let oracle = fixture_of(&setup, MAPPING);
        let tables = format!(
            r#"{{"customers":"{schema}.customers","products":"{schema}.products","bought":"{schema}.bought"}}"#
        );
        let source = match kind {
            Wh::Redshift => {
                psql(&format!("{WH_SETUP_PG}{WH_MORE_PG}").replace("{s}", &schema));
                format!(
                    r#"{{"kind":"redshift","host":"127.0.0.1","port":{},"database":"postgres","user":"postgres","tables":{tables}}}"#,
                    wh_var("PGPORT")
                )
            }
            Wh::Databricks => {
                mock(
                    "/mock/load",
                    serde_json::json!({"path": oracle.source, "schema": schema}),
                );
                format!(
                    r#"{{"kind":"databricks","host":"{}","warehouse_id":"wh1","tables":{tables}}}"#,
                    wh_var("WH_DATABRICKS_HOST")
                )
            }
        };
        let mapping = MAPPING.replace(r#"{"kind":"duckdb","path":"PATH"}"#, &source);
        let wh = fixture_of("CREATE TABLE unused(x INT);", &mapping);
        // The row cap of live scans does not apply to a materialize copy.
        let mut wh = wh;
        wh.config.server.virtual_warehouse_max_rows = 2;
        Some(WhFx {
            kind,
            schema,
            oracle,
            wh,
        })
    }

    /// Applies `duck` (statements over `{t}`, the table) to the warehouse (`pg` on Redshift
    /// when its SQL differs), as one commit of `operation` on Databricks.
    fn wh_apply(kind: Wh, schema: &str, (table, duck, pg, operation): Change) {
        match kind {
            Wh::Redshift => {
                let t = format!("{schema}.{table}");
                psql(&pg.unwrap_or(duck).replace("{t}", &t));
            }
            Wh::Databricks => mock(
                "/mock/commit",
                serde_json::json!({
                    "table": format!("{schema}.{table}"), "sql": duck, "operation": operation,
                }),
            ),
        }
    }

    /// `(table, DuckDB SQL over {t}, PostgreSQL SQL when it differs, Delta operation)`.
    type Change = (
        &'static str,
        &'static str,
        Option<&'static str>,
        &'static str,
    );

    /// The cycle the tests apply: updates, an insert, a delete, an ACL change, an edge moved to
    /// another customer, an edge deleted and one added.
    const CYCLE: [Change; 3] = [
        (
            "customers",
            "UPDATE {t} SET name = 'Annie' WHERE id = 'c1'; DELETE FROM {t} WHERE id = 'c3';
             INSERT INTO {t} VALUES ('c9','Neo','Lima',NULL);
             UPDATE {t} SET city = 'Recife' WHERE id = 'x7';",
            None,
            "MERGE",
        ),
        (
            "bought",
            "UPDATE {t} SET customer = 'c9' WHERE line = 2; DELETE FROM {t} WHERE line = 1;
             INSERT INTO {t} VALUES (6,'c2','p2',3);",
            None,
            "MERGE",
        ),
        (
            "products",
            "UPDATE {t} SET acl = ['user:z'] WHERE sku = 'p2';",
            Some(r#"UPDATE {t} SET acl = '["user:z"]' WHERE sku = 'p2';"#),
            "UPDATE",
        ),
    ];

    impl WhFx {
        /// Applies a change to the oracle and to the warehouse.
        fn change(&self, c: Change) {
            exec(&self.oracle.source, &c.1.replace("{t}", c.0));
            wh_apply(self.kind, &self.schema, c);
        }

        fn cycle(&self) {
            for c in CYCLE {
                self.change(c);
            }
        }

        fn cdf(&self, table: &str, key: &str) {
            mock(
                "/mock/cdf",
                serde_json::json!({"table": format!("{}.{table}", self.schema), "key": key}),
            );
        }

        /// Runs both into `target` and checks that they stored the same graph.
        fn run(&self, target: &str) -> Report {
            let oracle = run_into(&self.oracle, target, false, 2000).unwrap();
            let wh = run_into(&self.wh, target, false, 2000)
                .unwrap_or_else(|e| panic!("{:?}: {e}", self.kind));
            assert_eq!(
                graph(&self.wh, target),
                graph(&self.oracle, target),
                "{:?}",
                self.kind
            );
            assert_eq!(content(&self.wh, target), content(&self.oracle, target));
            for table in oracle.tables.keys() {
                assert_eq!(counts(&wh, table), counts(&oracle, table), "{table}");
            }
            wh
        }
    }

    #[test]
    fn warehouse_first_load_and_change_cycle_match_the_oracle() {
        for kind in [Wh::Redshift, Wh::Databricks] {
            let Some(fx) = wh_fixture(kind) else { return };
            let first = fx.run("mat");
            assert_eq!(first.mode, "bulk");
            assert_eq!(counts(&first, "Customer").0, 2503);
            // A change feed for customers and bought; products has none.
            if kind == Wh::Databricks {
                fx.cdf("customers", "id");
                fx.cdf("bought", "line");
            }
            fx.cycle();
            let r = fx.run("mat");
            assert_eq!(counts(&r, "Customer"), (3, 1, 2500, 0));
            match kind {
                Wh::Redshift => {
                    for t in r.tables.values() {
                        assert_eq!(t.change_detection, "hash");
                        assert!(t.reason.as_deref().unwrap().contains("no change feed"));
                    }
                }
                Wh::Databricks => {
                    assert_eq!(detect(&r, "Customer"), ("databricks_cdf", None));
                    assert_eq!(detect(&r, "BOUGHT"), ("databricks_cdf", None));
                    assert_eq!(detect(&r, "Product").0, "hash");
                    let why = reason(&r, "Product");
                    assert!(why.contains("change data feed"), "{why}");
                }
            }
            // The same graph as a fresh load of the changed source.
            run_into(&fx.wh, "fresh", false, 2000).unwrap();
            assert_eq!(graph(&fx.wh, "fresh"), graph(&fx.wh, "mat"));
            // Nothing changed: nothing written; Databricks reads no rows at all.
            let r = fx.run("mat");
            for t in r.tables.values() {
                assert_eq!(t.upserted + t.deleted, 0);
            }
            if kind == Wh::Databricks {
                for table in ["Customer", "Product", "BOUGHT"] {
                    assert_eq!(
                        detect(&r, table),
                        ("databricks_cdf", Some("no changes")),
                        "{table}"
                    );
                }
            }
        }
    }

    #[test]
    fn warehouse_cdf_falls_back_to_hashing_with_the_reason() {
        let Some(fx) = wh_fixture(Wh::Databricks) else {
            return;
        };
        fx.run("mat");
        fx.cdf("customers", "id");
        fx.cdf("bought", "line");
        // A vacuumed range, and a commit that changed the schema.
        fx.change((
            "customers",
            "UPDATE {t} SET name = 'Annie' WHERE id = 'c1';",
            None,
            "UPDATE",
        ));
        mock(
            "/mock/vacuum",
            serde_json::json!({"table": format!("{}.customers", fx.schema)}),
        );
        fx.change((
            "bought",
            "UPDATE {t} SET qty = 9 WHERE line = 4;",
            None,
            "ADD COLUMNS",
        ));
        let r = fx.run("mat");
        assert_eq!(detect(&r, "Customer").0, "hash");
        assert!(
            reason(&r, "Customer").contains("vacuumed"),
            "{}",
            reason(&r, "Customer")
        );
        assert_eq!(detect(&r, "BOUGHT").0, "hash");
        assert!(
            reason(&r, "BOUGHT").contains("ADD COLUMNS"),
            "{}",
            reason(&r, "BOUGHT")
        );
        // The feed works again from the state this run wrote.
        fx.cycle();
        let r = fx.run("mat");
        assert_eq!(detect(&r, "Customer"), ("databricks_cdf", None));
        assert_eq!(detect(&r, "BOUGHT"), ("databricks_cdf", None));
        // A table replaced (dropped and loaded again at version 0): its pinned version is not
        // the state's.
        mock(
            "/mock/load",
            serde_json::json!({"path": fx.oracle.source, "schema": fx.schema}),
        );
        let r = run_into(&fx.wh, "mat", false, 2000).unwrap();
        assert_eq!(detect(&r, "Customer").0, "hash");
        assert!(
            reason(&r, "Customer").contains("older"),
            "{}",
            reason(&r, "Customer")
        );
        assert_eq!(graph(&fx.wh, "mat"), graph(&fx.oracle, "mat"));
    }

    #[test]
    fn a_warehouse_run_reads_one_snapshot_while_the_source_changes() {
        for kind in [Wh::Redshift, Wh::Databricks] {
            let Some(fx) = wh_fixture(kind) else { return };
            if kind == Wh::Databricks {
                fx.cdf("customers", "id");
                fx.cdf("bought", "line");
            }
            // The oracle before the change, then the change lands in the warehouse after the run
            // copied its first table and before it reads the others.
            run_into(&fx.oracle, "mat", false, 2000).unwrap();
            let before = graph(&fx.oracle, "mat");
            let schema = fx.schema.clone();
            AFTER_FIRST_COPY.with(|h| {
                *h.borrow_mut() = Some(Box::new(move || {
                    for c in CYCLE {
                        wh_apply(kind, &schema, c);
                    }
                }))
            });
            run_into(&fx.wh, "mat", false, 2000).unwrap();
            assert!(
                AFTER_FIRST_COPY.with(|h| h.borrow().is_none()),
                "the hook ran"
            );
            assert_eq!(graph(&fx.wh, "mat"), before, "{kind:?}");
            // The next run sees the change (through the feed on Databricks).
            for c in CYCLE {
                exec(&fx.oracle.source, &c.1.replace("{t}", c.0));
            }
            let r = fx.run("mat");
            if kind == Wh::Databricks {
                assert_eq!(detect(&r, "Customer"), ("databricks_cdf", None));
            }
        }
    }

    impl WhFx {
        /// A change with Delta's own change-row shape on Databricks (`shape`: the mock's
        /// `overwrite`, `moves`, `noop`, `restamp`); the same SQL elsewhere.
        fn change_shaped(&self, c: Change, shape: serde_json::Value) {
            exec(&self.oracle.source, &c.1.replace("{t}", c.0));
            match self.kind {
                Wh::Redshift => wh_apply(self.kind, &self.schema, c),
                Wh::Databricks => {
                    let mut body = serde_json::json!({
                        "table": format!("{}.{}", self.schema, c.0), "sql": c.1, "operation": c.3,
                    });
                    for (k, v) in shape.as_object().unwrap() {
                        body[k] = v.clone();
                    }
                    mock("/mock/commit", body);
                }
            }
        }
    }

    /// An edge table with no commit of its own still follows its endpoints: a deleted customer
    /// leaves its order dangling, and the customer coming back restores it (review C1).
    #[test]
    fn warehouse_an_unchanged_edge_table_follows_its_endpoints() {
        for kind in [Wh::Redshift, Wh::Databricks] {
            let Some(fx) = wh_fixture(kind) else { return };
            fx.run("mat");
            if kind == Wh::Databricks {
                fx.cdf("customers", "id");
            }
            fx.change((
                "customers",
                "DELETE FROM {t} WHERE id = 'c1';",
                None,
                "DELETE",
            ));
            let r = fx.run("mat");
            assert_eq!(counts(&r, "BOUGHT").3, 2, "{kind:?}");
            fx.change((
                "customers",
                "INSERT INTO {t} VALUES ('c1','Ann','Rio',NULL);",
                None,
                "WRITE",
            ));
            let r = fx.run("mat");
            assert_eq!(counts(&r, "BOUGHT").3, 1, "{kind:?}");
        }
    }

    /// The change rows real Delta writes: a key changed by an update (pre- and postimage under
    /// different keys), an overwrite (delete and insert of the same key in one version), and
    /// an update that changed nothing (identical pre- and postimage). Each equals the oracle
    /// through the feed (review I2).
    #[test]
    fn warehouse_cdf_reads_the_change_shapes_of_delta() {
        let Some(fx) = wh_fixture(Wh::Databricks) else {
            return;
        };
        fx.run("mat");
        fx.cdf("customers", "id");
        fx.cdf("bought", "line");
        let steps: [(Change, serde_json::Value); 4] = [
            (
                (
                    "customers",
                    "UPDATE {t} SET id = 'c1b' WHERE id = 'c1';",
                    None,
                    "UPDATE",
                ),
                serde_json::json!({"moves": [["c1", "c1b"]]}),
            ),
            (
                (
                    "bought",
                    "UPDATE {t} SET line = 40 WHERE line = 4;",
                    None,
                    "MERGE",
                ),
                serde_json::json!({"moves": [[4, 40]]}),
            ),
            (
                (
                    "customers",
                    "UPDATE {t} SET city = 'Oslo' WHERE id = 'c2';",
                    None,
                    "WRITE",
                ),
                serde_json::json!({"overwrite": true}),
            ),
            (
                (
                    "customers",
                    "UPDATE {t} SET name = name WHERE id = 'c2';",
                    None,
                    "UPDATE",
                ),
                serde_json::json!({"noop": ["c2"]}),
            ),
        ];
        for (change, shape) in steps {
            fx.change_shaped(change, shape);
            let r = fx.run("mat");
            for table in ["Customer", "BOUGHT"] {
                assert_eq!(detect(&r, table).0, "databricks_cdf", "{change:?} {table}");
            }
        }
    }

    /// A history whose version has another commit time at a later version (a table replaced
    /// and written past the state's version), and a commit that is not a row change.
    #[test]
    fn warehouse_cdf_hashes_a_rewritten_history_and_a_restore() {
        let Some(fx) = wh_fixture(Wh::Databricks) else {
            return;
        };
        fx.run("mat");
        fx.cdf("customers", "id");
        fx.cdf("bought", "line");
        fx.change_shaped(
            (
                "customers",
                "UPDATE {t} SET name = 'Annie' WHERE id = 'c1';",
                None,
                "WRITE",
            ),
            serde_json::json!({"restamp": true}),
        );
        fx.change((
            "bought",
            "UPDATE {t} SET qty = 9 WHERE line = 4;",
            None,
            "RESTORE",
        ));
        let r = fx.run("mat");
        assert_eq!(detect(&r, "Customer").0, "hash");
        let why = reason(&r, "Customer");
        assert!(why.contains("no longer in its history"), "{why}");
        assert_eq!(detect(&r, "BOUGHT").0, "hash");
        assert!(
            reason(&r, "BOUGHT").contains("RESTORE"),
            "{}",
            reason(&r, "BOUGHT")
        );
    }

    /// A failure after the feed was read hashes the table with the reason, as the DuckLake
    /// feed does, instead of failing the run (review I1).
    #[test]
    fn warehouse_a_failed_feed_plan_hashes_the_table() {
        let Some(fx) = wh_fixture(Wh::Databricks) else {
            return;
        };
        fx.run("mat");
        fx.cdf("customers", "id");
        fx.change((
            "customers",
            "UPDATE {t} SET name = 'Annie' WHERE id = 'c1';",
            None,
            "UPDATE",
        ));
        FAIL_FEED_PLAN.with(|c| c.set(true));
        let r = fx.run("mat");
        assert_eq!(detect(&r, "Customer").0, "hash");
        let why = reason(&r, "Customer");
        assert!(why.contains("the change feed failed"), "{why}");
    }
}
