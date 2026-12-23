//! Bulk first load (docs/virtual-graphs.md §11). Rows of labels and keyed
//! relationship types that hold nothing yet are encoded into the exact keys
//! and values the transactional writers (`merge_node`, `set_node_acl`,
//! `merge_keyed_edge`) would commit, sorted in bounded memory into SST files
//! in a private scratch directory, ingested, and published as one commit.
//!
//! Atomicity: RocksDB ingests one column family per call, so before the
//! first ingest the publish creates the column family `bulk_load_pending_v1`
//! holding the load's id ranges, and drops it after the publishing commit.
//! An older binary refuses to open a store with a family it does not know. An
//! open that finds it with the id counters not yet advanced (the process died
//! mid-ingest) deletes exactly the keys of those id ranges, which the
//! precondition guarantees held nothing before.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use brainwire_core::acl::NodeAcl;
use brainwire_core::codec::{encode_row, Row};
use brainwire_core::ids::{EdgeId, EdgeTypeId, NodeId, TypeId};
use brainwire_core::schema::{Catalog, EdgeType, NodeType};
use brainwire_core::value::Value;
use rocksdb::{DBCompressionType, IngestExternalFileOptions, Options};
use sha2::{Digest, Sha256};

use crate::db::{Database, StoreError};
use crate::graph::{
    apply_props, check_edge_props, check_property_types, check_props, edge_key, encode_node,
    encode_node_acl, index_field_prefix, index_key, key_error, node_key, pk_key, property_value,
    GraphError,
};
use crate::txn::Cf;

/// The loader's scratch directory inside the store; removed at every open.
pub const SCRATCH_DIR: &str = "bulk-load.tmp";
/// Exists only while a publish is in flight; see the module documentation.
pub(crate) const PENDING_FAMILY: &str = "bulk_load_pending_v1";
const PENDING_KEY: &[u8] = b"load";
const EDGE_COUNTER_KEY: &[u8] = b"seq/edge";
/// Deletions one write of `recover` holds.
const UNDO_BATCH: usize = if cfg!(test) { 64 } else { 4 << 20 };
/// Largest arena chunk of a sorter: growth never copies what is already
/// buffered. A load uses `budget / 32`, at most this.
const CHUNK: usize = 16 << 20;
/// Sorted runs one family may hold; more would pile up in L0 (its slowdown
/// trigger is 40 files), so the load is refused instead.
const MAX_RUNS: usize = 32;
/// Default memory budget of one load.
pub const DEFAULT_BUDGET: usize = 1 << 30;

#[derive(Debug, thiserror::Error)]
pub enum BulkError {
    /// The store or the input does not qualify; nothing was written.
    #[error("bulk load not possible: {0}")]
    Refused(String),
    #[error("node {label} {key:?} is missing from the graph")]
    MissingEndpoint { label: String, key: String },
    #[error(transparent)]
    Graph(#[from] GraphError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl From<rocksdb::Error> for BulkError {
    fn from(e: rocksdb::Error) -> Self {
        Self::Store(e.into())
    }
}

fn refused(message: impl Into<String>) -> BulkError {
    BulkError::Refused(message.into())
}

/// Relationship types written (through any transaction, committed or not) while a bulk load is
/// open on the database. A keyless MERGE moves no id counter, so this is how publish learns
/// that a loaded type got online writes without scanning the store.
#[derive(Default)]
pub struct BulkWatch {
    armed: std::sync::atomic::AtomicBool,
    types: std::sync::Mutex<HashSet<u16>>,
}

impl BulkWatch {
    pub(crate) fn note(&self, ty: EdgeTypeId) {
        if self.armed.load(std::sync::atomic::Ordering::Relaxed) {
            self.types
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(ty.0);
        }
    }

    fn arm(&self) {
        self.types.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.armed.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn disarm(&self) {
        self.armed
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    fn written(&self, ty: EdgeTypeId) -> bool {
        self.types
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&ty.0)
    }
}

/// Families the loader writes, in ingest order.
const FAMILIES: [&str; 8] = [
    "node",
    "pk",
    "acl",
    "idx",
    "out",
    "in",
    crate::db::RELATIONSHIP_INDEX_FAMILY,
    crate::db::VECTOR_INDEX_FAMILY,
];
const NODE: usize = 0;
const PK: usize = 1;
const ACL: usize = 2;
const IDX: usize = 3;
const OUT: usize = 4;
const IN: usize = 5;
const RELATIONSHIP_IDX: usize = 6;
const VECTOR_IDX: usize = 7;

/// Builds the refusal for an equal key found while sorting a run.
type DuplicateError<'a> = dyn Fn(&[u8]) -> BulkError + 'a;

/// Unsorted key/value pairs of one family, buffered in chunks and written
/// as one sorted SST file (a run) when the load's budget is reached.
#[derive(Default)]
struct Sorter {
    chunk: usize,
    chunks: Vec<Vec<u8>>,
    /// (chunk, offset, key length, value length).
    entries: Vec<(u32, u32, u32, u32)>,
    runs: Vec<PathBuf>,
}

impl Sorter {
    fn put(&mut self, key: &[u8], value: &[u8]) {
        let len = key.len() + value.len();
        if self
            .chunks
            .last()
            .is_none_or(|c| c.capacity() - c.len() < len)
        {
            self.chunks.push(Vec::with_capacity(self.chunk.max(len)));
        }
        let chunk = self.chunks.last_mut().expect("pushed");
        let at = chunk.len();
        chunk.extend_from_slice(key);
        chunk.extend_from_slice(value);
        self.entries.push((
            (self.chunks.len() - 1) as u32,
            at as u32,
            key.len() as u32,
            value.len() as u32,
        ));
    }

    fn bytes(&self) -> usize {
        self.chunks.iter().map(Vec::capacity).sum::<usize>() + self.entries.capacity() * 16
    }

    /// Sort the buffer and write it as one run; frees the buffer.
    // ponytail: no merge phase. Runs of one family may overlap and then land in
    // L0, which RocksDB compacts after the load; past ~64 overlapping runs per
    // family (data far above the budget) later writes stall until it catches
    // up. A k-way merge of the runs is the upgrade if that matters.
    fn spill(
        &mut self,
        family: &str,
        path: PathBuf,
        duplicate: Option<&DuplicateError>,
    ) -> Result<(), BulkError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let chunks = std::mem::take(&mut self.chunks);
        let mut entries = std::mem::take(&mut self.entries);
        let key = |&(c, at, k, _): &(u32, u32, u32, u32)| {
            &chunks[c as usize][at as usize..(at + k) as usize]
        };
        entries.sort_unstable_by(|a, b| key(a).cmp(key(b)));
        if let Some(duplicate) = duplicate {
            if let Some(pair) = entries.windows(2).find(|w| key(&w[0]) == key(&w[1])) {
                return Err(duplicate(key(&pair[0])));
            }
        }
        let opts = sst_options(family);
        let mut writer = rocksdb::SstFileWriter::create(&opts);
        writer.open(&path)?;
        for e in &entries {
            let (c, at, k, v) = *e;
            let chunk = &chunks[c as usize];
            let start = (at + k) as usize;
            writer.put(key(e), &chunk[start..start + v as usize])?;
        }
        writer.finish()?;
        self.runs.push(path);
        Ok(())
    }
}

/// Same table options as the column families. Runs ingested into the last
/// level are never compacted, so they get the bottommost compression (Zstd)
/// here: `SstFileWriter` writes one compression for the whole file.
fn sst_options(family: &str) -> Options {
    let mut opts = crate::db::table_options(None, family);
    if family != crate::db::VECTOR_INDEX_FAMILY {
        opts.set_compression_type(DBCompressionType::Zstd);
    }
    opts
}

struct Label {
    ty: TypeId,
    first: u64,
    next: u64,
    /// Source keys by digest, so a node costs the same whatever its key's length.
    keys: HashMap<KeyDigest, NodeId>,
}

/// The first 128 bits of a source key's SHA-256: collision resistant, so two keys of a
/// load never share one, even keys chosen to.
type KeyDigest = [u8; 16];

/// Bytes charged to the budget per loaded node for its key map entry (digest, id and
/// the hash table's spare capacity).
const KEY_COST: usize = 40;

fn digest(key: &str) -> KeyDigest {
    Sha256::digest(key.as_bytes())[..16]
        .try_into()
        .expect("16 bytes")
}

/// A node or relationship whose key the caller declared repeated: kept here,
/// merged row by row as the transactional writer would, and written at finish.
type RepeatedNode = (Box<str>, Row, Option<Vec<u8>>);
type EdgeIdentity = (NodeId, EdgeTypeId, NodeId, Vec<String>);

pub struct BulkLoader {
    catalog: Catalog,
    typed: bool,
    scratch: PathBuf,
    budget: usize,
    /// Room the buffers need above the key maps: one chunk per active family.
    floor: usize,
    labels: HashMap<String, Label>,
    rels: HashSet<String>,
    /// Endpoints resolved from the store (primary-key entry -> id), re-checked at publish.
    external: HashMap<Vec<u8>, NodeId>,
    first_edge: u64,
    next_edge: u64,
    held: usize,
    sorters: [Sorter; FAMILIES.len()],
    repeated_nodes: BTreeMap<NodeId, RepeatedNode>,
    repeated_edges: HashMap<EdgeIdentity, (EdgeId, Row)>,
    /// Edge rows emitted per keyless type, to check for duplicate pairs across runs.
    keyless_rows: HashMap<u16, u64>,
    /// A row holds a date, a time or a duration.
    temporal: bool,
    watch: std::sync::Arc<BulkWatch>,
    files: usize,
    finished: bool,
}

fn counter(db: &Database, key: &[u8], first: u64) -> Result<u64, StoreError> {
    match db.db.get_cf(&db.cf("meta")?, key)? {
        Some(v) => Ok(u64::from_be_bytes(
            v.as_slice()
                .try_into()
                .map_err(|_| StoreError::Corrupt("id counter".into()))?,
        )),
        None => Ok(first),
    }
}

/// Half-open byte range of one node type's ids (also the range of its
/// adjacency and ACL keys, which start with the node id).
fn type_range(ty: TypeId) -> Result<(Vec<u8>, Vec<u8>), BulkError> {
    let (lo, hi) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
    Ok((
        lo.0.to_be_bytes().to_vec(),
        (hi.0 + 1).to_be_bytes().to_vec(),
    ))
}

fn range_is_empty(db: &Database, family: &'static str, (lo, hi): &(Vec<u8>, Vec<u8>)) -> bool {
    let Ok(cf) = db.cf(family) else {
        return false;
    };
    let mut it = db.db.raw_iterator_cf(&cf);
    it.seek(lo);
    it.status().is_ok() && it.key().is_none_or(|k| k >= hi.as_slice())
}

impl Database {
    /// Start a bulk load of `labels` and relationship types `rels`.
    /// Refuses (`BulkError::Refused`, nothing written) unless the store is a
    /// standalone store without a request ledger, no loaded label declares a full-text index, and no node of a
    /// loaded label and no relationship of a loaded type exists (for a
    /// relationship type whose source label is outside the load, that walks
    /// the source label's nodes). `publish_bulk` checks again, catalog
    /// included. `budget` bounds the loader's own buffers and key maps, in
    /// bytes. Rows must carry every property (NULL to remove), as a repeated
    /// key merges like consecutive transactional writes.
    pub fn bulk_loader(
        &self,
        catalog: &Catalog,
        labels: &[&str],
        rels: &[&str],
        budget: usize,
    ) -> Result<BulkLoader, BulkError> {
        if self.request_ledger.is_some() {
            return Err(refused("the store keeps a request ledger"));
        }
        if crate::replicated_apply::applied_state(self)
            .map_err(|e| refused(e.to_string()))?
            .is_some()
        {
            return Err(refused("the store is a replicated (quorum) store"));
        }
        // Armed before the checks below, so a write between them and the publish is seen.
        let watch = std::sync::Arc::clone(&self.bulk_watch);
        watch.arm();
        let mut loaded = HashMap::new();
        for &label in labels {
            let ty = catalog
                .node_type(label)
                .ok_or_else(|| GraphError::UnknownLabel(label.into()))?;
            if !ty.fulltext.is_empty() {
                return Err(refused(format!(
                    "{label} has a full-text index, which the loader does not build"
                )));
            }
            if !range_is_empty(self, "node", &type_range(ty.id)?) {
                return Err(refused(format!("{label} already holds nodes")));
            }
            let first = counter(self, &crate::alloc::node_counter_key(ty.id), 0)?;
            loaded.insert(
                label.to_string(),
                Label {
                    ty: ty.id,
                    first,
                    next: first,
                    keys: HashMap::new(),
                },
            );
        }
        let types: HashSet<TypeId> = loaded.values().map(|l| l.ty).collect();
        for &rel in rels {
            let et = catalog
                .edge_type(rel)
                .ok_or_else(|| GraphError::UnknownEdgeType(rel.into()))?;
            check_rel_is_empty(self, et, &types)?;
        }
        let scratch = self.directory().join(SCRATCH_DIR);
        remove_scratch(&scratch).map_err(StoreError::Corrupt)?;
        let mut private = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut private, 0o700);
        private
            .create(&scratch)
            .map_err(|e| StoreError::Corrupt(format!("bulk scratch: {e}")))?;
        let first_edge = counter(self, EDGE_COUNTER_KEY, 1)?;
        let chunk = (budget / 32).clamp(1, CHUNK);
        Ok(BulkLoader {
            catalog: catalog.clone(),
            typed: self.has_typed_property_format(),
            scratch,
            budget,
            floor: (6
                + usize::from(self.has_relationship_index_format())
                + usize::from(self.has_vector_index_format()))
                * chunk,
            labels: loaded,
            rels: rels.iter().map(|r| r.to_string()).collect(),
            external: HashMap::new(),
            first_edge,
            next_edge: first_edge,
            held: 0,
            sorters: std::array::from_fn(|_| Sorter {
                chunk,
                ..Sorter::default()
            }),
            repeated_nodes: BTreeMap::new(),
            repeated_edges: HashMap::new(),
            keyless_rows: HashMap::new(),
            temporal: false,
            watch,
            files: 0,
            finished: false,
        })
    }
}

/// A source outside the load may already hold edges of this type: the loader writes only
/// into types that are empty (a keyless edge writes no counter, so publish asks again).
fn check_rel_is_empty(
    db: &Database,
    et: &EdgeType,
    loaded: &HashSet<TypeId>,
) -> Result<(), BulkError> {
    for (src, _) in &et.signatures {
        if loaded.contains(src) {
            continue;
        }
        let txn = db.begin();
        let mut found = false;
        crate::graph::visit_nodes_of_type::<GraphError>(&txn, *src, |id| {
            crate::graph::visit_edges_of_type::<GraphError>(
                &txn,
                crate::txn::Cf::Out,
                id,
                et.id,
                |_| {
                    found = true;
                    Ok(())
                },
            )
        })?;
        if found {
            return Err(refused(format!("{} already holds relationships", et.name)));
        }
    }
    Ok(())
}

/// A keyed relationship takes the next id; a keyless one is the pair's single
/// relationship, `EdgeId::MERGED`, as the online MERGE stores it (no counter moves).
fn edge_id(next: &mut u64, keyless: bool) -> Result<EdgeId, BulkError> {
    if keyless {
        return Ok(EdgeId::MERGED);
    }
    let id = EdgeId::new(0, *next).map_err(GraphError::from)?;
    *next += 1;
    Ok(id)
}

fn edge_family(family: usize) -> bool {
    matches!(family, OUT | IN | 6)
}

/// The refusal for an equal key in an edge family: one pair written twice.
fn duplicate_pair(catalog: &Catalog, family: usize, key: &[u8]) -> BulkError {
    let decoded = (family != 6)
        .then(|| crate::graph::decode_edge_key(key).ok())
        .flatten();
    match decoded {
        Some((a, ty, b, _)) => {
            let (src, dst) = if family == IN { (b, a) } else { (a, b) };
            let name = catalog
                .edge_types
                .iter()
                .find(|et| et.id == ty)
                .map_or("?", |et| et.name.as_str());
            refused(format!(
                "{name} got the pair (node {}, node {}) twice without repeated=true",
                src.0, dst.0
            ))
        }
        None => refused("a relationship pair was given twice without repeated=true"),
    }
}

fn remove_scratch(dir: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("cannot remove {}: {e}", dir.display()))
        }
        _ => Ok(()),
    }
}

/// At open: remove a stopped load's scratch files and undo a publish that
/// did not finish, within the id ranges its pending record holds. A family
/// without a record (the commit landed, or the record was never written) is
/// dropped without touching data.
pub(crate) fn recover(db: &mut rocksdb::DB, path: &Path) -> Result<(), StoreError> {
    remove_scratch(&path.join(SCRATCH_DIR)).map_err(StoreError::Corrupt)?;
    let Some(pending) = db.cf_handle(PENDING_FAMILY) else {
        return Ok(());
    };
    if let Some(bytes) = db.get_cf(&pending, PENDING_KEY)? {
        let (ranges, rels) = parse_pending(&bytes)?;
        let cf = |name: &'static str| {
            db.cf_handle(name)
                .ok_or(StoreError::MissingColumnFamily(name))
        };
        // The publishing commit deletes the record: present means not published.
        let mut batch = rocksdb::WriteBatch::default();
        let ids: Vec<(u64, u64)> = ranges
            .iter()
            .map(|&(ty, first, next)| {
                let lo = NodeId::new(0, TypeId(ty), first)
                    .map_err(|e| StoreError::Corrupt(e.to_string()))?;
                Ok((lo.0, lo.0 + (next - first)))
            })
            .collect::<Result<_, StoreError>>()?;
        let ours = |id: u64| ids.iter().any(|&(lo, hi)| lo <= id && id < hi);
        let tail = |bytes: &[u8]| {
            let tail = bytes.get(bytes.len().saturating_sub(8)..)?;
            Some(u64::from_be_bytes(tail.try_into().ok()?))
        };
        // Node rows, ACLs and adjacency start with the node id.
        for &(lo, hi) in &ids {
            for family in ["node", "acl", "out", "in"] {
                batch.delete_range_cf(&cf(family)?, lo.to_be_bytes(), hi.to_be_bytes());
            }
        }
        // A relationship to a node that was already stored starts with that node's id in one
        // or both directions. Its type held nothing before the load.
        if !rels.is_empty() {
            for family in ["out", "in"] {
                delete_matching(db, &cf(family)?, &mut batch, |key, _| {
                    Ok(rels.contains(&crate::graph::decode_edge_key(key)?.1 .0))
                })?;
            }
        }
        // Both directions of a relationship index end in the outgoing edge key.
        if let Some(handle) = db.cf_handle(crate::db::RELATIONSHIP_INDEX_FAMILY) {
            delete_matching(db, &handle, &mut batch, |key, _| {
                let edge = &key[key
                    .len()
                    .saturating_sub(crate::relationship_index::EDGE_KEY_BYTES)..];
                let (src, ty, _, _) = crate::graph::decode_edge_key(edge)?;
                Ok(ours(src.0) || rels.contains(&ty.0))
            })?;
        }
        if let Some(handle) = db.cf_handle(crate::db::VECTOR_INDEX_FAMILY) {
            delete_matching(db, &handle, &mut batch, |key, _| {
                Ok(tail(key).is_some_and(ours))
            })?;
        }
        // Index keys end with the node id, pk values are the node id.
        delete_matching(db, &cf("idx")?, &mut batch, |key, _| {
            Ok(tail(key).is_some_and(ours))
        })?;
        delete_matching(db, &cf("pk")?, &mut batch, |_, value| {
            Ok(tail(value).is_some_and(ours))
        })?;
        // Last and synced: until it lands, the next open repeats the whole undo.
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(true);
        batch.delete_cf(&pending, PENDING_KEY);
        db.write_opt(batch, &opts)?;
    }
    db.drop_cf(PENDING_FAMILY)?;
    Ok(())
}

/// Deletes the entries `ours` selects, a bounded batch at a time: undoing a load of any size
/// must fit the memory of the server that is starting.
fn delete_matching(
    db: &rocksdb::DB,
    cf: &impl rocksdb::AsColumnFamilyRef,
    batch: &mut rocksdb::WriteBatch,
    ours: impl Fn(&[u8], &[u8]) -> Result<bool, StoreError>,
) -> Result<(), StoreError> {
    for item in db.iterator_cf(cf, rocksdb::IteratorMode::Start) {
        let (key, value) = item?;
        if ours(&key, &value)? {
            batch.delete_cf(cf, &key);
            if batch.size_in_bytes() >= UNDO_BATCH {
                // Synced: a power loss must not tear one batch and keep a later one.
                let mut opts = rocksdb::WriteOptions::default();
                opts.set_sync(true);
                db.write_opt(std::mem::take(batch), &opts)?;
            }
        }
    }
    Ok(())
}

/// Node id ranges (type, first seq, next seq) of a load.
type NodeRanges = Vec<(u16, u64, u64)>;

/// `{"nodes": [[type, first seq, next seq], ...], "rels": [type, ...]}`. `rels` names the loaded
/// relationship types, only when an end node was already stored. Versions up to 0.43 wrote the
/// `nodes` list alone.
fn parse_pending(bytes: &[u8]) -> Result<(NodeRanges, Vec<u16>), StoreError> {
    let bad = || StoreError::Corrupt("bulk-load pending record".into());
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| bad())?;
    let n = |r: &serde_json::Value, i: usize| {
        r.get(i).and_then(serde_json::Value::as_u64).ok_or_else(bad)
    };
    let nodes = value
        .get("nodes")
        .unwrap_or(&value)
        .as_array()
        .ok_or_else(bad)?
        .iter()
        .map(|r| {
            let (ty, first, next) = (n(r, 0)?, n(r, 1)?, n(r, 2)?);
            if ty > u64::from(TypeId::MAX) || next < first {
                return Err(bad());
            }
            Ok((ty as u16, first, next))
        })
        .collect::<Result<_, StoreError>>()?;
    let rels = match value.get("rels") {
        Some(rels) => serde_json::from_value(rels.clone()).map_err(|_| bad())?,
        None => Vec::new(),
    };
    Ok((nodes, rels))
}

/// A load whose rows are all in sorted runs, ready for `Database::publish_bulk`.
/// Dropping it removes its scratch files.
pub struct PreparedLoad {
    catalog: Catalog,
    /// (type, first seq, next seq) per loaded label.
    labels: Vec<(TypeId, u64, u64)>,
    first_edge: u64,
    next_edge: u64,
    /// Keyless relationship types of the load: their online writes move no counter.
    keyless: Vec<String>,
    /// Ids of every relationship type of the load.
    rels: Vec<u16>,
    temporal: bool,
    watch: std::sync::Arc<BulkWatch>,
    external: HashMap<Vec<u8>, NodeId>,
    runs: [Vec<PathBuf>; FAMILIES.len()],
    scratch: PathBuf,
    published: bool,
}

impl Drop for PreparedLoad {
    fn drop(&mut self) {
        self.watch.disarm();
        if !self.published {
            let _ = remove_scratch(&self.scratch);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Test hook: fail the publish after this many families were ingested.
    static STOP_AFTER_INGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Test hook: fail at this point of `publish_bulk` (1 the record, 2 the drop).
    static FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

fn injected(_point: u8) -> Result<(), StoreError> {
    #[cfg(test)]
    if FAIL_AT.with(|f| f.get()) == _point {
        FAIL_AT.with(|f| f.set(0));
        return Err(StoreError::Corrupt("injected by the test hook".into()));
    }
    Ok(())
}

impl Database {
    /// Ingest a prepared load and publish it as one commit; returns its commit
    /// sequence. Exclusive (`&mut self`): no transaction or snapshot of this
    /// handle is open meanwhile. The checks of `bulk_loader` are repeated
    /// first and refuse (`BulkError::Refused`) before anything is written. A
    /// failure after that leaves the store uncertain: drop this handle; the
    /// next open undoes the partial ingest.
    pub fn publish_bulk(&mut self, mut load: PreparedLoad) -> Result<u64, BulkError> {
        // An index declared meanwhile would miss the loaded nodes.
        if self.catalog()?.as_ref() != Some(&load.catalog) {
            return Err(refused("the catalog changed during the load"));
        }
        for &(ty, first, _) in &load.labels {
            if counter(self, &crate::alloc::node_counter_key(ty), 0)? != first
                || !range_is_empty(self, "node", &type_range(ty)?)
            {
                return Err(refused("a loaded label changed during the load"));
            }
        }
        // Counters do not move when a node is deleted, so each endpoint taken from the
        // store is re-read: one point lookup per distinct endpoint, cheaper than holding
        // a snapshot (which would pin the store's compaction for the whole load). The
        // publish is exclusive, so nothing can change the entries after this check.
        {
            let txn = self.begin();
            for (pk, id) in &load.external {
                let current = txn.with_get(Cf::Pk, pk, |v| {
                    v.map(crate::graph::node_id_value).transpose()
                })?;
                if current != Some(*id) {
                    return Err(refused("a node an edge points to changed during the load"));
                }
            }
        }
        if counter(self, EDGE_COUNTER_KEY, 1)? != load.first_edge {
            return Err(refused("relationships were written during the load"));
        }
        // A keyless MERGE moves no counter: the watch armed at `bulk_loader` saw it instead.
        for rel in &load.keyless {
            if load
                .catalog
                .edge_type(rel)
                .is_some_and(|et| load.watch.written(et.id))
            {
                return Err(refused("relationships were written during the load"));
            }
        }
        let nodes: Vec<_> = load
            .labels
            .iter()
            .map(|&(ty, first, next)| serde_json::json!([ty.0, first, next]))
            .collect();
        let mut record = serde_json::json!({ "nodes": nodes });
        if !load.external.is_empty() {
            record["rels"] = serde_json::json!(load.rels);
        }
        let record = record.to_string();
        if load.temporal {
            self.ensure_temporal_format()?;
        }
        // From here a failure leaves the store uncertain: the handle stops
        // writing until a reopen runs `recover`.
        let created = self
            .db
            .create_cf(PENDING_FAMILY, &Options::default())
            .map_err(StoreError::from)
            .and_then(|()| injected(1))
            .and_then(|()| {
                let mut sync = rocksdb::WriteOptions::default();
                sync.set_sync(true);
                Ok(self
                    .db
                    .put_cf_opt(&self.cf(PENDING_FAMILY)?, PENDING_KEY, record, &sync)?)
            });
        if let Err(error) = created {
            self.committer.mark_uncertain();
            return Err(error.into());
        }
        let db = &*self;
        let seq = db.committer.publish_external(db, |batch| {
            let mut ingest = IngestExternalFileOptions::default();
            ingest.set_move_files(true);
            #[cfg(test)]
            let mut ingested = 0;
            for (family, runs) in FAMILIES.iter().zip(&load.runs) {
                if !runs.is_empty() {
                    db.db
                        .ingest_external_file_cf_opts(&db.cf(family)?, &ingest, runs.clone())?;
                    #[cfg(test)]
                    {
                        ingested += 1;
                        if STOP_AFTER_INGESTS.with(|s| s.get()) == ingested {
                            STOP_AFTER_INGESTS.with(|s| s.set(0));
                            return Err(StoreError::Corrupt("stopped by the test hook".into()));
                        }
                    }
                }
            }
            let meta = db.cf("meta")?;
            // As transactions: no counter for a label that got no node.
            for &(ty, first, next) in &load.labels {
                if next != first {
                    batch.put_cf(
                        &meta,
                        crate::alloc::node_counter_key(ty),
                        next.to_be_bytes(),
                    );
                }
            }
            if load.next_edge != load.first_edge {
                batch.put_cf(&meta, EDGE_COUNTER_KEY, load.next_edge.to_be_bytes());
            }
            batch.delete_cf(&db.cf(PENDING_FAMILY)?, PENDING_KEY);
            Ok(())
        })?;
        // Published. If the empty family cannot be dropped, the load stays
        // committed; the handle stops writing and the next open drops it.
        if injected(2)
            .and_then(|()| Ok(self.db.drop_cf(PENDING_FAMILY)?))
            .is_err()
        {
            self.committer.mark_uncertain();
        }
        self.clear_id_cache_after_apply();
        load.published = true;
        let _ = remove_scratch(&load.scratch);
        Ok(seq)
    }
}

impl BulkLoader {
    /// Bytes the loader holds now (key maps and buffered rows), against its budget.
    pub fn held_bytes(&self) -> usize {
        self.held + self.sorters.iter().map(Sorter::bytes).sum::<usize>()
    }

    /// Add one node row, as `merge_node` then (`acl`) `set_node_acl` would.
    /// A key seen before must have been declared `repeated` at its first row:
    /// such rows merge in memory (last write wins) and are written at finish.
    pub fn node(
        &mut self,
        label: &str,
        key: &str,
        props: &BTreeMap<String, Value>,
        acl: Option<&NodeAcl>,
        repeated: bool,
    ) -> Result<(), BulkError> {
        check_props(props)?;
        self.temporal |= props.values().any(|v| v.temporal().is_some());
        let acl = acl.map(encode_node_acl).transpose()?;
        let Some(l) = self.labels.get_mut(label) else {
            return Err(match self.catalog.node_type(label) {
                Some(_) => refused(format!("{label} is not part of the load")),
                None => GraphError::UnknownLabel(label.into()).into(),
            });
        };
        let k = digest(key);
        if let Some(&id) = l.keys.get(&k) {
            let ty = self.catalog.node_type(label).expect("loaded label");
            let Some((_, row, stored_acl)) = self.repeated_nodes.get_mut(&id) else {
                return Err(refused(format!("{label} key {key:?} repeats undeclared")));
            };
            row.schema_version = self.catalog.version;
            row.columns.retain(|c, _| !ty.retired_columns.contains(c));
            apply_props(row, &ty.columns, props);
            if self.typed {
                check_property_types(row, &ty.columns, label)?;
            }
            *stored_acl = acl;
            return Ok(());
        }
        let id = NodeId::new(0, l.ty, l.next).map_err(GraphError::from)?;
        l.next += 1;
        l.keys.insert(k, id);
        self.held += KEY_COST;
        let ty = self.catalog.node_type(label).expect("loaded label");
        let mut row = Row {
            schema_version: self.catalog.version,
            ..Row::default()
        };
        apply_props(&mut row, &ty.columns, props);
        if self.typed {
            check_property_types(&row, &ty.columns, label)?;
        }
        if repeated {
            self.held += key.len() + 512;
            self.repeated_nodes.insert(id, (key.into(), row, acl));
        } else {
            emit_node(&mut self.sorters, ty, id, key, &row, acl.as_deref());
        }
        self.within_budget()
    }

    /// Add one relationship row, as `merge_keyed_edge` (keyed type) or `merge_edge`
    /// (keyless type: one relationship per source and target, props merged) would, one direction. Endpoints are nodes of this load or nodes already in the store
    /// (`db` is the store the loader was created on). A merge key (for a keyless type,
    /// a source and target pair) that may repeat must be declared `repeated` on every one of
    /// its rows.
    pub fn edge(
        &mut self,
        db: &Database,
        rel: &str,
        (src_label, src_key): (&str, &str),
        (dst_label, dst_key): (&str, &str),
        props: &BTreeMap<String, Value>,
        repeated: bool,
    ) -> Result<(), BulkError> {
        check_edge_props(props)?;
        self.temporal |= props.values().any(|v| v.temporal().is_some());
        let et = self
            .catalog
            .edge_type(rel)
            .ok_or_else(|| GraphError::UnknownEdgeType(rel.into()))?;
        if !self.rels.contains(rel) {
            return Err(refused(format!("{rel} is not part of the load")));
        }
        for field in &et.merge_key_fields {
            if !matches!(props.get(field), Some(Value::Str(v)) if !v.is_empty()) {
                return Err(key_error(field).into());
            }
        }
        let [src, dst] = [(src_label, src_key), (dst_label, dst_key)].map(|(label, key)| {
            resolve(
                (&self.catalog, &self.labels),
                (&mut self.external, &mut self.held),
                db,
                label,
                key,
            )
        });
        let (src, dst) = (src?, dst?);
        if !et.signatures.contains(&(src.type_id(), dst.type_id())) {
            return Err(GraphError::BadSignature(et.name.clone()).into());
        }
        let keyless = et.merge_key_fields.is_empty();
        let new_row = || -> Result<Row, BulkError> {
            let mut row = Row {
                schema_version: self.catalog.version,
                ..Row::default()
            };
            apply_props(&mut row, &et.columns, props);
            if self.typed {
                check_property_types(&row, &et.columns, &et.name)?;
            }
            Ok(row)
        };
        if repeated {
            let identity = (
                src,
                et.id,
                dst,
                et.merge_key_fields
                    .iter()
                    .map(|f| match &props[f] {
                        Value::Str(s) => s.clone(),
                        _ => unreachable!("checked above"),
                    })
                    .collect(),
            );
            if let Some((_, row)) = self.repeated_edges.get_mut(&identity) {
                row.schema_version = self.catalog.version;
                apply_props(row, &et.columns, props);
                if self.typed {
                    check_property_types(row, &et.columns, &et.name)?;
                }
                return Ok(());
            }
            let row = new_row()?;
            let id = edge_id(&mut self.next_edge, keyless)?;
            self.held += 1024;
            self.repeated_edges.insert(identity, (id, row));
        } else {
            let row = new_row()?;
            let id = edge_id(&mut self.next_edge, keyless)?;
            if keyless {
                *self.keyless_rows.entry(et.id.0).or_default() += 1;
            }
            emit_edge(&mut self.sorters, et, (src, dst, id), &row);
        }
        self.within_budget()
    }

    /// Runs of the outgoing family may overlap, and an overlapping run silently shadows
    /// the keys of an older one. A keyless pair given twice produces one key twice: within a
    /// run the spill refuses it; across runs only a count can tell, so the runs are read
    /// back through a scratch database (shadowed keys vanish) and each keyless type's
    /// distinct keys compared with the rows emitted for it. No per-pair memory is kept.
    fn check_keyless_pairs(&self) -> Result<(), BulkError> {
        let runs = &self.sorters[OUT].runs;
        if runs.len() < 2 || self.keyless_rows.is_empty() {
            return Ok(());
        }
        let dir = self.scratch.join("duplicate-check");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = rocksdb::DB::open(&opts, &dir).map_err(StoreError::from)?;
        let mut ingest = IngestExternalFileOptions::default();
        ingest.set_move_files(false);
        db.ingest_external_file_opts(&ingest, runs.clone())
            .map_err(StoreError::from)?;
        let mut seen: HashMap<u16, u64> = HashMap::new();
        for item in db.iterator(rocksdb::IteratorMode::Start) {
            let (key, _) = item.map_err(StoreError::from)?;
            let (_, ty, _, _) = crate::graph::decode_edge_key(&key)?;
            if self.keyless_rows.contains_key(&ty.0) {
                *seen.entry(ty.0).or_default() += 1;
            }
        }
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
        for (ty, rows) in &self.keyless_rows {
            if seen.get(ty).copied().unwrap_or(0) != *rows {
                let name = self
                    .catalog
                    .edge_types
                    .iter()
                    .find(|et| et.id.0 == *ty)
                    .map_or("?", |et| et.name.as_str());
                return Err(refused(format!(
                    "{name} got the same pair twice without repeated=true"
                )));
            }
        }
        Ok(())
    }

    fn run_path(&mut self, family: usize) -> PathBuf {
        self.files += 1;
        self.scratch
            .join(format!("{}-{:06}.sst", FAMILIES[family], self.files))
    }

    /// Spill the largest buffers until the load fits its budget again.
    /// Refuses once the key maps leave the buffers less than six chunks (runs
    /// would shrink towards one row each) or a family reaches `MAX_RUNS`.
    fn within_budget(&mut self) -> Result<(), BulkError> {
        if self.held + self.floor > self.budget {
            return Err(refused(format!(
                "the key maps leave less than {} of the {}-byte bulk memory budget",
                self.floor, self.budget
            )));
        }
        loop {
            let buffered: usize = self.sorters.iter().map(Sorter::bytes).sum();
            if self.held + buffered <= self.budget {
                return Ok(());
            }
            let (largest, bytes) = self
                .sorters
                .iter()
                .map(Sorter::bytes)
                .enumerate()
                .max_by_key(|(_, b)| *b)
                .expect("six sorters");
            // One run is left for `finish`.
            if self.sorters[largest].runs.len() + 1 >= MAX_RUNS || bytes == 0 {
                return Err(refused(format!(
                    "{} would need more than {MAX_RUNS} sorted runs in a {}-byte budget",
                    FAMILIES[largest], self.budget
                )));
            }
            let path = self.run_path(largest);
            let catalog = &self.catalog;
            let duplicate = |key: &[u8]| duplicate_pair(catalog, largest, key);
            self.sorters[largest].spill(
                FAMILIES[largest],
                path,
                edge_family(largest).then_some(&duplicate),
            )?;
        }
    }

    /// Write the remaining rows as sorted runs. Publish the result with
    /// `Database::publish_bulk`.
    pub fn finish(mut self) -> Result<PreparedLoad, BulkError> {
        for (id, (key, row, acl)) in std::mem::take(&mut self.repeated_nodes) {
            let ty = self
                .catalog
                .node_types
                .iter()
                .find(|t| t.id == id.type_id());
            let ty = ty.expect("loaded type");
            emit_node(&mut self.sorters, ty, id, &key, &row, acl.as_deref());
        }
        for ((src, ty, dst, _), (id, row)) in std::mem::take(&mut self.repeated_edges) {
            let et = self.catalog.edge_types.iter().find(|t| t.id == ty);
            let et = et.expect("loaded type");
            if et.merge_key_fields.is_empty() {
                *self.keyless_rows.entry(et.id.0).or_default() += 1;
            }
            emit_edge(&mut self.sorters, et, (src, dst, id), &row);
        }
        let paths: Vec<PathBuf> = (0..FAMILIES.len()).map(|f| self.run_path(f)).collect();
        let catalog = &self.catalog;
        std::thread::scope(|s| {
            let jobs: Vec<_> = self
                .sorters
                .iter_mut()
                .zip(paths)
                .enumerate()
                .map(|(family, (sorter, path))| {
                    s.spawn(move || {
                        let duplicate = |key: &[u8]| duplicate_pair(catalog, family, key);
                        sorter.spill(
                            FAMILIES[family],
                            path,
                            edge_family(family).then_some(&duplicate),
                        )
                    })
                })
                .collect();
            jobs.into_iter()
                .try_for_each(|j| j.join().expect("spill thread"))
        })?;
        self.check_keyless_pairs()?;
        self.finished = true;
        Ok(PreparedLoad {
            catalog: self.catalog.clone(),
            labels: self
                .labels
                .values()
                .map(|l| (l.ty, l.first, l.next))
                .collect(),
            first_edge: self.first_edge,
            next_edge: self.next_edge,
            keyless: self
                .rels
                .iter()
                .filter(|r| {
                    self.catalog
                        .edge_type(r)
                        .is_some_and(|et| et.merge_key_fields.is_empty())
                })
                .cloned()
                .collect(),
            rels: self
                .rels
                .iter()
                .filter_map(|r| Some(self.catalog.edge_type(r)?.id.0))
                .collect(),
            temporal: self.temporal,
            watch: std::sync::Arc::clone(&self.watch),
            external: std::mem::take(&mut self.external),
            runs: std::array::from_fn(|f| std::mem::take(&mut self.sorters[f].runs)),
            scratch: self.scratch.clone(),
            published: false,
        })
    }
}

/// A label of the load resolves through the load's own keys. A label declared in the
/// catalog but outside the load resolves through the store's primary-key entry, read
/// now and remembered (`external`, charged to `held`) for the publish check.
fn resolve(
    (catalog, labels): (&Catalog, &HashMap<String, Label>),
    (external, held): (&mut HashMap<Vec<u8>, NodeId>, &mut usize),
    db: &Database,
    label: &str,
    key: &str,
) -> Result<NodeId, BulkError> {
    let missing = || BulkError::MissingEndpoint {
        label: label.into(),
        key: key.into(),
    };
    if let Some(l) = labels.get(label) {
        return l.keys.get(&digest(key)).copied().ok_or_else(missing);
    }
    let ty = catalog
        .node_type(label)
        .ok_or_else(|| GraphError::UnknownLabel(label.into()))?
        .id;
    let pk = pk_key(key, ty);
    if let Some(id) = external.get(&pk) {
        return Ok(*id);
    }
    let id = crate::graph::find_typed_entity_id(&db.begin(), key, ty)?.ok_or_else(missing)?;
    *held += pk.len() + KEY_COST;
    external.insert(pk, id);
    Ok(id)
}

fn emit_node(
    sorters: &mut [Sorter; FAMILIES.len()],
    ty: &NodeType,
    id: NodeId,
    key: &str,
    row: &Row,
    acl: Option<&[u8]>,
) {
    sorters[NODE].put(&node_key(id), &encode_node(key, row));
    sorters[PK].put(&pk_key(key, ty.id), &id.0.to_be_bytes());
    if let Some(acl) = acl {
        sorters[ACL].put(&node_key(id), acl);
    }
    for field in &ty.indexed {
        let prefix = index_field_prefix(ty.id, field);
        let open = ty.index_holds_infinities(field);
        if let Some(k) =
            property_value(row, ty, field).and_then(|v| index_key(&prefix, v, id, open))
        {
            sorters[IDX].put(&k, &[]);
        }
    }
    for (k, code) in crate::vector::entries(ty, id, row) {
        sorters[VECTOR_IDX].put(&k, &code);
    }
}

fn emit_edge(
    sorters: &mut [Sorter; FAMILIES.len()],
    et: &EdgeType,
    (src, dst, id): (NodeId, NodeId, EdgeId),
    row: &Row,
) {
    let edge = edge_key(src, et.id, dst, id);
    sorters[OUT].put(&edge, &encode_row(row));
    crate::relationship_index::bulk_entries(et, &edge, row, |key, value| {
        sorters[RELATIONSHIP_IDX].put(key, value)
    });
    sorters[IN].put(&edge_key(dst, et.id, src, id), &[]);
}

impl Drop for BulkLoader {
    fn drop(&mut self) {
        if !self.finished {
            self.watch.disarm();
            let _ = remove_scratch(&self.scratch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig, COLUMN_FAMILIES};
    use crate::graph::{
        check_invariants, clear_node_acl, detach_delete, find_typed_entity_id, merge_edge,
        merge_keyed_edge, merge_node, set_node_acl,
    };
    use crate::txn::{Cf, Txn};
    use brainwire_core::schema::GraphMapping;

    const MAPPING: &str = r#"{"version":"1",
      "nodes":[{"label":"Person","properties":["name","age","score","active","tags"],
                "indexed_fields":["name","age"]},
               {"label":"City","properties":["title"]},
               {"label":"Tag","properties":["name"],"indexed_fields":["name"]}],
      "edges":[{"type":"LIVES_IN","from":{"label":"Person"},"to":{"label":"City"},
                "properties":["edge_key","since"],"merge_key_fields":["edge_key"]},
               {"type":"VISITED","from":{"label":"Person"},"to":{"label":"City"},
                "properties":["since","note"]}]}"#;

    type Props = BTreeMap<String, Value>;

    const ALL_CF: [Cf; 11] = [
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
    ];

    fn props(pairs: &[(&str, Value)]) -> Props {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn s(v: &str) -> Value {
        Value::Str(v.into())
    }

    fn acl(user: &str) -> NodeAcl {
        NodeAcl {
            allow: vec![format!("user:{user}")],
            ..NodeAcl::default()
        }
    }

    fn day() -> Value {
        Value::Temporal(brainwire_core::temporal::Temporal::Date(20_810))
    }

    fn zoned() -> Value {
        use brainwire_core::temporal::{parse, Kind};
        Value::Temporal(parse(Kind::DateTime, "2026-12-23T10:00[Europe/Paris]").unwrap())
    }

    /// (label, key, props, acl): every property present, NULL where absent.
    fn nodes() -> Vec<(&'static str, &'static str, Props, Option<NodeAcl>)> {
        let person = |name: Value, age: Value, extra: &[(&str, Value)]| {
            let mut p = props(&[
                ("name", name),
                ("age", age),
                ("score", Value::Float(1.5)),
                ("active", Value::Bool(true)),
                ("tags", Value::List(vec![Value::Float(0.5), Value::Int(2)])),
            ]);
            p.extend(props(extra));
            p
        };
        vec![
            (
                "Person",
                "p1",
                person(s("Ann"), Value::Int(30), &[]),
                Some(acl("a")),
            ),
            (
                "Person",
                "p2",
                person(Value::Null, zoned(), &[("nick", s("b")), ("born", day())]),
                None,
            ),
            (
                "Person",
                "p3",
                person(s("Cy"), Value::Int(1), &[]),
                Some(acl("c")),
            ),
            ("City", "c1", props(&[("title", s("Rio"))]), None),
            // A repeated key: the last row wins, its ACL cleared and its index entries moved.
            ("Person", "p3", person(s("Cyd"), Value::Null, &[]), None),
            (
                "City",
                "c2",
                props(&[("title", Value::Map(Default::default()))]),
                Some(acl("z")),
            ),
            (
                "Person",
                "p4",
                person(s("Ann"), Value::Float(30.0), &[]),
                Some(acl("d")),
            ),
        ]
    }

    /// (key, source, target, since): "e3" repeats on one pair and again on another.
    fn edges() -> Vec<(&'static str, &'static str, &'static str, Value)> {
        vec![
            ("e1", "p1", "c1", day()),
            ("e3", "p3", "c2", Value::Int(1)),
            ("e2", "p2", "c1", Value::Null),
            ("e3", "p3", "c2", Value::Int(2)),
            ("e3", "p1", "c2", Value::Int(3)),
        ]
    }

    fn open(dir: &Path) -> (Resources, Database, Catalog) {
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir, &res).unwrap();
        let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
        let catalog = db.apply_ontology(&mapping).unwrap();
        (res, db, catalog)
    }

    fn vector_on_tags(txn: &mut Txn) {
        let index = brainwire_core::schema::VectorIndex {
            id: 0,
            name: String::new(),
            property: "tags".into(),
            dimensions: 2,
            similarity: brainwire_core::vector::Similarity::Cosine,
            populating: true,
        };
        crate::vector::create_vector_index(txn, "Person", index, false).unwrap();
    }

    fn edge_props(key: &str, since: &Value) -> Props {
        props(&[("edge_key", s(key)), ("since", since.clone())])
    }

    fn load_by_transactions(db: &Database, catalog: &Catalog) {
        for chunk in nodes().chunks(2) {
            let mut txn = db.begin();
            for (label, key, p, a) in chunk {
                let id = merge_node(&mut txn, catalog, label, key, p).unwrap();
                match a {
                    Some(a) => set_node_acl(&mut txn, id, a).unwrap(),
                    None => clear_node_acl(&mut txn, id).unwrap(),
                }
            }
            txn.commit().unwrap();
        }
        let mut txn = db.begin();
        for (key, src, dst, since) in edges() {
            let find = |label, key| {
                let ty = catalog.node_type(label).unwrap().id;
                find_typed_entity_id(&txn, key, ty).unwrap().unwrap()
            };
            let (src, dst) = (find("Person", src), find("City", dst));
            merge_keyed_edge::<GraphError>(
                &mut txn,
                catalog,
                src,
                "LIVES_IN",
                dst,
                false,
                &edge_props(key, &since),
                |_| Ok(()),
            )
            .unwrap();
        }
        txn.commit().unwrap();
    }

    fn bulk_loader(db: &Database, catalog: &Catalog, budget: usize) -> BulkLoader {
        db.bulk_loader(catalog, &["Person", "City"], &["LIVES_IN"], budget)
            .unwrap()
    }

    fn feed(db: &Database, load: &mut BulkLoader) {
        let all = nodes();
        for (label, key, p, a) in &all {
            let repeated = all.iter().filter(|n| n.1 == *key).count() > 1;
            load.node(label, key, p, a.as_ref(), repeated).unwrap();
        }
        let all = edges();
        for (key, src, dst, since) in &all {
            let repeated = all.iter().filter(|e| e.0 == *key).count() > 1;
            load.edge(
                db,
                "LIVES_IN",
                ("Person", src),
                ("City", dst),
                &edge_props(key, since),
                repeated,
            )
            .unwrap();
        }
    }

    /// Every family's content, without the values that must differ: the id
    /// counters (transactions reserve blocks of `id_block`, the loader exactly
    /// what it used) and the commit sequence (one commit per batch vs one).
    type Content = BTreeMap<&'static str, Vec<(Vec<u8>, Vec<u8>)>>;

    fn content(db: &Database) -> Content {
        let txn = db.begin();
        COLUMN_FAMILIES
            .iter()
            .map(|&name| {
                let cf = ALL_CF.into_iter().find(|c| c.name() == name).unwrap();
                let mut rows = txn.scan_prefix(cf, &[]).unwrap();
                if cf == Cf::Meta {
                    // Kept by the committer, recounted after a bulk publish.
                    rows.retain(|(k, _)| !k.starts_with(crate::counts::PREFIX));
                    for (k, v) in &mut rows {
                        if k.starts_with(b"seq/") || k == b"commit/sequence" {
                            v.clear();
                        }
                    }
                }
                (name, rows)
            })
            .collect()
    }

    #[test]
    fn lazy_formats_and_bulk_indexes_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let (res, mut db, _) = open(dir.path());
        assert!(!db.has_relationship_index_format());
        let mut txn = db.begin();
        assert!(
            crate::relationship_index::create(&mut txn, "UNKNOWN", "since", None, false).is_err()
        );
        assert!(!db.has_relationship_index_format());
        crate::relationship_index::create(&mut txn, "LIVES_IN", "since", None, false).unwrap();
        vector_on_tags(&mut txn);
        txn.commit().unwrap();
        assert!(db.has_relationship_index_format());
        while db.index_step(1024).unwrap() {}
        let catalog = db.catalog().unwrap().unwrap();
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&db, &mut load);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        check_invariants(&db).unwrap();
        assert_eq!(
            db.begin()
                .scan_prefix(Cf::RelationshipIdx, &[])
                .unwrap()
                .len(),
            6
        );
        assert_eq!(crate::vector::audit(&db).unwrap(), (1, 4));
    }

    #[test]
    fn interrupted_indexed_load_removes_every_index_key() {
        let dir = tempfile::tempdir().unwrap();
        let (res, mut db, _) = open(dir.path());
        assert!(!db.has_relationship_index_format());
        let mut txn = db.begin();
        assert!(
            crate::relationship_index::create(&mut txn, "UNKNOWN", "since", None, false).is_err()
        );
        assert!(!db.has_relationship_index_format());
        crate::relationship_index::create(&mut txn, "LIVES_IN", "since", None, false).unwrap();
        vector_on_tags(&mut txn);
        txn.commit().unwrap();
        assert!(db.has_relationship_index_format());
        while db.index_step(1024).unwrap() {}
        let catalog = db.catalog().unwrap().unwrap();
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&db, &mut load);
        STOP_AFTER_INGESTS.with(|s| s.set(FAMILIES.len()));
        assert!(db.publish_bulk(load.finish().unwrap()).is_err());
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        check_invariants(&db).unwrap();
        assert_eq!(
            db.begin()
                .scan_prefix(Cf::RelationshipIdx, &[])
                .unwrap()
                .len(),
            0
        );
        assert_eq!(crate::vector::audit(&db).unwrap(), (1, 0));
    }

    #[test]
    fn bulk_and_transactional_loads_store_the_same_content() {
        for budget in [DEFAULT_BUDGET, 1] {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (_ra, txn_db, catalog) = open(a.path());
            load_by_transactions(&txn_db, &catalog);
            let (_rb, mut bulk_db, catalog) = open(b.path());
            let before = bulk_db.commit_sequence().unwrap();
            // A tiny budget spills runs of a few rows: overlapping runs in one ingest.
            let mut load = bulk_loader(&bulk_db, &catalog, budget.max(4096));
            feed(&bulk_db, &mut load);
            let prepared = load.finish().unwrap();
            assert_eq!(bulk_db.publish_bulk(prepared).unwrap(), before + 1);
            assert_eq!(bulk_db.commit_sequence(), Some(before + 1));
            let (expected, actual) = (content(&txn_db), content(&bulk_db));
            for name in COLUMN_FAMILIES {
                assert_eq!(
                    expected[name], actual[name],
                    "family {name}, budget {budget}"
                );
            }
            assert!(!actual["acl"].is_empty() && !actual["idx"].is_empty());
            check_invariants(&bulk_db).unwrap();
            assert!(!b.path().join(SCRATCH_DIR).exists());
        }
    }

    /// Index layout and compression of every SST in a store directory, read from
    /// the properties block (written uncompressed): the top-level index size
    /// exists only for a partitioned index, and `rocksdb.compression_name` is
    /// `BuiltinV2;<hex compression type>;`.
    fn sst_properties(dir: &Path) -> Vec<(bool, String)> {
        let mut out: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "sst"))
            .map(|p| {
                let bytes = std::fs::read(&p).unwrap();
                let find = |needle: &[u8]| bytes.windows(needle.len()).position(|w| w == needle);
                let compression = find(b"BuiltinV2;").map_or(String::new(), |at| {
                    String::from_utf8_lossy(&bytes[at..at + 13]).into_owned()
                });
                (find(b"level.index.size").is_some(), compression)
            })
            .collect();
        out.sort();
        out.dedup();
        out
    }

    #[test]
    fn bulk_sst_files_use_the_table_options_of_the_column_families() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_ra, txn_db, catalog) = open(a.path());
        load_by_transactions(&txn_db, &catalog);
        for name in COLUMN_FAMILIES {
            let cf = txn_db.cf(name).unwrap();
            txn_db.db.flush_cf(&cf).unwrap();
            // Force: a lone file would otherwise be moved down without rewriting.
            let mut compact = rocksdb::CompactOptions::default();
            compact.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::Force);
            txn_db
                .db
                .compact_range_cf_opt(&cf, None::<&[u8]>, None::<&[u8]>, &compact);
        }
        let (_rb, mut bulk_db, catalog) = open(b.path());
        let mut load = bulk_loader(&bulk_db, &catalog, DEFAULT_BUDGET);
        feed(&bulk_db, &mut load);
        let prepared = load.finish().unwrap();
        bulk_db.publish_bulk(prepared).unwrap();
        let (expected, actual) = (sst_properties(a.path()), sst_properties(b.path()));
        let zstd = vec![(true, "BuiltinV2;07;".to_string())];
        assert_eq!(expected, zstd, "the transactional store");
        assert_eq!(actual, expected, "the bulk-loaded store");
    }

    #[test]
    fn later_transactions_work_on_a_bulk_store_and_never_reuse_ids() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&db, &mut load);
        // A reader or writer begun before cannot outlive this: publish takes `&mut`.
        let prepared = load.finish().unwrap();
        db.publish_bulk(prepared).unwrap();
        let person = catalog.node_type("Person").unwrap().id;
        let existing: HashSet<Vec<u8>> = db
            .begin()
            .scan_prefix(Cf::Node, &[])
            .unwrap()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        let mut txn = db.begin();
        let new = merge_node(&mut txn, &catalog, "Person", "p9", &Props::new()).unwrap();
        assert!(!existing.contains(&node_key(new)));
        let p1 = find_typed_entity_id(&txn, "p1", person).unwrap().unwrap();
        merge_node(
            &mut txn,
            &catalog,
            "Person",
            "p1",
            &props(&[("name", s("Ana"))]),
        )
        .unwrap();
        let c1 = find_typed_entity_id(&txn, "c1", catalog.node_type("City").unwrap().id)
            .unwrap()
            .unwrap();
        let (_, _, edge, created) = merge_keyed_edge::<GraphError>(
            &mut txn,
            &catalog,
            new,
            "LIVES_IN",
            c1,
            false,
            &edge_props("e9", &Value::Null),
            |_| Ok(()),
        )
        .unwrap();
        assert!(created);
        // Four distinct relationships ("e3" merged once) hold ids 1 to 4.
        assert_eq!(edge, EdgeId::new(0, 5).unwrap());
        let p2 = find_typed_entity_id(&txn, "p2", person).unwrap().unwrap();
        detach_delete(&mut txn, p2).unwrap();
        txn.commit().unwrap();
        assert_ne!(new, p1);
        check_invariants(&db).unwrap();
        // The counters survive a reopen.
        drop(db);
        let (_res, db, catalog) = open(dir.path());
        let mut txn = db.begin();
        let again = merge_node(&mut txn, &catalog, "Person", "p10", &Props::new()).unwrap();
        assert!(again.seq() > new.seq());
        txn.commit().unwrap();
    }

    /// 20,000 City rows with 36-byte keys: about 0.8 MB of key maps.
    fn many_cities(load: &mut BulkLoader) -> Result<(), BulkError> {
        for i in 0..20_000 {
            let key = format!("{i:036}");
            load.node("City", &key, &props(&[("title", s("x"))]), None, false)?;
        }
        Ok(())
    }

    #[test]
    fn a_budget_the_key_maps_nearly_fill_refuses_early_and_a_moderate_one_loads() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let started = std::time::Instant::now();
        let mut load = db.bulk_loader(&catalog, &["City"], &[], 900_000).unwrap();
        let refusal = many_cities(&mut load).unwrap_err();
        assert!(matches!(refusal, BulkError::Refused(_)), "{refusal:?}");
        assert!(load.files <= 2 * MAX_RUNS, "{} scratch files", load.files);
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        drop(load);
        assert!(!dir.path().join(SCRATCH_DIR).exists());
        assert!(db.begin().scan_prefix(Cf::Node, &[]).unwrap().is_empty());
        let mut load = db.bulk_loader(&catalog, &["City"], &[], 8 << 20).unwrap();
        many_cities(&mut load).unwrap();
        assert!(load.sorters.iter().all(|s| s.runs.len() < MAX_RUNS));
        let prepared = load.finish().unwrap();
        db.publish_bulk(prepared).unwrap();
        assert_eq!(db.stats().unwrap().nodes, 20_000);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn a_node_costs_the_same_budget_whatever_its_key_length_and_keys_stay_distinct() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut load = db.bulk_loader(&catalog, &["City"], &[], 8 << 20).unwrap();
        let long = |i: usize| format!("{i:0128}");
        for i in 0..1_000 {
            let key = if i % 2 == 0 { long(i) } else { i.to_string() };
            load.node("City", &key, &props(&[("title", s("x"))]), None, false)
                .unwrap();
        }
        assert_eq!(load.held, 1_000 * KEY_COST);
        // A key seen before is still recognised by its digest.
        let again = load.node("City", &long(0), &props(&[]), None, false);
        assert!(matches!(again, Err(BulkError::Refused(_))), "{again:?}");
        drop(load);
        let mut load = db.bulk_loader(&catalog, &["City"], &[], 8 << 20).unwrap();
        for i in 0..1_000 {
            let key = if i % 2 == 0 { long(i) } else { i.to_string() };
            load.node("City", &key, &props(&[("title", s("x"))]), None, false)
                .unwrap();
        }
        db.publish_bulk(load.finish().unwrap()).unwrap();
        assert_eq!(db.stats().unwrap().nodes, 1_000);
        let txn = db.begin();
        let city = catalog.node_type("City").unwrap().id;
        let found = crate::graph::find_by_entity_id(&txn, &long(998), Some(city)).unwrap();
        assert_eq!(found.len(), 1);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn a_label_with_nodes_a_replicated_store_or_an_unbuilt_index_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, db, catalog) = open(dir.path());
        let mut txn = db.begin();
        merge_node(&mut txn, &catalog, "City", "c0", &Props::new()).unwrap();
        txn.commit().unwrap();
        let refusal = db
            .bulk_loader(&catalog, &["City"], &[], DEFAULT_BUDGET)
            .err();
        assert!(
            matches!(refusal, Some(BulkError::Refused(_))),
            "{refusal:?}"
        );
        let dir = tempfile::tempdir().unwrap();
        let (_res, db, catalog) = open(dir.path());
        let batch = crate::replicated_apply::Batch {
            version: 1,
            index: 1,
            mutations: vec![crate::replicated_apply::Mutation {
                cf: "note".into(),
                key: b"a".to_vec(),
                value: Some(b"b".to_vec()),
            }],
        };
        crate::replicated_apply::apply(&db, &batch, Default::default()).unwrap();
        let refusal = db
            .bulk_loader(&catalog, &["City"], &[], DEFAULT_BUDGET)
            .err();
        assert!(
            matches!(refusal, Some(BulkError::Refused(_))),
            "{refusal:?}"
        );
        // An index declared between the load and its publish: refused, nothing written.
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&db, &mut load);
        let prepared = load.finish().unwrap();
        let mut mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
        mapping.nodes[1].indexed_fields.push("title".into());
        db.apply_ontology(&mapping).unwrap();
        let before = content(&db);
        let refusal = db.publish_bulk(prepared).err();
        assert!(
            matches!(refusal, Some(BulkError::Refused(_))),
            "{refusal:?}"
        );
        assert_eq!(content(&db), before);
        db.begin().commit().unwrap();
        // Indexes the loader does not build: full-text, relationship property indexes.
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let mut db = Database::open(dir.path(), &res).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"City","properties":["title"],
                "fulltext_fields":["title"]}]}"#,
        )
        .unwrap();
        let catalog = db.apply_ontology(&mapping).unwrap();
        assert!(matches!(
            db.bulk_loader(&catalog, &["City"], &[], DEFAULT_BUDGET),
            Err(BulkError::Refused(_))
        ));
        db.enable_relationship_index_format(&res).unwrap();
        assert!(db.bulk_loader(&catalog, &[], &[], DEFAULT_BUDGET).is_ok());
    }

    /// Every key and value of every family, nothing blanked.
    fn raw(db: &Database) -> Content {
        let txn = db.begin();
        COLUMN_FAMILIES
            .iter()
            .map(|&name| {
                let cf = ALL_CF.into_iter().find(|c| c.name() == name).unwrap();
                (name, txn.scan_prefix(cf, &[]).unwrap())
            })
            .collect()
    }

    #[test]
    fn a_load_stopped_before_ingest_leaves_the_store_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (res, db, catalog) = open(dir.path());
        let before = raw(&db);
        let mut load = bulk_loader(&db, &catalog, 4096);
        feed(&db, &mut load);
        std::mem::forget(load);
        assert!(dir.path().join(SCRATCH_DIR).exists());
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert!(!dir.path().join(SCRATCH_DIR).exists());
        assert_eq!(raw(&db), before);
    }

    fn has_pending_family(dir: &Path) -> bool {
        rocksdb::DB::list_cf(&Options::default(), dir)
            .unwrap()
            .iter()
            .any(|f| f == PENDING_FAMILY)
    }

    #[test]
    fn a_publish_that_landed_keeps_its_data_when_the_family_was_not_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let (res, mut db, catalog) = open(dir.path());
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&db, &mut load);
        let prepared = load.finish().unwrap();
        db.publish_bulk(prepared).unwrap();
        let published = raw(&db);
        drop(db);
        // The process died after the publishing commit, before the drop: the
        // family exists and, its record deleted by that commit, is empty.
        {
            let mut opts = Options::default();
            opts.create_if_missing(false);
            let names = rocksdb::DB::list_cf(&opts, dir.path()).unwrap();
            let raw_db = rocksdb::DB::open_cf(&opts, dir.path(), &names).unwrap();
            raw_db.create_cf(PENDING_FAMILY, &opts).unwrap();
        }
        let db = Database::open(dir.path(), &res).unwrap();
        assert!(!has_pending_family(dir.path()));
        assert_eq!(raw(&db), published);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn a_failure_after_the_pending_family_exists_locks_the_handle() {
        // 1: the record write fails; 2: the drop after a landed commit fails.
        for point in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let (res, mut db, catalog) = open(dir.path());
            let before = raw(&db);
            let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
            feed(&db, &mut load);
            let prepared = load.finish().unwrap();
            FAIL_AT.with(|f| f.set(point));
            let published = db.publish_bulk(prepared);
            assert_eq!(published.is_ok(), point == 2, "point {point}");
            // No write may move a counter before the reopen.
            let mut txn = db.begin();
            let wrote = merge_node(&mut txn, &catalog, "Tag", "t1", &Props::new())
                .map(drop)
                .map_err(drop)
                .and_then(|()| txn.commit().map(drop).map_err(drop));
            assert!(wrote.is_err(), "point {point}");
            let after = raw(&db);
            drop(db);
            assert!(has_pending_family(dir.path()));
            let db = Database::open(dir.path(), &res).unwrap();
            assert!(!has_pending_family(dir.path()));
            let expected = if point == 1 { before } else { after };
            assert_eq!(raw(&db), expected, "point {point}");
            check_invariants(&db).unwrap();
        }
    }

    #[test]
    fn a_publish_stopped_mid_ingest_locks_out_older_binaries_and_is_undone_exactly() {
        for stop_after in [1, IN + 1] {
            let dir = tempfile::tempdir().unwrap();
            let (res, mut db, catalog) = open(dir.path());
            // Data of others: a node of a label outside the load, a note.
            let mut txn = db.begin();
            merge_node(
                &mut txn,
                &catalog,
                "Tag",
                "p1",
                &props(&[("name", s("Ann"))]),
            )
            .unwrap();
            txn.put(Cf::Note, b"other".to_vec(), b"kept".to_vec());
            txn.commit().unwrap();
            let before = raw(&db);
            let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
            feed(&db, &mut load);
            let prepared = load.finish().unwrap();
            STOP_AFTER_INGESTS.with(|s| s.set(stop_after));
            assert!(db.publish_bulk(prepared).is_err());
            drop(db);
            // An older binary opens the families it knows: RocksDB refuses.
            let mut opts = Options::default();
            opts.create_if_missing(false);
            let old = rocksdb::DB::open_cf(&opts, dir.path(), COLUMN_FAMILIES);
            let Err(error) = old else {
                panic!("an older binary must refuse the store")
            };
            assert!(error.to_string().contains(PENDING_FAMILY), "{error}");
            // A key written in a loaded label outside the load's id range is not ours.
            let foreign = {
                let names = rocksdb::DB::list_cf(&opts, dir.path()).unwrap();
                let raw_db = rocksdb::DB::open_cf(&opts, dir.path(), &names).unwrap();
                let city = catalog.node_type("City").unwrap().id;
                let id = NodeId::new(0, city, 1 << 30).unwrap();
                raw_db
                    .put_cf(
                        &raw_db.cf_handle("pk").unwrap(),
                        pk_key("zz", city),
                        id.0.to_be_bytes(),
                    )
                    .unwrap();
                id
            };
            let db = Database::open(dir.path(), &res).unwrap();
            assert!(!rocksdb::DB::list_cf(&opts, dir.path())
                .unwrap()
                .iter()
                .any(|f| f == PENDING_FAMILY));
            let mut after = raw(&db);
            let pk = after.get_mut("pk").unwrap();
            let at = pk
                .iter()
                .position(|(_, v)| v == &foreign.0.to_be_bytes())
                .unwrap();
            pk.remove(at);
            assert_eq!(after, before, "stopped after {stop_after} families");
            drop(db);
            // Without the foreign key the store is consistent and loads again.
            let mut db = Database::open(dir.path(), &res).unwrap();
            let mut txn = db.begin();
            txn.delete(Cf::Pk, pk_key("zz", catalog.node_type("City").unwrap().id));
            txn.commit().unwrap();
            check_invariants(&db).unwrap();
            let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
            feed(&db, &mut load);
            let prepared = load.finish().unwrap();
            db.publish_bulk(prepared).unwrap();
            check_invariants(&db).unwrap();
        }
    }

    fn out_edges(db: &Database) -> usize {
        db.begin().scan_prefix(Cf::Out, &[]).unwrap().len()
    }

    fn publish_labels(db: &mut Database, catalog: &Catalog, labels: &[&str]) {
        let mut load = db
            .bulk_loader(catalog, labels, &[], DEFAULT_BUDGET)
            .unwrap();
        let all = nodes();
        for (label, key, p, a) in all.iter().filter(|n| labels.contains(&n.0)) {
            let repeated = all.iter().filter(|n| n.1 == *key).count() > 1;
            load.node(label, key, p, a.as_ref(), repeated).unwrap();
        }
        db.publish_bulk(load.finish().unwrap()).unwrap();
    }

    #[test]
    fn edge_to_existing_node_loads() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        publish_labels(&mut db, &catalog, &["Person"]);
        let mut load = db
            .bulk_loader(&catalog, &["City"], &["LIVES_IN"], DEFAULT_BUDGET)
            .unwrap();
        load.node("City", "c1", &props(&[("title", s("Rio"))]), None, false)
            .unwrap();
        load.edge(
            &db,
            "LIVES_IN",
            ("Person", "p1"),
            ("City", "c1"),
            &edge_props("e1", &Value::Int(1)),
            false,
        )
        .unwrap();
        db.publish_bulk(load.finish().unwrap()).unwrap();
        check_invariants(&db).unwrap();
        assert_eq!(out_edges(&db), 1);
    }

    #[test]
    fn edge_between_existing_nodes_loads() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        publish_labels(&mut db, &catalog, &["Person", "City"]);
        let mut load = db
            .bulk_loader(&catalog, &[], &["LIVES_IN"], DEFAULT_BUDGET)
            .unwrap();
        load.edge(
            &db,
            "LIVES_IN",
            ("Person", "p2"),
            ("City", "c2"),
            &edge_props("e1", &Value::Int(1)),
            false,
        )
        .unwrap();
        db.publish_bulk(load.finish().unwrap()).unwrap();
        check_invariants(&db).unwrap();
        assert_eq!(out_edges(&db), 1);
    }

    /// A relationship between nodes that were already stored has no key that starts with an id
    /// of the load: its type, which held nothing before, is what tells it apart.
    #[test]
    fn a_stopped_publish_of_edges_between_stored_nodes_is_undone_and_can_be_rerun() {
        let visit = props(&[("since", Value::Int(1))]);
        let home = edge_props("e1", &Value::Int(1));
        // The load writes `out`, `in` and the relationship index.
        for (stop_after, rel) in [(1, "LIVES_IN"), (2, "VISITED"), (3, "LIVES_IN")] {
            let dir = tempfile::tempdir().unwrap();
            let (res, mut db, catalog) = open(dir.path());
            publish_labels(&mut db, &catalog, &["Person", "City"]);
            let mut txn = db.begin();
            crate::relationship_index::create(&mut txn, rel, "since", None, false).unwrap();
            txn.commit().unwrap();
            while db.index_step(1024).unwrap() {}
            let catalog = db.catalog().unwrap().unwrap();
            // A relationship of the other type stays.
            let mut txn = db.begin();
            let id = |txn: &Txn, label, key| {
                let ty = catalog.node_type(label).unwrap().id;
                find_typed_entity_id(txn, key, ty).unwrap().unwrap()
            };
            let (src, dst) = (id(&txn, "Person", "p1"), id(&txn, "City", "c1"));
            if rel == "VISITED" {
                merge_keyed_edge(
                    &mut txn,
                    &catalog,
                    src,
                    "LIVES_IN",
                    dst,
                    false,
                    &home,
                    |_| Ok::<_, GraphError>(()),
                )
                .unwrap();
            } else {
                merge_edge(&mut txn, &catalog, src, "VISITED", dst, &visit).unwrap();
            }
            txn.commit().unwrap();
            let before = raw(&db);
            let load = |db: &Database| {
                let mut load = db
                    .bulk_loader(&catalog, &[], &[rel], DEFAULT_BUDGET)
                    .unwrap();
                let row = if rel == "VISITED" { &visit } else { &home };
                load.edge(db, rel, ("Person", "p2"), ("City", "c2"), row, false)
                    .unwrap();
                load.finish().unwrap()
            };
            let prepared = load(&db);
            STOP_AFTER_INGESTS.with(|s| s.set(stop_after));
            assert!(db.publish_bulk(prepared).is_err());
            drop(db);
            let mut db = Database::open(dir.path(), &res).unwrap();
            assert_eq!(
                raw(&db),
                before,
                "{rel} stopped after {stop_after} families"
            );
            check_invariants(&db).unwrap();
            let prepared = load(&db);
            db.publish_bulk(prepared).unwrap();
            check_invariants(&db).unwrap();
            assert_eq!(out_edges(&db), 2);
        }
    }

    #[test]
    fn edge_to_absent_store_node_is_missing_endpoint() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        publish_labels(&mut db, &catalog, &["Person"]);
        let mut load = db
            .bulk_loader(&catalog, &["City"], &["LIVES_IN"], DEFAULT_BUDGET)
            .unwrap();
        let err = load
            .edge(
                &db,
                "LIVES_IN",
                ("Person", "nobody"),
                ("City", "c1"),
                &edge_props("e1", &Value::Int(1)),
                false,
            )
            .unwrap_err();
        assert!(matches!(err, BulkError::MissingEndpoint { .. }), "{err}");
    }

    #[test]
    fn publish_refuses_when_a_resolved_store_node_was_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        publish_labels(&mut db, &catalog, &["Person"]);
        let mut load = db
            .bulk_loader(&catalog, &["City"], &["LIVES_IN"], DEFAULT_BUDGET)
            .unwrap();
        load.node("City", "c1", &props(&[("title", s("Rio"))]), None, false)
            .unwrap();
        load.edge(
            &db,
            "LIVES_IN",
            ("Person", "p1"),
            ("City", "c1"),
            &edge_props("e1", &Value::Int(1)),
            false,
        )
        .unwrap();
        let prepared = load.finish().unwrap();
        let mut txn = db.begin();
        let person = catalog.node_type("Person").unwrap().id;
        let id = crate::graph::find_typed_entity_id(&txn, "p1", person)
            .unwrap()
            .unwrap();
        detach_delete(&mut txn, id).unwrap();
        txn.commit().unwrap();
        assert!(matches!(
            db.publish_bulk(prepared),
            Err(BulkError::Refused(_))
        ));
        assert_eq!(out_edges(&db), 0);
    }
    /// (source, target, props): the pair (p1, c1) repeats and merges like `SET r += $props`.
    fn visits() -> Vec<(&'static str, &'static str, Props)> {
        vec![
            (
                "p1",
                "c1",
                props(&[("since", Value::Int(1)), ("note", s("a"))]),
            ),
            ("p2", "c1", props(&[("since", Value::Int(2))])),
            ("p1", "c1", props(&[("since", Value::Int(3))])),
            ("p3", "c2", props(&[("note", s("z"))])),
        ]
    }

    fn visit_loader(db: &Database, catalog: &Catalog) -> BulkLoader {
        db.bulk_loader(catalog, &["Person", "City"], &["VISITED"], DEFAULT_BUDGET)
            .unwrap()
    }

    fn feed_visits(db: &Database, load: &mut BulkLoader) {
        let all = visits();
        for (label, key, p, a) in &nodes() {
            let repeated = nodes().iter().filter(|n| n.1 == *key).count() > 1;
            load.node(label, key, p, a.as_ref(), repeated).unwrap();
        }
        for (src, dst, p) in &all {
            let repeated = all.iter().filter(|v| (v.0, v.1) == (*src, *dst)).count() > 1;
            load.edge(db, "VISITED", ("Person", src), ("City", dst), p, repeated)
                .unwrap();
        }
    }

    #[test]
    fn keyless_relationships_store_what_the_online_merge_stores() {
        for budget in [DEFAULT_BUDGET, 1] {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (_ra, txn_db, catalog) = open(a.path());
            // The same nodes through transactions, the edges through the online MERGE.
            for chunk in nodes().chunks(2) {
                let mut txn = txn_db.begin();
                for (label, key, p, acl) in chunk {
                    let id = merge_node(&mut txn, &catalog, label, key, p).unwrap();
                    match acl {
                        Some(acl) => set_node_acl(&mut txn, id, acl).unwrap(),
                        None => clear_node_acl(&mut txn, id).unwrap(),
                    }
                }
                txn.commit().unwrap();
            }
            let mut txn = txn_db.begin();
            for (src, dst, p) in visits() {
                let find = |label, key| {
                    let ty = catalog.node_type(label).unwrap().id;
                    find_typed_entity_id(&txn, key, ty).unwrap().unwrap()
                };
                let (src, dst) = (find("Person", src), find("City", dst));
                merge_edge(&mut txn, &catalog, src, "VISITED", dst, &p).unwrap();
            }
            txn.commit().unwrap();
            let (_rb, mut bulk_db, catalog) = open(b.path());
            let mut load = bulk_db
                .bulk_loader(
                    &catalog,
                    &["Person", "City"],
                    &["VISITED"],
                    budget.max(4096),
                )
                .unwrap();
            feed_visits(&bulk_db, &mut load);
            bulk_db.publish_bulk(load.finish().unwrap()).unwrap();
            let (expected, actual) = (content(&txn_db), content(&bulk_db));
            for name in COLUMN_FAMILIES {
                assert_eq!(
                    expected[name], actual[name],
                    "family {name}, budget {budget}"
                );
            }
            // One relationship per pair, three pairs; the edge counter never moved.
            assert_eq!(out_edges(&bulk_db), 3);
            assert_eq!(
                counter(&bulk_db, EDGE_COUNTER_KEY, 1).unwrap(),
                counter(&txn_db, EDGE_COUNTER_KEY, 1).unwrap()
            );
            check_invariants(&bulk_db).unwrap();
        }
    }

    #[test]
    fn a_repeated_keyless_pair_merges_its_properties() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut load = visit_loader(&db, &catalog);
        feed_visits(&db, &mut load);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        let txn = db.begin();
        let ty = catalog.edge_type("VISITED").unwrap();
        let p1 = find_typed_entity_id(&txn, "p1", catalog.node_type("Person").unwrap().id)
            .unwrap()
            .unwrap();
        let c1 = find_typed_entity_id(&txn, "c1", catalog.node_type("City").unwrap().id)
            .unwrap()
            .unwrap();
        let row = crate::graph::edge_row_with_control::<GraphError>(
            &txn,
            (p1, ty.id, c1, EdgeId::MERGED),
            |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            crate::graph::row_property(&row, ty, "since"),
            Some(&Value::Int(3))
        );
        assert_eq!(crate::graph::row_property(&row, ty, "note"), Some(&s("a")));
    }

    #[test]
    fn publish_refuses_a_keyless_type_that_got_online_writes_during_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        publish_labels(&mut db, &catalog, &["Person", "City"]);
        let mut load = db
            .bulk_loader(&catalog, &[], &["VISITED"], DEFAULT_BUDGET)
            .unwrap();
        load.edge(
            &db,
            "VISITED",
            ("Person", "p1"),
            ("City", "c1"),
            &props(&[("since", Value::Int(1))]),
            false,
        )
        .unwrap();
        let prepared = load.finish().unwrap();
        // An online MERGE moves no counter; the store itself must notice it.
        let mut txn = db.begin();
        let find = |label, key| {
            let ty = catalog.node_type(label).unwrap().id;
            find_typed_entity_id(&txn, key, ty).unwrap().unwrap()
        };
        let (src, dst) = (find("Person", "p2"), find("City", "c2"));
        merge_edge(&mut txn, &catalog, src, "VISITED", dst, &props(&[])).unwrap();
        txn.commit().unwrap();
        let before = content(&db);
        let refusal = db.publish_bulk(prepared).err();
        assert!(
            matches!(refusal, Some(BulkError::Refused(_))),
            "{refusal:?}"
        );
        assert_eq!(content(&db), before);
        // And a type that already holds relationships is refused at the start.
        let again = db.bulk_loader(&catalog, &[], &["VISITED"], DEFAULT_BUDGET);
        assert!(matches!(again.err(), Some(BulkError::Refused(_))));
    }

    /// 200 people x 3 cities of unflagged keyless pairs, then (p0, c0) again. Returns the
    /// number of outgoing runs spilled before `finish` and what `finish` answered.
    fn unflagged_duplicate(budget: usize, indexed: bool) -> (usize, Result<(), BulkError>) {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, mut catalog) = open(dir.path());
        if indexed {
            let mut txn = db.begin();
            crate::relationship_index::create(&mut txn, "VISITED", "since", None, false).unwrap();
            txn.commit().unwrap();
            while db.index_step(1024).unwrap() {}
            catalog = db.catalog().unwrap().unwrap();
        }
        let mut load = db
            .bulk_loader(&catalog, &["Person", "City"], &["VISITED"], budget)
            .unwrap();
        for i in 0..200 {
            let p = props(&[("name", s(&format!("n{i}")))]);
            load.node("Person", &format!("p{i}"), &p, None, false)
                .unwrap();
        }
        for c in 0..3 {
            let p = props(&[("title", s("t"))]);
            load.node("City", &format!("c{c}"), &p, None, false)
                .unwrap();
        }
        let pair = |load: &mut BulkLoader, i: usize, c: usize| {
            let p = props(&[("since", Value::Int(i as i64))]);
            load.edge(
                &db,
                "VISITED",
                ("Person", &format!("p{i}")),
                ("City", &format!("c{c}")),
                &p,
                false,
            )
        };
        for i in 0..200 {
            for c in 0..3 {
                pair(&mut load, i, c).unwrap();
            }
        }
        let spilled = load.sorters[OUT].runs.len();
        let result = pair(&mut load, 0, 0).and_then(|()| load.finish().map(|_| ()));
        let _ = &mut db;
        (spilled, result)
    }

    #[test]
    fn an_unflagged_duplicate_keyless_pair_is_refused_in_one_run_and_across_runs() {
        for indexed in [false, true] {
            // One run: the spill sees the equal key.
            let (spilled, result) = unflagged_duplicate(DEFAULT_BUDGET, indexed);
            assert_eq!(spilled, 0);
            let message = result.unwrap_err().to_string();
            assert!(
                message.contains("VISITED got the pair (node")
                    && message.contains("twice without repeated=true"),
                "{message}"
            );
            // Several runs: the pair sits in an early run and again in the last.
            let (spilled, result) = unflagged_duplicate(40_000, indexed);
            assert!(spilled > 1, "the load must really spill: {spilled}");
            let message = result.unwrap_err().to_string();
            assert!(
                message.contains("VISITED got the same pair twice without repeated=true"),
                "{message}"
            );
        }
    }
}
