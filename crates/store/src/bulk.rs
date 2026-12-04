//! Bulk first load (docs/virtual-graphs.md §11). Rows of labels and keyed
//! relationship types that hold nothing yet are encoded into the exact keys
//! and values the transactional writers (`merge_node`, `set_node_acl`,
//! `merge_keyed_edge`) would commit, sorted in bounded memory into SST files
//! in a private scratch directory, ingested, and published as one commit.
//!
//! Atomicity: RocksDB ingests one column family per call, so a pending
//! record is written first and removed by the publishing batch. An open that
//! finds it (the process died mid-ingest) deletes the loaded ranges, which
//! the precondition guarantees held nothing before.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use brainwire_core::acl::NodeAcl;
use brainwire_core::codec::{encode_row, Row};
use brainwire_core::ids::{EdgeId, EdgeTypeId, NodeId, TypeId};
use brainwire_core::schema::{Catalog, EdgeType, NodeType};
use brainwire_core::value::Value;
use rocksdb::{BlockBasedOptions, DBCompressionType, IngestExternalFileOptions, Options};

use crate::db::{Database, StoreError};
use crate::graph::{
    apply_props, check_property_types, check_props, edge_key, encode_node, encode_node_acl,
    index_field_prefix, index_key, key_error, node_key, pk_key, property_value, GraphError,
};

/// The loader's scratch directory inside the store; removed at every open.
pub const SCRATCH_DIR: &str = "bulk-load.tmp";
const PENDING_KEY: &[u8] = b"bulk-load/pending";
const EDGE_COUNTER_KEY: &[u8] = b"seq/edge";
/// Largest arena chunk of a sorter: growth never copies what is already
/// buffered. A load uses `budget / 32`, at most this.
const CHUNK: usize = 16 << 20;
/// Sorted runs one family may hold; more would pile up in L0 (its slowdown
/// trigger is 40 files), so the load is refused instead.
const MAX_RUNS: usize = 32;
/// Default memory budget of one load.
pub const DEFAULT_BUDGET: usize = 2 << 30;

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

/// Families the loader writes, in ingest order.
const FAMILIES: [&str; 6] = ["node", "pk", "acl", "idx", "out", "in"];
const NODE: usize = 0;
const PK: usize = 1;
const ACL: usize = 2;
const IDX: usize = 3;
const OUT: usize = 4;
const IN: usize = 5;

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
    fn spill(&mut self, path: PathBuf) -> Result<(), StoreError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let chunks = std::mem::take(&mut self.chunks);
        let mut entries = std::mem::take(&mut self.entries);
        let key = |&(c, at, k, _): &(u32, u32, u32, u32)| {
            &chunks[c as usize][at as usize..(at + k) as usize]
        };
        entries.sort_unstable_by(|a, b| key(a).cmp(key(b)));
        let opts = sst_options();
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

fn sst_options() -> Options {
    let mut block = BlockBasedOptions::default();
    block.set_block_size(16 * 1024);
    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block);
    opts.set_compression_type(DBCompressionType::Lz4);
    opts
}

struct Label {
    ty: TypeId,
    first: u64,
    next: u64,
    keys: HashMap<Box<str>, NodeId>,
}

/// A node or relationship whose key the caller declared repeated: kept here,
/// merged row by row as the transactional writer would, and written at finish.
type RepeatedNode = (Box<str>, Row, Option<Vec<u8>>);
type EdgeIdentity = (NodeId, EdgeTypeId, NodeId, Vec<String>);

pub struct BulkLoader<'db> {
    db: &'db Database,
    catalog: Catalog,
    typed: bool,
    scratch: PathBuf,
    budget: usize,
    /// Room the buffers need above the key maps: six chunks.
    floor: usize,
    labels: HashMap<String, Label>,
    rels: HashSet<String>,
    first_edge: u64,
    next_edge: u64,
    held: usize,
    sorters: [Sorter; 6],
    repeated_nodes: BTreeMap<NodeId, RepeatedNode>,
    repeated_edges: HashMap<EdgeIdentity, (EdgeId, Row)>,
    files: usize,
    finished: bool,
}

fn counter(db: &Database, key: &[u8], first: u64) -> Result<u64, StoreError> {
    match db.db.get_cf(db.cf("meta")?, key)? {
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
    let mut it = db.db.raw_iterator_cf(cf);
    it.seek(lo);
    it.status().is_ok() && it.key().is_none_or(|k| k >= hi.as_slice())
}

impl Database {
    /// Start a bulk load of `labels` and keyed relationship types `rels`.
    /// Refuses (`BulkError::Refused`, nothing written) unless the store is a
    /// standalone store with neither request ledger nor relationship-index
    /// format, no loaded label declares a full-text index, and no node of a
    /// loaded label and no relationship of a loaded type exists. The caller
    /// must be the only writer; `finish` re-checks under the commit lock.
    /// `budget` bounds the loader's own buffers and key maps, in bytes.
    pub fn bulk_loader(
        &self,
        catalog: &Catalog,
        labels: &[&str],
        rels: &[&str],
        budget: usize,
    ) -> Result<BulkLoader<'_>, BulkError> {
        if self.request_ledger.is_some() {
            return Err(refused("the store keeps a request ledger"));
        }
        if crate::replicated_apply::applied_state(self)
            .map_err(|e| refused(e.to_string()))?
            .is_some()
        {
            return Err(refused("the store is a replicated (quorum) store"));
        }
        if self.has_relationship_index_format() {
            return Err(refused("relationship indexes are not built by the loader"));
        }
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
            if et.merge_key_fields.is_empty() {
                return Err(refused(format!("{rel} has no merge key")));
            }
            // A source outside the load may already hold edges of this type.
            for (src, _) in &et.signatures {
                if types.contains(src) {
                    continue;
                }
                let txn = self.begin();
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
                    return Err(refused(format!("{rel} already holds relationships")));
                }
            }
        }
        let scratch = self.directory().join(SCRATCH_DIR);
        remove_scratch(&scratch).map_err(StoreError::Corrupt)?;
        std::fs::create_dir(&scratch)
            .map_err(|e| StoreError::Corrupt(format!("bulk scratch: {e}")))?;
        let first_edge = counter(self, EDGE_COUNTER_KEY, 1)?;
        let chunk = (budget / 32).clamp(1, CHUNK);
        Ok(BulkLoader {
            db: self,
            catalog: catalog.clone(),
            typed: self.has_typed_property_format(),
            scratch,
            budget,
            floor: 6 * chunk,
            labels: loaded,
            rels: rels.iter().map(|r| r.to_string()).collect(),
            first_edge,
            next_edge: first_edge,
            held: 0,
            sorters: std::array::from_fn(|_| Sorter {
                chunk,
                ..Sorter::default()
            }),
            repeated_nodes: BTreeMap::new(),
            repeated_edges: HashMap::new(),
            files: 0,
            finished: false,
        })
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
/// did not finish (the loaded ranges held nothing before it).
pub(crate) fn recover(db: &rocksdb::DB, path: &Path) -> Result<(), StoreError> {
    remove_scratch(&path.join(SCRATCH_DIR)).map_err(StoreError::Corrupt)?;
    let cf = |name: &'static str| {
        db.cf_handle(name)
            .ok_or(StoreError::MissingColumnFamily(name))
    };
    let Some(bytes) = db.get_cf(cf("meta")?, PENDING_KEY)? else {
        return Ok(());
    };
    // {"types": [u16], "indexes": [[u16, field]]}: what the load wrote.
    let bad = || StoreError::Corrupt("bulk-load record".into());
    let pending: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
    let list = |name| pending[name].as_array().cloned().ok_or_else(bad);
    let types = list("types")?
        .iter()
        .map(|t| t.as_u64().map(|t| t as u16).ok_or_else(bad))
        .collect::<Result<HashSet<u16>, _>>()?;
    let mut batch = rocksdb::WriteBatch::default();
    for &ty in &types {
        let (lo, hi) = type_range(TypeId(ty)).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        for family in ["node", "acl", "out", "in"] {
            batch.delete_range_cf(cf(family)?, &lo, &hi);
        }
    }
    for index in list("indexes")? {
        let (Some(ty), Some(field)) = (index[0].as_u64(), index[1].as_str()) else {
            return Err(bad());
        };
        let prefix = index_field_prefix(TypeId(ty as u16), field);
        if let Some(end) = crate::txn::prefix_end(&prefix) {
            batch.delete_range_cf(cf("idx")?, &prefix, &end);
        }
    }
    // A pk key ends with its type id.
    let pk = cf("pk")?;
    for item in db.iterator_cf(pk, rocksdb::IteratorMode::Start) {
        let (key, _) = item?;
        if key.len() >= 2
            && types.contains(&u16::from_be_bytes([
                key[key.len() - 2],
                key[key.len() - 1],
            ]))
        {
            batch.delete_cf(pk, &key);
        }
    }
    batch.delete_cf(cf("meta")?, PENDING_KEY);
    let mut opts = rocksdb::WriteOptions::default();
    opts.set_sync(true);
    db.write_opt(batch, &opts)?;
    Ok(())
}

impl BulkLoader<'_> {
    fn node_type(&self, label: &str) -> &NodeType {
        self.catalog.node_type(label).expect("loaded label")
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
        let acl = acl.map(encode_node_acl).transpose()?;
        let Some(l) = self.labels.get_mut(label) else {
            return Err(match self.catalog.node_type(label) {
                Some(_) => refused(format!("{label} is not part of the load")),
                None => GraphError::UnknownLabel(label.into()).into(),
            });
        };
        if let Some(&id) = l.keys.get(key) {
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
        l.keys.insert(key.into(), id);
        self.held += key.len() + 48;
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

    fn resolve(&self, label: &str, key: &str) -> Result<NodeId, BulkError> {
        let l = self
            .labels
            .get(label)
            .ok_or_else(|| refused(format!("endpoint label {label} is not part of the load")))?;
        l.keys
            .get(key)
            .copied()
            .ok_or_else(|| BulkError::MissingEndpoint {
                label: label.into(),
                key: key.into(),
            })
    }

    /// Add one keyed relationship row, as `merge_keyed_edge` (one direction)
    /// would. Endpoints are nodes of this load. A merge key that may repeat
    /// must be declared `repeated` on every one of its rows.
    pub fn edge(
        &mut self,
        rel: &str,
        (src_label, src_key): (&str, &str),
        (dst_label, dst_key): (&str, &str),
        props: &BTreeMap<String, Value>,
        repeated: bool,
    ) -> Result<(), BulkError> {
        check_props(props)?;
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
        let src = self.resolve(src_label, src_key)?;
        let dst = self.resolve(dst_label, dst_key)?;
        if !et.signatures.contains(&(src.type_id(), dst.type_id())) {
            return Err(GraphError::BadSignature(et.name.clone()).into());
        }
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
            let id = EdgeId::new(0, self.next_edge).map_err(GraphError::from)?;
            self.next_edge += 1;
            self.held += 1024;
            self.repeated_edges.insert(identity, (id, row));
        } else {
            let row = new_row()?;
            let id = EdgeId::new(0, self.next_edge).map_err(GraphError::from)?;
            self.next_edge += 1;
            emit_edge(&mut self.sorters, et, (src, dst, id), &row);
        }
        self.within_budget()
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
            self.sorters[largest].spill(path)?;
        }
    }

    /// Write the remaining rows, ingest every file and publish the load as one
    /// commit; returns its commit sequence.
    pub fn finish(mut self) -> Result<u64, BulkError> {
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
            emit_edge(
                &mut self.sorters,
                et.expect("loaded type"),
                (src, dst, id),
                &row,
            );
        }
        let paths: Vec<PathBuf> = (0..FAMILIES.len()).map(|f| self.run_path(f)).collect();
        std::thread::scope(|s| {
            let jobs: Vec<_> = self
                .sorters
                .iter_mut()
                .zip(paths)
                .map(|(sorter, path)| s.spawn(move || sorter.spill(path)))
                .collect();
            jobs.into_iter()
                .try_for_each(|j| j.join().expect("spill thread"))
        })?;
        let pending = serde_json::json!({
            "types": self.labels.values().map(|l| l.ty.0).collect::<Vec<_>>(),
            "indexes": self
                .labels
                .keys()
                .flat_map(|label| {
                    let ty = self.node_type(label);
                    ty.indexed.iter().map(|f| (ty.id.0, f.clone()))
                })
                .collect::<Vec<_>>(),
        });
        let db = self.db;
        let seq = db.committer.publish_external(&db.db, |batch| {
            let meta = db.cf("meta")?;
            // Re-checked under the commit lock: nothing else wrote meanwhile.
            for l in self.labels.values() {
                let key = crate::alloc::node_counter_key(l.ty);
                if counter(db, &key, 0)? != l.first
                    || !range_is_empty(db, "node", &type_range(l.ty).map_err(store_err)?)
                {
                    return Err(StoreError::Catalog(
                        "bulk load: a loaded label changed during the load".into(),
                    ));
                }
                batch.put_cf(meta, key, l.next.to_be_bytes());
            }
            if counter(db, EDGE_COUNTER_KEY, 1)? != self.first_edge {
                return Err(StoreError::Catalog(
                    "bulk load: relationships were written during the load".into(),
                ));
            }
            if self.next_edge != self.first_edge {
                batch.put_cf(meta, EDGE_COUNTER_KEY, self.next_edge.to_be_bytes());
            }
            let mut sync = rocksdb::WriteOptions::default();
            sync.set_sync(true);
            let record = pending.to_string();
            db.db.put_cf_opt(meta, PENDING_KEY, record, &sync)?;
            let mut ingest = IngestExternalFileOptions::default();
            ingest.set_move_files(true);
            for (family, sorter) in FAMILIES.iter().zip(&self.sorters) {
                if !sorter.runs.is_empty() {
                    db.db.ingest_external_file_cf_opts(
                        db.cf(family)?,
                        &ingest,
                        sorter.runs.clone(),
                    )?;
                    #[cfg(test)]
                    if STOP_AFTER_FIRST_INGEST.with(|s| s.replace(false)) {
                        return Err(StoreError::Corrupt("stopped by the test hook".into()));
                    }
                }
            }
            batch.delete_cf(meta, PENDING_KEY);
            Ok(())
        })?;
        db.clear_id_cache_after_apply();
        self.finished = true;
        remove_scratch(&self.scratch).map_err(StoreError::Corrupt)?;
        Ok(seq)
    }
}

fn emit_node(
    sorters: &mut [Sorter; 6],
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
        if let Some(k) = property_value(row, ty, field).and_then(|v| index_key(&prefix, v, id)) {
            sorters[IDX].put(&k, &[]);
        }
    }
}

fn emit_edge(
    sorters: &mut [Sorter; 6],
    et: &EdgeType,
    (src, dst, id): (NodeId, NodeId, EdgeId),
    row: &Row,
) {
    sorters[OUT].put(&edge_key(src, et.id, dst, id), &encode_row(row));
    sorters[IN].put(&edge_key(dst, et.id, src, id), &[]);
}

fn store_err(e: BulkError) -> StoreError {
    StoreError::Corrupt(e.to_string())
}

#[cfg(test)]
thread_local! {
    /// Test hook: fail the publish right after the first family's ingest.
    static STOP_AFTER_FIRST_INGEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Drop for BulkLoader<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = remove_scratch(&self.scratch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig, COLUMN_FAMILIES};
    use crate::graph::{
        check_invariants, clear_node_acl, detach_delete, find_typed_entity_id, merge_keyed_edge,
        merge_node, set_node_acl,
    };
    use crate::txn::{Cf, TxnError};
    use brainwire_core::schema::GraphMapping;

    const MAPPING: &str = r#"{"version":"1",
      "nodes":[{"label":"Person","properties":["name","age","score","active","tags"],
                "indexed_fields":["name","age"]},
               {"label":"City","properties":["title"]}],
      "edges":[{"type":"LIVES_IN","from":{"label":"Person"},"to":{"label":"City"},
                "properties":["edge_key","since"],"merge_key_fields":["edge_key"]}]}"#;

    type Props = BTreeMap<String, Value>;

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

    /// (label, key, props, acl): every property present, NULL where absent.
    fn nodes() -> Vec<(&'static str, &'static str, Props, Option<NodeAcl>)> {
        let person = |name: Value, age: Value, extra: &[(&str, Value)]| {
            let mut p = props(&[
                ("name", name),
                ("age", age),
                ("score", Value::Float(1.5)),
                ("active", Value::Bool(true)),
                ("tags", Value::List(vec![s("a"), Value::Int(2)])),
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
                person(Value::Null, Value::Int(40), &[("nick", s("b"))]),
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
            ("e1", "p1", "c1", Value::Int(2020)),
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

    fn bulk_loader<'a>(db: &'a Database, catalog: &Catalog, budget: usize) -> BulkLoader<'a> {
        db.bulk_loader(catalog, &["Person", "City"], &["LIVES_IN"], budget)
            .unwrap()
    }

    fn feed(load: &mut BulkLoader) {
        let all = nodes();
        for (label, key, p, a) in &all {
            let repeated = all.iter().filter(|n| n.1 == *key).count() > 1;
            load.node(label, key, p, a.as_ref(), repeated).unwrap();
        }
        let all = edges();
        for (key, src, dst, since) in &all {
            let repeated = all.iter().filter(|e| e.0 == *key).count() > 1;
            load.edge(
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
                let cf = [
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
                .find(|c| c.name() == name)
                .unwrap();
                let mut rows = txn.scan_prefix(cf, &[]).unwrap();
                if cf == Cf::Meta {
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
    fn bulk_and_transactional_loads_store_the_same_content() {
        for budget in [DEFAULT_BUDGET, 1] {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (_ra, txn_db, catalog) = open(a.path());
            load_by_transactions(&txn_db, &catalog);
            let (_rb, bulk_db, catalog) = open(b.path());
            let before = bulk_db.commit_sequence().unwrap();
            // A tiny budget spills a run per row: overlapping runs in one ingest.
            let mut load = bulk_loader(&bulk_db, &catalog, budget.max(4096));
            feed(&mut load);
            assert_eq!(load.finish().unwrap(), before + 1);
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

    #[test]
    fn later_transactions_work_on_a_bulk_store_and_never_reuse_ids() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, db, catalog) = open(dir.path());
        let reader = db.begin();
        let mut stale_writer = db.begin();
        stale_writer.put(Cf::Note, b"x".to_vec(), b"y".to_vec());
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&mut load);
        load.finish().unwrap();
        // Snapshot isolation: the earlier reader sees nothing of the load.
        assert!(reader.scan_prefix(Cf::Node, &[]).unwrap().is_empty());
        drop(reader);
        // An earlier writer cannot be checked against the load: it fails closed.
        assert!(matches!(stale_writer.commit(), Err(TxnError::Conflict)));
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

    /// 20,000 City rows with 36-byte keys: about 1.7 MB of key maps.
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
        let (_res, db, catalog) = open(dir.path());
        let started = std::time::Instant::now();
        let mut load = db.bulk_loader(&catalog, &["City"], &[], 1_800_000).unwrap();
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
        load.finish().unwrap();
        assert_eq!(db.stats().unwrap().nodes, 20_000);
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
        for labels in [&["City"][..], &[]] {
            let refusal = db.bulk_loader(&catalog, labels, &[], DEFAULT_BUDGET).err();
            assert!(
                matches!(refusal, Some(BulkError::Refused(_))),
                "{refusal:?}"
            );
            db.enable_relationship_index_format(&res).unwrap();
        }
    }

    #[test]
    fn a_load_stopped_before_or_during_ingest_leaves_the_store_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, db, catalog) = open(dir.path());
        let empty = content(&db);
        let sequence = db.commit_sequence();
        // Dies before ingest: the scratch files stay until the next open.
        let mut load = bulk_loader(&db, &catalog, 4096);
        feed(&mut load);
        std::mem::forget(load);
        assert!(dir.path().join(SCRATCH_DIR).exists());
        drop(db);
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        assert!(!dir.path().join(SCRATCH_DIR).exists());
        assert_eq!(content(&db), empty);
        // Dies after the first family's ingest: the next open undoes it.
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&mut load);
        STOP_AFTER_FIRST_INGEST.with(|s| s.set(true));
        assert!(load.finish().is_err());
        assert!(!db.begin().scan_prefix(Cf::Node, &[]).unwrap().is_empty());
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(content(&db), empty);
        assert!(db.commit_sequence() >= sequence);
        check_invariants(&db).unwrap();
        // And a load then succeeds.
        let mut load = bulk_loader(&db, &catalog, DEFAULT_BUDGET);
        feed(&mut load);
        load.finish().unwrap();
        check_invariants(&db).unwrap();
    }
}
