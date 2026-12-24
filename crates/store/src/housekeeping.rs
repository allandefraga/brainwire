//! Storage-side housekeeping (docs/guides/housekeeping.md): idle memtable flush, compaction
//! of families full of tombstones or level-0 files, info-log retention, empty schema
//! declarations, and orphaned index, primary-key, ACL and adjacency entries.
//!
//! Every routine is bounded and never blocks queries or writes: RocksDB flushes and compacts
//! beside them, and every graph change is an ordinary transaction (WAL-logged and synced like
//! any commit) that conflicts instead of overwriting a concurrent writer.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use brainwire_core::ids::{EdgeTypeId, NodeId, TypeId};
use brainwire_core::keys::get_u16;
use brainwire_core::schema::Catalog;

use crate::db::{Database, StoreError};
use crate::graph::{
    decode_edge_key, edge_key, index_field_prefix, node_id_value, node_key, GraphError,
};
use crate::txn::{Cf, Txn};

/// The most orphans of one kind a single verify keeps (and a repair deletes); the rest wait
/// for the next run, so memory stays bounded on a badly damaged store.
pub const MAX_ORPHANS: usize = 100_000;
/// Keys one orphan-scan transaction reads before it ends and the next one resumes.
pub const ORPHAN_SCAN_CHUNK: usize = 1_000_000;
/// Pages of 65,536 node ids (8 KiB each) the scan remembers as existing: 256 MiB, two billion
/// ids in a row. A node past them is looked up, so the answer stays right.
const MAX_PRESENT_PAGES: usize = 32 * 1024;
/// Orphans deleted per repair transaction.
const REPAIR_BATCH: usize = 1024;
/// A family is compacted for tombstones only with at least this many deletions in its SSTs:
/// below it the space is not worth a rewrite.
const MIN_TOMBSTONES: u64 = 1000;

/// Bytes of the regular files in `dir` whose names satisfy `pick` (not recursive).
pub fn file_bytes(dir: &Path, pick: impl Fn(&str) -> bool) -> u64 {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| pick(&e.file_name().to_string_lossy()))
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

/// One declaration with no data, as `schema_report` finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaItem {
    /// `label`, `relationshipType` or `index`.
    pub kind: &'static str,
    /// The label, the relationship type, or the index name.
    pub name: String,
    /// Empty reason when it may be dropped; otherwise why it is kept.
    pub kept: String,
}

impl SchemaItem {
    pub fn prunable(&self) -> bool {
        self.kept.is_empty()
    }
}

/// Orphans of each kind, and how many a repair deleted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanReport {
    /// Scalar index entries whose node is gone.
    pub index: u64,
    /// Primary-key (`entity_id`) entries whose node is gone.
    pub pk: u64,
    /// ACL entries whose node is gone.
    pub acl: u64,
    /// Adjacency entries (either direction) with a missing endpoint.
    pub edge: u64,
    /// Deleted by a repair, in total and by kind (`index`, `pk`, `acl`, `edge`).
    pub repaired: u64,
    pub repaired_by_kind: BTreeMap<&'static str, u64>,
}

impl OrphanReport {
    pub fn found(&self) -> u64 {
        self.index + self.pk + self.acl + self.edge
    }
}

/// Why a family needs a manual compaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionNeed {
    pub family: String,
    pub reason: &'static str,
}

enum Orphan {
    /// A key of `cf` that refers to the missing `node`.
    Key(Cf, Vec<u8>, NodeId),
    /// An adjacency entry in Out form (source, type, target, id), missing `node`.
    Edge(Vec<u8>, NodeId),
}

struct Stop;
impl From<StoreError> for Stop {
    fn from(_: StoreError) -> Self {
        Stop
    }
}

/// The nodes that existed when the scan began, one bit each: every other family is then judged
/// without a read per key. A clear bit is only a suspicion (the node may be newer).
#[derive(Default)]
struct Present(HashMap<u64, Box<[u64; 1024]>>);

impl Present {
    fn add(&mut self, id: NodeId) {
        let page = id.0 >> 16;
        if self.0.len() < MAX_PRESENT_PAGES || self.0.contains_key(&page) {
            let bits = self.0.entry(page).or_insert_with(|| Box::new([0; 1024]));
            bits[(id.0 >> 6) as usize & 1023] |= 1 << (id.0 & 63);
        }
    }

    fn has(&self, txn: &Txn<'_>, id: NodeId) -> Result<bool, StoreError> {
        let known = self
            .0
            .get(&(id.0 >> 16))
            .is_some_and(|bits| bits[(id.0 >> 6) as usize & 1023] >> (id.0 & 63) & 1 == 1);
        Ok(known || node_exists(txn, id)?)
    }
}

/// Whether node `id` exists, read past the block cache: a scan must not evict what queries
/// keep hot.
fn node_exists(txn: &Txn<'_>, id: NodeId) -> Result<bool, StoreError> {
    txn.exists_uncached(Cf::Node, &node_key(id))
}

/// Ends one chunk early (carries the key the next chunk starts at) or fails.
enum Chunk {
    Next(Vec<u8>),
    Failed(StoreError),
}

impl From<StoreError> for Chunk {
    fn from(e: StoreError) -> Self {
        Chunk::Failed(e)
    }
}

impl Database {
    /// Visit every key of `cf` (below `hi`, if given) in transactions of at most `chunk` keys
    /// each, resuming at the first key the previous one did not read; stops between chunks
    /// when `stop` says so.
    fn scan_chunks(
        &self,
        cf: Cf,
        hi: Option<&[u8]>,
        chunk: usize,
        stop: &dyn Fn() -> bool,
        mut visit: impl FnMut(&Txn<'_>, &[u8], &[u8]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut from: Vec<u8> = Vec::new();
        while !stop() {
            let txn = self.begin();
            let mut seen = 0;
            let each = |key: &[u8], value: &[u8]| {
                if seen == chunk.max(1) {
                    return Err(Chunk::Next(key.to_vec()));
                }
                seen += 1;
                visit(&txn, key, value).map_err(Chunk::Failed)
            };
            let walked = match hi {
                Some(hi) => txn.visit_range(cf, &from, hi, each),
                None => txn.visit_from(cf, &from, each),
            };
            match walked {
                Ok(()) => return Ok(()),
                Err(Chunk::Next(key)) => from = key,
                Err(Chunk::Failed(e)) => return Err(e),
            }
        }
        Ok(())
    }
}

impl Database {
    /// RocksDB's last sequence number: unchanged between two calls means nothing was written.
    pub fn latest_sequence(&self) -> u64 {
        self.db.latest_sequence_number()
    }

    /// Bytes held in memtables across the families.
    pub fn memtable_bytes(&self) -> u64 {
        self.db
            .property_int_value("rocksdb.cur-size-all-mem-tables")
            .ok()
            .flatten()
            .unwrap_or(0)
    }

    /// Bytes of the live write-ahead log files.
    pub fn wal_bytes(&self) -> u64 {
        file_bytes(self.directory(), |n| n.ends_with(".log"))
    }

    /// Flush every family's memtable to SST and wait. RocksDB drops a WAL file only after every
    /// family with data in it is flushed, so acknowledged data is never lost; afterwards the
    /// WAL a restart replays is nearly empty.
    pub fn flush_all(&self) -> Result<(), StoreError> {
        let families: Vec<_> = self
            .family_names()
            .filter_map(|n| self.db.cf_handle(n))
            .collect();
        let mut options = rocksdb::FlushOptions::default();
        options.set_wait(true);
        self.db
            .flush_cfs_opt(&families.iter().collect::<Vec<_>>(), &options)?;
        Ok(())
    }

    /// Families whose SSTs have at least `l0_files` level-0 files (0: never), or deletions
    /// that are at least `tombstone_percent` of their entries (0: never).
    pub fn compaction_needs(
        &self,
        l0_files: u64,
        tombstone_percent: u64,
    ) -> Result<Vec<CompactionNeed>, StoreError> {
        let mut per: BTreeMap<String, (u64, u64, u64)> = BTreeMap::new();
        for f in self.db.live_files()? {
            let e = per.entry(f.column_family_name).or_default();
            e.0 += u64::from(f.level == 0);
            e.1 += f.num_entries;
            e.2 += f.num_deletions;
        }
        Ok(per
            .into_iter()
            .filter_map(|(family, (l0, entries, deletes))| {
                let reason = if l0_files > 0 && l0 >= l0_files {
                    "level0_files"
                } else if tombstone_percent > 0
                    && deletes >= MIN_TOMBSTONES
                    && deletes.saturating_mul(100) >= entries.saturating_mul(tombstone_percent)
                {
                    "tombstones"
                } else {
                    return None;
                };
                Some(CompactionNeed { family, reason })
            })
            .collect())
    }

    /// SST bytes of one family.
    pub fn family_sst_bytes(&self, family: &str) -> Result<u64, StoreError> {
        Ok(self
            .db
            .live_files()?
            .iter()
            .filter(|f| f.column_family_name == family)
            .map(|f| f.size as u64)
            .sum())
    }

    /// Compact one whole family down to the last level, dropping the tombstones no snapshot
    /// needs. Automatic compactions keep running beside it (not exclusive).
    pub fn compact_family(&self, family: &str) -> Result<(), StoreError> {
        let Some(cf) = self.db.cf_handle(family) else {
            return Ok(());
        };
        let mut options = rocksdb::CompactOptions::default();
        options.set_exclusive_manual_compaction(false);
        options.set_bottommost_level_compaction(rocksdb::BottommostLevelCompaction::ForceOptimized);
        self.db
            .compact_range_cf_opt(&cf, None::<&[u8]>, None::<&[u8]>, &options);
        Ok(())
    }

    /// Delete rotated RocksDB info logs (`LOG.old.*`) beyond the newest `keep - 1` (the live
    /// `LOG` is the other one). Returns the files and bytes removed.
    pub fn prune_info_logs(&self, keep: usize) -> (u64, u64) {
        let mut old: Vec<(String, u64)> = std::fs::read_dir(self.directory())
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                let len = e.metadata().ok()?.len();
                name.starts_with("LOG.old.").then_some((name, len))
            })
            .collect();
        // The suffix is a microsecond timestamp: newest last.
        old.sort();
        let excess = old.len().saturating_sub(keep.saturating_sub(1));
        let (mut files, mut bytes) = (0, 0);
        for (name, len) in old.into_iter().take(excess) {
            if std::fs::remove_file(self.directory().join(name)).is_ok() {
                files += 1;
                bytes += len;
            }
        }
        (files, bytes)
    }

    /// Declarations with no data: labels with no node, relationship types with no edge, and
    /// scalar indexes with no entry. `protected` names (labels and types a hybrid link uses)
    /// are kept. An item is prunable when its `kept` reason is empty.
    pub fn schema_report(
        &self,
        protected: &BTreeSet<String>,
    ) -> Result<Vec<SchemaItem>, StoreError> {
        let txn = self.begin();
        let Some(catalog) = crate::graph::read_catalog(&txn)? else {
            return Ok(vec![]);
        };
        let ids: Vec<EdgeTypeId> = catalog.edge_types.iter().map(|t| t.id).collect();
        let used = edge_types_in_use(&txn, &ids)?;
        let mut items = report(
            &catalog,
            protected,
            &mut |ty| node_type_empty(&txn, ty),
            &used,
        )?;
        // Indexes of a label that keeps data: reported, never dropped by housekeeping.
        for ty in &catalog.node_types {
            if !node_type_empty(&txn, ty.id)? {
                for field in &ty.indexed {
                    if index_empty(&txn, ty.id, field)? {
                        items.push(SchemaItem {
                            kind: "index",
                            name: ty.index_name(field),
                            kept: "its label has data; drop it with DROP INDEX".into(),
                        });
                    }
                }
            }
        }
        Ok(items)
    }

    /// Drop the empty, prunable labels and relationship types (with their indexes) in one
    /// catalog change. `only`: just these `(kind, name)` items; `None`: every prunable one.
    /// Emptiness is checked again inside the transaction, which depends on the ranges it
    /// read: a node or edge committed meanwhile makes the commit conflict, and the drop is
    /// refused. Returns what was dropped.
    pub fn prune_schema(
        &self,
        protected: &BTreeSet<String>,
        only: Option<&BTreeSet<(String, String)>>,
    ) -> Result<Vec<SchemaItem>, GraphError> {
        let mut txn = self.begin();
        let dropped = stage_prune(&mut txn, protected, only)?;
        if !dropped.is_empty() {
            txn.commit()?;
        }
        Ok(dropped)
    }

    /// Find index, primary-key, ACL and adjacency entries that point to a node that no longer
    /// exists (at most `MAX_ORPHANS` of each kind), and delete them when `repair`. Each
    /// deletion checks, in its own transaction, that the node is still missing (node ids are
    /// never reused). Edges lose both directions and their relationship-index entries.
    pub fn find_orphans(&self, repair: bool) -> Result<OrphanReport, GraphError> {
        self.find_orphans_chunked(repair, ORPHAN_SCAN_CHUNK, &|| false)
    }

    /// `find_orphans`, reading at most `chunk` keys per transaction (so a store of any size
    /// is walked with bounded memory) and checking `stop` between chunks.
    pub fn find_orphans_chunked(
        &self,
        repair: bool,
        chunk: usize,
        stop: &dyn Fn() -> bool,
    ) -> Result<OrphanReport, GraphError> {
        let mut report = OrphanReport::default();
        let mut orphans: Vec<Orphan> = Vec::new();
        let mut keep = |count: &mut u64, kept: &mut usize, orphan: Orphan| {
            *count += 1;
            if *kept < MAX_ORPHANS {
                *kept += 1;
                orphans.push(orphan);
            }
        };
        let mut present = Present::default();
        self.scan_chunks(Cf::Node, None, chunk, stop, |_, key, _| {
            if let Ok(id) = node_id_value(key) {
                present.add(id);
            }
            Ok(())
        })?;
        // Scalar index keys: type id (below 0x10) .. node id; full-text keys start 0xFF.
        let mut kept = 0;
        self.scan_chunks(Cf::Idx, Some(&[0xFF]), chunk, stop, |txn, key, _| {
            let tail = key.get(key.len().saturating_sub(8)..).unwrap_or_default();
            if let Ok(id) = node_id_value(tail) {
                if !present.has(txn, id)? {
                    keep(
                        &mut report.index,
                        &mut kept,
                        Orphan::Key(Cf::Idx, key.to_vec(), id),
                    );
                }
            }
            Ok(())
        })?;
        let mut kept = 0;
        self.scan_chunks(Cf::Pk, None, chunk, stop, |txn, key, value| {
            if let Ok(id) = node_id_value(value) {
                if !present.has(txn, id)? {
                    keep(
                        &mut report.pk,
                        &mut kept,
                        Orphan::Key(Cf::Pk, key.to_vec(), id),
                    );
                }
            }
            Ok(())
        })?;
        let mut kept = 0;
        self.scan_chunks(Cf::Acl, None, chunk, stop, |txn, key, _| {
            if let Ok(id) = node_id_value(key) {
                if !present.has(txn, id)? {
                    keep(
                        &mut report.acl,
                        &mut kept,
                        Orphan::Key(Cf::Acl, key.to_vec(), id),
                    );
                }
            }
            Ok(())
        })?;
        let mut kept = 0;
        for cf in [Cf::Out, Cf::In] {
            // Keys are sorted by their own side: remember its last answer (it may span a
            // chunk edge; the cache then simply asks again in the next transaction).
            let mut own: Option<(NodeId, bool)> = None;
            self.scan_chunks(cf, None, chunk, stop, |txn, key, _| {
                let (a, ty, b, id) = decode_edge_key(key)?;
                let a_exists = match own {
                    Some((node, there)) if node == a => there,
                    _ => {
                        let there = present.has(txn, a)?;
                        own = Some((a, there));
                        there
                    }
                };
                let missing = if !a_exists {
                    Some(a)
                } else if !present.has(txn, b)? {
                    Some(b)
                } else {
                    None
                };
                if let Some(missing) = missing {
                    let out = match cf {
                        Cf::Out => key.to_vec(),
                        _ => edge_key(b, ty, a, id),
                    };
                    // Both directions of one edge are found; count the edge once.
                    if cf == Cf::Out || txn.get(Cf::Out, &out)?.is_none() {
                        keep(&mut report.edge, &mut kept, Orphan::Edge(out, missing));
                    }
                }
                Ok(())
            })?;
        }
        if repair {
            for batch in orphans.chunks(REPAIR_BATCH) {
                match self.repair_batch(batch, &mut report.repaired_by_kind) {
                    Ok(n) => report.repaired += n,
                    // A writer raced this batch: the next run sees it again.
                    Err(GraphError::Txn(crate::txn::TxnError::Conflict)) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(report)
    }

    fn repair_batch(
        &self,
        batch: &[Orphan],
        by_kind: &mut BTreeMap<&'static str, u64>,
    ) -> Result<u64, GraphError> {
        let mut kinds: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut txn = self.begin();
        let catalog = crate::graph::read_catalog(&txn)?;
        let mut removals = Vec::new();
        let mut deleted = 0;
        for orphan in batch {
            let node = match orphan {
                Orphan::Key(_, _, id) | Orphan::Edge(_, id) => *id,
            };
            if txn.get_for_update(Cf::Node, &node_key(node))?.is_some() {
                continue;
            }
            let kind = match orphan {
                Orphan::Key(Cf::Idx, ..) => "index",
                Orphan::Key(Cf::Pk, ..) => "pk",
                Orphan::Key(..) => "acl",
                Orphan::Edge(..) => "edge",
            };
            *kinds.entry(kind).or_default() += 1;
            match orphan {
                Orphan::Key(cf, key, _) => txn.delete(*cf, key.clone()),
                Orphan::Edge(out, _) => {
                    let (a, ty, b, id) = decode_edge_key(out)?;
                    if let Some(catalog) = catalog
                        .as_ref()
                        .filter(|_| txn.has_relationship_index_format())
                    {
                        crate::graph::collect_relationship_index_removals(
                            catalog,
                            &mut txn,
                            ty,
                            out,
                            |_| Ok::<_, GraphError>(()),
                            &mut removals,
                        )?;
                    }
                    txn.delete(Cf::Out, out.clone());
                    txn.delete(Cf::In, edge_key(b, ty, a, id));
                }
            }
            deleted += 1;
        }
        for key in removals {
            txn.delete(Cf::RelationshipIdx, key);
        }
        txn.commit()?;
        for (kind, n) in kinds {
            *by_kind.entry(kind).or_default() += n;
        }
        Ok(deleted)
    }
}

/// Stage `prune_schema`'s change in `txn` (which the caller commits).
pub(crate) fn stage_prune(
    txn: &mut Txn,
    protected: &BTreeSet<String>,
    only: Option<&BTreeSet<(String, String)>>,
) -> Result<Vec<SchemaItem>, GraphError> {
    let mut catalog = crate::catalog::load(txn)?;
    let wanted = |kind: &str, name: &str| {
        only.is_none_or(|s| s.contains(&(kind.to_string(), name.to_string())))
    };
    // Relationship types first; only those wanted need the adjacency scan (and its
    // dependency on every edge write).
    let candidates: Vec<EdgeTypeId> = catalog
        .edge_types
        .iter()
        .filter(|t| wanted("relationshipType", &t.name))
        .map(|t| t.id)
        .collect();
    if !candidates.is_empty() {
        txn.depend_prefix(Cf::Out, &[]);
    }
    let used = edge_types_in_use(txn, &candidates)?;
    let used: HashSet<EdgeTypeId> = catalog
        .edge_types
        .iter()
        .map(|t| t.id)
        .filter(|id| used.contains(id) || !candidates.contains(id))
        .collect();
    for ty in &catalog.node_types {
        if wanted("label", &ty.label) {
            depend_node_type(txn, ty.id)?;
        }
    }
    let mut empty = |ty: TypeId| -> Result<bool, StoreError> {
        let label = catalog.node_types.iter().find(|t| t.id == ty);
        Ok(label.is_some_and(|t| wanted("label", &t.label)) && node_type_empty(txn, ty)?)
    };
    let items: Vec<SchemaItem> = report(&catalog, protected, &mut empty, &used)?
        .into_iter()
        .filter(|i| i.prunable() && wanted(i.kind, &i.name))
        .collect();
    let mut dropped = Vec::new();
    for item in items {
        match item.kind {
            "relationshipType" => {
                let ty = catalog.edge_type(&item.name).expect("reported").clone();
                for index in &ty.property_indexes {
                    crate::relationship_index::drop(txn, &mut catalog, &index.name)?;
                }
                catalog.edge_types.retain(|t| t.id != ty.id);
                dropped.push(item);
            }
            "label" => {
                let ty = catalog.node_type(&item.name).expect("reported").clone();
                // Its scalar entries are stale; whoever declares the same id and property
                // again clears them first, or has them cleared before it builds.
                for field in &ty.indexed {
                    crate::catalog::queue_drop(txn, &index_field_prefix(ty.id, field));
                }
                for index in &ty.fulltext {
                    crate::fulltext::drop_by_name(txn, &mut catalog, &index.name)?;
                }
                for index in &ty.vector {
                    crate::vector::drop_by_name(txn, &mut catalog, &index.name)?;
                }
                catalog.node_types.retain(|t| t.id != ty.id);
                dropped.push(item);
            }
            _ => {}
        }
    }
    if dropped.is_empty() {
        return Ok(dropped);
    }
    crate::catalog::store_next(txn, &mut catalog)?;
    Ok(dropped)
}

/// The schema items with no data, and why each is kept, if it is.
fn report(
    catalog: &Catalog,
    protected: &BTreeSet<String>,
    empty: &mut dyn FnMut(TypeId) -> Result<bool, StoreError>,
    used_edges: &HashSet<EdgeTypeId>,
) -> Result<Vec<SchemaItem>, StoreError> {
    // A dropped type's id may go to the next new type (`Catalog::apply` allocates after the
    // highest): safe, because nothing stays keyed by it — no node or edge (checked), the drop
    // job of its scalar indexes runs before any build, a pending drop job of a relationship or
    // full-text index makes a new index on the same key wait for it, and a new scalar index is
    // built from nodes, not from keys.
    let common = |name: &str| {
        if name.starts_with('_') {
            "internal name".to_string()
        } else if protected.contains(name) {
            "used by a hybrid link".to_string()
        } else {
            String::new()
        }
    };
    let mut items = Vec::new();
    let mut dropped_edges = HashSet::new();
    for ty in &catalog.edge_types {
        if used_edges.contains(&ty.id) {
            continue;
        }
        let kept = common(&ty.name);
        if kept.is_empty() {
            dropped_edges.insert(ty.id);
        }
        items.push(SchemaItem {
            kind: "relationshipType",
            name: ty.name.clone(),
            kept,
        });
    }
    for ty in &catalog.node_types {
        if !empty(ty.id)? {
            continue;
        }
        let mut kept = common(&ty.label);
        if kept.is_empty() {
            if let Some(edge) = catalog.edge_types.iter().find(|e| {
                !dropped_edges.contains(&e.id)
                    && e.signatures.iter().any(|(a, b)| *a == ty.id || *b == ty.id)
            }) {
                kept = format!("relationship type {} names it", edge.name);
            } else if let Some(stream) = catalog.streams.iter().find(|s| s.owner == ty.id) {
                kept = format!("event stream {} belongs to it", stream.event_type);
            }
        }
        for field in &ty.indexed {
            items.push(SchemaItem {
                kind: "index",
                name: ty.index_name(field),
                kept: if kept.is_empty() {
                    String::new()
                } else {
                    format!("its label {} is kept", ty.label)
                },
            });
        }
        items.push(SchemaItem {
            kind: "label",
            name: ty.label.clone(),
            kept,
        });
    }
    Ok(items)
}

/// The relationship types among `ids` that have at least one edge (one adjacency scan,
/// stopping once every one of them is seen).
fn edge_types_in_use(txn: &Txn, ids: &[EdgeTypeId]) -> Result<HashSet<EdgeTypeId>, StoreError> {
    let mut seen = HashSet::new();
    if ids.is_empty() {
        return Ok(seen);
    }
    let wanted: HashSet<EdgeTypeId> = ids.iter().copied().collect();
    let result = txn.visit_prefix::<Stop>(Cf::Out, &[], |key, _| {
        let mut input = key.get(8..).unwrap_or_default();
        if let Ok(ty) = get_u16(&mut input) {
            let ty = EdgeTypeId(ty);
            if wanted.contains(&ty) {
                seen.insert(ty);
                if seen.len() == wanted.len() {
                    return Err(Stop);
                }
            }
        }
        Ok(())
    });
    match result {
        Ok(()) => Ok(seen),
        // A store error mid-scan must not read as "no edge": fail closed.
        Err(Stop) if seen.len() == wanted.len() => Ok(seen),
        Err(Stop) => Err(StoreError::Corrupt("adjacency scan failed".into())),
    }
}

fn node_type_empty(txn: &Txn, ty: TypeId) -> Result<bool, StoreError> {
    let (lo, hi) = NodeId::type_range(0, ty).map_err(|e| StoreError::Corrupt(e.to_string()))?;
    let mut found = false;
    let result = txn.visit_range::<Stop>(
        Cf::Node,
        &node_key(lo),
        &(hi.0 + 1).to_be_bytes(),
        |_, _| {
            found = true;
            Err(Stop)
        },
    );
    match (result, found) {
        (Err(Stop), false) => Err(StoreError::Corrupt("node scan failed".into())),
        _ => Ok(!found),
    }
}

/// Make a node of type `ty` committed after this transaction began conflict with it. Node ids
/// of one type share 22 bits (partition 0 and the type), so four 3-byte prefixes cover them.
fn depend_node_type(txn: &mut Txn, ty: TypeId) -> Result<(), StoreError> {
    let (lo, _) = NodeId::type_range(0, ty).map_err(|e| StoreError::Corrupt(e.to_string()))?;
    let b = lo.0.to_be_bytes();
    for seq_bits in 0..4u8 {
        txn.depend_prefix(Cf::Node, &[b[0], b[1], b[2] | seq_bits]);
    }
    Ok(())
}

fn index_empty(txn: &Txn, ty: TypeId, field: &str) -> Result<bool, StoreError> {
    let mut found = false;
    let result = txn.visit_prefix::<Stop>(Cf::Idx, &index_field_prefix(ty, field), |_, _| {
        found = true;
        Err(Stop)
    });
    match (result, found) {
        (Err(Stop), false) => Err(StoreError::Corrupt("index scan failed".into())),
        _ => Ok(!found),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig};
    use crate::graph::{check_invariants, merge_edge, merge_node, set_node_acl};
    use brainwire_core::acl::NodeAcl;
    use brainwire_core::schema::GraphMapping;
    use brainwire_core::value::Value;

    fn open() -> (tempfile::TempDir, Resources, Database) {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        (dir, res, db)
    }

    fn mapping(json: &str) -> GraphMapping {
        serde_json::from_str(json).unwrap()
    }

    /// The fixture ontology, then an "old" one whose types never got data, then one more
    /// label and type (the highest ids, which stay).
    fn with_leftovers(db: &Database) -> Catalog {
        db.apply_ontology(&mapping(include_str!(
            "../../core/tests/fixtures/graph_mapping.json"
        )))
        .unwrap();
        db.apply_ontology(&mapping(
            r#"{"version":"2","nodes":[
                {"label":"OldA","properties":["code"],"indexed_fields":["code"]},
                {"label":"OldB","properties":["name"]},
                {"label":"_Internal","properties":[]}],
              "edges":[{"type":"OLD_REL","from":{"label":"OldA"},"to":{"label":"OldB"}}]}"#,
        ))
        .unwrap();
        db.apply_ontology(&mapping(
            r#"{"version":"3","nodes":[{"label":"Tail","properties":[]}],
              "edges":[{"type":"TAIL_REL","from":{"label":"Customer"},"to":{"label":"Company"}}]}"#,
        ))
        .unwrap()
    }

    fn props(pairs: &[(&str, &str)]) -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
            .collect()
    }

    fn seed(db: &Database, catalog: &Catalog) -> (NodeId, NodeId) {
        let mut txn = db.begin();
        let c = merge_node(
            &mut txn,
            catalog,
            "Customer",
            "c1",
            &props(&[("email", "a@x")]),
        )
        .unwrap();
        let k = merge_node(
            &mut txn,
            catalog,
            "Company",
            "k1",
            &props(&[("industry", "it")]),
        )
        .unwrap();
        merge_edge(&mut txn, catalog, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        txn.commit().unwrap();
        (c, k)
    }

    fn names(items: &[SchemaItem], prunable: bool) -> BTreeSet<(String, String)> {
        items
            .iter()
            .filter(|i| i.prunable() == prunable)
            .map(|i| (i.kind.to_string(), i.name.clone()))
            .collect()
    }

    fn set(items: &[(&str, &str)]) -> BTreeSet<(String, String)> {
        items
            .iter()
            .map(|(k, n)| (k.to_string(), n.to_string()))
            .collect()
    }

    #[test]
    fn schema_report_lists_empty_declarations_and_why_some_stay() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        seed(&db, &catalog);
        let report = db.schema_report(&BTreeSet::new()).unwrap();
        assert_eq!(
            names(&report, true),
            set(&[
                ("label", "OldA"),
                ("label", "OldB"),
                ("label", "Segment"),
                ("index", "index_OldA_code"),
                ("label", "Tail"),
                ("relationshipType", "OLD_REL"),
                ("relationshipType", "IN_SEGMENT"),
                ("relationshipType", "TAIL_REL"),
            ])
        );
        let kept: BTreeMap<_, _> = report
            .iter()
            .filter(|i| !i.prunable())
            .map(|i| (i.name.as_str(), i.kept.as_str()))
            .collect();
        assert_eq!(kept["_Internal"], "internal name");
        // Customer has data but no one set `segment`.
        assert!(kept["index_Customer_segment"].contains("has data"));
        // A name a hybrid link uses stays.
        let protected = BTreeSet::from(["OldB".to_string()]);
        let report = db.schema_report(&protected).unwrap();
        let old_b = report.iter().find(|i| i.name == "OldB").unwrap();
        assert_eq!(old_b.kept, "used by a hybrid link");
    }

    #[test]
    fn prune_drops_empty_declarations_and_keeps_data() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        seed(&db, &catalog);
        let before = db.catalog().unwrap().unwrap().version;
        let dropped = db.prune_schema(&BTreeSet::new(), None).unwrap();
        assert_eq!(names(&dropped, true).len(), 7, "{dropped:?}");
        let after = db.catalog().unwrap().unwrap();
        assert!(after.version > before);
        let labels: Vec<_> = after.node_types.iter().map(|t| t.label.as_str()).collect();
        assert_eq!(labels, ["Customer", "Company", "_Internal"]);
        let types: Vec<_> = after.edge_types.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(types, ["WORKS_AT"]);
        let stats = db.stats().unwrap();
        assert_eq!((stats.nodes, stats.edges), (2, 1));
        check_invariants(&db).unwrap();
        // Nothing left to drop; declaring a label again (it may take a dropped id) just works.
        assert!(db.prune_schema(&BTreeSet::new(), None).unwrap().is_empty());
        let again = db
            .apply_ontology(&mapping(
                r#"{"version":"4","nodes":[{"label":"Fresh","properties":["code"],"indexed_fields":["code"]}]}"#,
            ))
            .unwrap();
        let mut txn = db.begin();
        merge_node(&mut txn, &again, "Fresh", "f1", &props(&[("code", "x")])).unwrap();
        txn.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn dropping_one_label_refuses_one_with_data() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        seed(&db, &catalog);
        let only = set(&[("label", "Company")]);
        assert!(db
            .prune_schema(&BTreeSet::new(), Some(&only))
            .unwrap()
            .is_empty());
        let only = set(&[("label", "OldB")]);
        // OLD_REL still names OldB, and it was not asked for.
        assert!(db
            .prune_schema(&BTreeSet::new(), Some(&only))
            .unwrap()
            .is_empty());
        let only = set(&[("relationshipType", "OLD_REL"), ("label", "OldB")]);
        let dropped = db.prune_schema(&BTreeSet::new(), Some(&only)).unwrap();
        assert_eq!(names(&dropped, true), only);
        assert!(db.catalog().unwrap().unwrap().node_type("OldA").is_some());
    }

    #[test]
    fn a_node_committed_during_a_prune_makes_the_prune_conflict() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        let only = set(&[("label", "OldB")]);
        let mut prune = db.begin();
        let only_rel = set(&[("relationshipType", "OLD_REL"), ("label", "OldB")]);
        assert_eq!(
            stage_prune(&mut prune, &BTreeSet::new(), Some(&only_rel))
                .unwrap()
                .len(),
            2
        );
        let mut writer = db.begin();
        merge_node(&mut writer, &catalog, "OldB", "b1", &BTreeMap::new()).unwrap();
        writer.commit().unwrap();
        assert!(matches!(
            prune.commit(),
            Err(crate::txn::TxnError::Conflict)
        ));
        assert!(db.catalog().unwrap().unwrap().node_type("OldB").is_some());
        assert!(db
            .prune_schema(&BTreeSet::new(), Some(&only))
            .unwrap()
            .is_empty());
        // An edge of a type being dropped conflicts the same way.
        let mut prune = db.begin();
        let rel = set(&[("relationshipType", "OLD_REL")]);
        assert_eq!(
            stage_prune(&mut prune, &BTreeSet::new(), Some(&rel))
                .unwrap()
                .len(),
            1
        );
        let mut writer = db.begin();
        let a = merge_node(&mut writer, &catalog, "OldA", "a1", &BTreeMap::new()).unwrap();
        let b = merge_node(&mut writer, &catalog, "OldB", "b1", &BTreeMap::new()).unwrap();
        merge_edge(&mut writer, &catalog, a, "OLD_REL", b, &BTreeMap::new()).unwrap();
        writer.commit().unwrap();
        assert!(prune.commit().is_err());
        check_invariants(&db).unwrap();
    }

    #[test]
    fn orphans_are_found_and_repaired_and_data_stays() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        let (c, _k) = seed(&db, &catalog);
        let mut txn = db.begin();
        let gone = merge_node(
            &mut txn,
            &catalog,
            "Customer",
            "gone",
            &props(&[("email", "g@x"), ("segment", "s")]),
        )
        .unwrap();
        merge_edge(&mut txn, &catalog, gone, "WORKS_AT", _k, &BTreeMap::new()).unwrap();
        set_node_acl(
            &mut txn,
            gone,
            &NodeAcl {
                allow: vec!["alice".into()],
                ..Default::default()
            },
        )
        .unwrap();
        txn.commit().unwrap();
        // A lost node row: its index, pk, ACL and adjacency entries are left behind.
        let mut txn = db.begin();
        txn.delete(Cf::Node, node_key(gone));
        txn.commit().unwrap();
        assert!(check_invariants(&db).is_err());
        let found = db.find_orphans(false).unwrap();
        assert_eq!(
            (found.index, found.pk, found.acl, found.edge, found.repaired),
            (2, 1, 1, 1, 0)
        );
        // One key per transaction walks the same families and finds the same orphans.
        let tiny = db.find_orphans_chunked(false, 1, &|| false).unwrap();
        assert_eq!(
            (tiny.index, tiny.pk, tiny.acl, tiny.edge),
            (found.index, found.pk, found.acl, found.edge)
        );
        // A stop signal ends the scan before the next chunk.
        assert_eq!(
            db.find_orphans_chunked(true, 1, &|| true).unwrap().found(),
            0
        );
        let repaired = db.find_orphans_chunked(true, 1, &|| false).unwrap();
        assert_eq!(repaired.repaired, 5);
        assert_eq!(db.find_orphans(false).unwrap().found(), 0);
        check_invariants(&db).unwrap();
        let stats = db.stats().unwrap();
        assert_eq!((stats.nodes, stats.edges), (2, 1));
        assert!(db.begin().get(Cf::Node, &node_key(c)).unwrap().is_some());
    }

    #[test]
    fn an_idle_flush_empties_the_memtables_and_keeps_the_data() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let catalog;
        {
            let db = Database::open(dir.path(), &res).unwrap();
            catalog = with_leftovers(&db);
            seed(&db, &catalog);
            let seq = db.latest_sequence();
            assert!(db.memtable_bytes() > 0);
            let wal = db.wal_bytes();
            assert!(wal > 0);
            db.flush_all().unwrap();
            assert!(db.wal_bytes() < wal, "{} >= {wal}", db.wal_bytes());
            assert_eq!(db.latest_sequence(), seq);
        }
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.stats().unwrap().nodes, 2);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn compaction_needs_follow_level0_files_and_tombstones() {
        let (_d, _r, db) = open();
        let catalog = with_leftovers(&db);
        let mut ids = Vec::new();
        for round in 0..3 {
            let mut txn = db.begin();
            for i in 0..1000 {
                ids.push(
                    merge_node(
                        &mut txn,
                        &catalog,
                        "Segment",
                        &format!("s{round}-{i}"),
                        &BTreeMap::new(),
                    )
                    .unwrap(),
                );
            }
            txn.commit().unwrap();
            db.flush_all().unwrap();
        }
        let needs = db.compaction_needs(3, 0).unwrap();
        assert!(
            needs
                .iter()
                .any(|n| n.family == "node" && n.reason == "level0_files"),
            "{needs:?}"
        );
        // RocksDB may already compact the delete-heavy file on its own (deletion collector).
        let before = db.family_sst_bytes("node").unwrap();
        let mut txn = db.begin();
        for id in &ids {
            crate::graph::detach_delete(&mut txn, *id).unwrap();
        }
        txn.commit().unwrap();
        db.flush_all().unwrap();
        db.compact_family("node").unwrap();
        let after = db.compaction_needs(3, 30).unwrap();
        assert!(after.iter().all(|n| n.family != "node"), "{after:?}");
        assert!(db.family_sst_bytes("node").unwrap() < before);
        assert_eq!(db.stats().unwrap().nodes, 0);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn info_logs_beyond_the_limit_are_removed_oldest_first() {
        let (dir, _r, db) = open();
        for n in 0..15u64 {
            std::fs::write(dir.path().join(format!("LOG.old.{}", 1_000_000 + n)), b"x").unwrap();
        }
        let count = || {
            std::fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("LOG.old."))
                .count()
        };
        let total = count();
        let (files, _) = db.prune_info_logs(10);
        assert_eq!(files as usize, total - 9);
        assert_eq!(count(), 9);
        assert!(dir.path().join("LOG.old.1000014").exists());
        assert!(!dir.path().join("LOG.old.1000000").exists());
    }
}
