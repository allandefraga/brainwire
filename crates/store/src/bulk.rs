//! Bulk first load (docs/online-bulk-load.md). Rows of labels and relationship types that
//! hold nothing yet are encoded into the exact keys and values the transactional writers
//! (`merge_node`, `set_node_acl`, `merge_keyed_edge`, `merge_edge`) would commit, sorted in
//! bounded memory into SST files in a private scratch directory, ingested, and published as
//! one commit.
//!
//! Memory: the budget holds the row buffers and the key index; nothing is kept per node or
//! relationship (a cache of ids found lately has a fixed size). Buffers go to disk as sorted runs, merged at the end (`crate::bulk_runs`),
//! which is also what finds a key given twice. The index maps the keys of loaded nodes to
//! their ids on disk, and only for labels that a loaded relationship type can point to. Nodes
//! that were already stored are read from the store, and [`BulkWatch`] tells publish which
//! nodes were deleted meanwhile.
//!
//! Atomicity: RocksDB ingests one column family per call, so before the
//! first ingest the publish creates the column family `bulk_load_pending_v1`
//! holding the load's id ranges, and drops it after the publishing commit.
//! An older binary refuses to open a store with a family it does not know. An
//! open that finds it with the id counters not yet advanced (the process died
//! mid-ingest) deletes exactly the keys of those id ranges, which the
//! precondition guarantees held nothing before.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use brainwire_core::acl::NodeAcl;
use brainwire_core::codec::{decode_row, encode_row, Row};
use brainwire_core::ids::{EdgeId, EdgeTypeId, NodeId, TypeId};
use brainwire_core::schema::{Catalog, EdgeType, NodeType};
use brainwire_core::value::Value;
use rocksdb::{IngestExternalFileOptions, Options};

use crate::bulk_runs::{
    open_runs, side_by_side, IdCache, KeyIndex, Run, Scratch, Sorter, ACL, CHUNK, IDX, IN,
    INGESTED, MERGE_KEYS, NODE, OUT, PK, RELATIONSHIP_IDX, REPEATED_EDGES, REPEATED_NODES,
    RUN_FAMILIES, VECTOR_IDX,
};
use crate::counts::Delta;
use crate::db::{Database, StoreError};
use crate::graph::{
    apply_props, check_edge_props, check_property_types, check_props, edge_key, encode_node,
    encode_node_acl, index_field_prefix, index_keys, key_error, node_key, pk_key, GraphError,
};
use crate::txn::Cf;

/// The loader's scratch directory inside the store; removed at every open.
pub const SCRATCH_DIR: &str = "bulk-load.tmp";
/// Exists only while a publish is in flight; see the module documentation.
pub(crate) const PENDING_FAMILY: &str = "bulk_load_pending_v1";
const PENDING_KEY: &[u8] = b"load";
const EDGE_COUNTER_KEY: &[u8] = b"seq/edge";
/// Keys read from disk at once: a read holds the block of each of its keys, 16 KiB, until it
/// ends, so a whole call of 10,000 rows would hold 160 MiB.
const LOOKUP: usize = 256;
/// Deletions one write of `recover` holds.
const UNDO_BATCH: usize = if cfg!(test) { 64 } else { 4 << 20 };
/// Deleted nodes remembered while a load is open; past it, any of them may be an end node.
const MAX_DELETED: usize = if cfg!(test) { 64 } else { 1 << 20 };
/// Source-table sets worth keeping per label: with more, the counts drop them all.
const MAX_SOURCE_SETS: usize = 65;
/// Least memory a load works with: with less, runs shrink towards one row each.
const MIN_BUDGET: usize = if cfg!(test) { 4096 } else { 1 << 20 };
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|p| p.into_inner())
}

/// What commits changed while a bulk load is open: the relationship types they wrote (a MERGE
/// may move no id counter) and the nodes they deleted among those the load may point to. It
/// is how publish learns of them without scanning the store or remembering every end node.
#[derive(Default)]
pub struct BulkWatch {
    armed: AtomicBool,
    seen: Mutex<Seen>,
}

#[derive(Default)]
struct Seen {
    rels: HashSet<u16>,
    /// Labels whose deleted nodes matter.
    labels: HashSet<u16>,
    deleted: Vec<u64>,
    /// More nodes were deleted than `deleted` keeps.
    overflow: bool,
}

impl BulkWatch {
    /// Called with a commit's writes once they are visible: a load that read the state before
    /// them was armed by then.
    pub(crate) fn note(&self, writes: &BTreeMap<(Cf, Vec<u8>), Option<Vec<u8>>>) {
        if !self.armed.load(Ordering::SeqCst) {
            return;
        }
        let family = |cf: Cf| {
            writes
                .range((cf, Vec::new())..)
                .take_while(move |((family, _), _)| *family == cf)
        };
        let mut seen = lock(&self.seen);
        for ((_, key), value) in family(Cf::Node) {
            let Ok(id) = key.as_slice().try_into().map(u64::from_be_bytes) else {
                continue;
            };
            if value.is_none() && seen.labels.contains(&NodeId(id).type_id().0) {
                if seen.deleted.len() < MAX_DELETED {
                    seen.deleted.push(id);
                } else {
                    seen.overflow = true;
                }
            }
        }
        for ((_, key), _) in family(Cf::Out) {
            if let Ok((_, ty, _, _)) = crate::graph::decode_edge_key(key) {
                seen.rels.insert(ty.0);
            }
        }
    }

    fn arm(&self, labels: HashSet<u16>) {
        *lock(&self.seen) = Seen {
            labels,
            ..Seen::default()
        };
        self.armed.store(true, Ordering::SeqCst);
    }

    fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
        *lock(&self.seen) = Seen::default();
    }

    fn written(&self, ty: EdgeTypeId) -> bool {
        lock(&self.seen).rels.contains(&ty.0)
    }
}

/// A loaded label.
struct Label {
    ty: TypeId,
    first: u64,
    /// A loaded relationship type can point to it: its keys go to the index.
    resolves: bool,
}

/// What the loader and its readers share, on any thread.
struct Shared {
    catalog: Catalog,
    typed: bool,
    labels: HashMap<String, Label>,
    rels: HashSet<String>,
    scratch: Scratch,
    /// Opened when the first key needs it.
    index: Mutex<Option<Arc<KeyIndex>>>,
    /// End nodes looked up lately.
    ids: IdCache,
    /// Of the store the load began on.
    watch: Arc<BulkWatch>,
}

impl Shared {
    /// Node ids mean nothing in another store, and one may have taken the place of the store
    /// the load began on.
    fn check_store(&self, db: &Database) -> Result<(), BulkError> {
        if Arc::ptr_eq(&self.watch, &db.bulk_watch) {
            return Ok(());
        }
        Err(refused("the database was replaced during the load"))
    }

    fn index(&self) -> Option<Arc<KeyIndex>> {
        lock(&self.index).clone()
    }
}

/// One node row: `merge_node`, then (`acl`) `set_node_acl`.
pub struct NodeRow<'a> {
    pub key: &'a str,
    pub props: &'a BTreeMap<String, Value>,
    pub acl: Option<NodeAcl>,
    /// The key may come again: see [`BulkLoader::node`].
    pub repeated: bool,
}

/// One relationship row, by the keys of its end nodes.
pub struct EdgeRow<'a> {
    pub src: &'a str,
    pub dst: &'a str,
    pub props: &'a BTreeMap<String, Value>,
    /// The merge key, or the pair of a keyless type, may come again.
    pub repeated: bool,
}

struct ReadyNode<'a> {
    key: &'a str,
    props: &'a BTreeMap<String, Value>,
    row: Row,
    value: Vec<u8>,
    acl: Option<Vec<u8>>,
    repeated: bool,
}

/// Checked and encoded node rows, for [`BulkLoader::add_nodes`].
pub struct NodeBatch<'a> {
    label: &'a str,
    rows: Vec<ReadyNode<'a>>,
    sources: BTreeSet<Vec<String>>,
    temporal: bool,
    /// Why the batch stops before the row after `rows`.
    failed: Option<BulkError>,
}

struct ReadyEdge<'a> {
    src: NodeId,
    dst: NodeId,
    props: &'a BTreeMap<String, Value>,
    row: Row,
    value: Vec<u8>,
    repeated: bool,
}

/// Checked, resolved and encoded relationship rows, for [`BulkLoader::add_edges`].
pub struct EdgeBatch<'a> {
    rel: &'a str,
    rows: Vec<ReadyEdge<'a>>,
    /// Positions of the rows whose end nodes do not exist, in the rows given.
    pub missing: Vec<usize>,
    /// An end node came from the store.
    stored_ends: bool,
    temporal: bool,
    failed: Option<BulkError>,
}

/// Prepares rows for a load without holding the loader, so several threads can feed one load.
#[derive(Clone)]
pub struct BulkReader(Arc<Shared>);

fn index_node(key: &[u8]) -> Vec<u8> {
    [b"n", key].concat()
}

/// The identity of a keyed relationship: its ends, its type and the values of its merge key.
fn edge_identity(
    (src, ty, dst): (NodeId, EdgeTypeId, NodeId),
    fields: &[String],
    props: &BTreeMap<String, Value>,
) -> Vec<u8> {
    let mut key = src.0.to_be_bytes().to_vec();
    key.extend_from_slice(&ty.0.to_be_bytes());
    key.extend_from_slice(&dst.0.to_be_bytes());
    for field in fields {
        if let Some(Value::Str(value)) = props.get(field) {
            brainwire_core::keys::put_bytes(&mut key, value.as_bytes());
        }
    }
    key
}

/// The properties of a repeated row as given, NULLs included, for the log it waits in.
fn encode_delta(props: &BTreeMap<String, Value>) -> Vec<u8> {
    encode_row(&Row {
        extra: props.clone(),
        ..Row::default()
    })
}

fn has_temporal(props: &BTreeMap<String, Value>) -> bool {
    props.values().any(|v| v.temporal().is_some())
}

impl BulkReader {
    /// Rows for `label`, checked and encoded.
    pub fn nodes<'a>(
        &self,
        label: &'a str,
        rows: impl IntoIterator<Item = NodeRow<'a>>,
    ) -> NodeBatch<'a> {
        let mut batch = NodeBatch {
            label,
            rows: Vec::new(),
            sources: BTreeSet::new(),
            temporal: false,
            failed: None,
        };
        batch.failed = rows
            .into_iter()
            .try_for_each(|row| self.ready_node(&mut batch, row))
            .err();
        batch
    }

    fn ready_node<'a>(
        &self,
        batch: &mut NodeBatch<'a>,
        NodeRow {
            key,
            props,
            acl,
            repeated,
        }: NodeRow<'a>,
    ) -> Result<(), BulkError> {
        check_props(props)?;
        let ty = match (
            self.0.catalog.node_type(batch.label),
            self.0.labels.contains_key(batch.label),
        ) {
            (Some(ty), true) => ty,
            (Some(_), false) => {
                return Err(refused(format!("{} is not part of the load", batch.label)))
            }
            (None, _) => return Err(GraphError::UnknownLabel(batch.label.into()).into()),
        };
        let mut row = Row {
            schema_version: self.0.catalog.version,
            ..Row::default()
        };
        apply_props(&mut row, &ty.columns, props);
        if self.0.typed {
            check_property_types(&row, &ty.columns, batch.label)?;
        }
        let encoded = acl.as_ref().map(encode_node_acl).transpose()?;
        if let Some(acl) = acl {
            let mut sources = acl.sources;
            sources.sort();
            sources.dedup();
            if batch.sources.len() < MAX_SOURCE_SETS {
                batch.sources.insert(sources);
            }
        }
        batch.temporal |= has_temporal(props);
        batch.rows.push(ReadyNode {
            key,
            props,
            value: encode_node(key, &row),
            row,
            acl: encoded,
            repeated,
        });
        Ok(())
    }

    /// The ids of `keys` in `label`, and whether they came from the store.
    fn resolve(
        &self,
        db: &Database,
        label: &str,
        keys: &[&str],
    ) -> Result<(Vec<Option<NodeId>>, bool), BulkError> {
        let ty = self
            .0
            .catalog
            .node_type(label)
            .ok_or_else(|| GraphError::UnknownLabel(label.into()))?
            .id;
        let cache = &self.0.ids;
        let mut ids: Vec<_> = keys.iter().map(|key| cache.get(ty.0, key)).collect();
        let mut wanted: Vec<(&str, usize)> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| ids[*i].is_none())
            .map(|(i, key)| (*key, i))
            .collect();
        // Keys side by side share a block.
        wanted.sort_unstable();
        let mut found = |(key, i): (&str, usize), id: Option<NodeId>| {
            if let Some(id) = id {
                cache.put(ty.0, key, id);
                ids[i] = Some(id);
            }
        };
        let stored = !self.0.labels.contains_key(label);
        let (txn, index) = (db.begin(), self.0.index());
        for part in wanted.chunks(LOOKUP) {
            if stored {
                let keys: Vec<&str> = part.iter().map(|(key, _)| *key).collect();
                crate::graph::find_typed_entity_ids_keyed::<GraphError>(
                    &txn,
                    &keys,
                    ty,
                    |i, id| {
                        found(part[i], id);
                        Ok(())
                    },
                )?;
            } else if let Some(index) = &index {
                let key = |(key, _): &(&str, usize)| index_node(&pk_key(key, ty));
                let keys: Vec<_> = part.iter().map(key).collect();
                for (hit, at) in index.get_many(&keys)?.into_iter().zip(part) {
                    found(*at, hit.map(|(id, _)| NodeId(id)));
                }
            }
        }
        Ok((ids, stored))
    }

    /// Relationship rows of one type and pair of labels, with their end nodes resolved in one
    /// read per side: nodes of this load that were added before, or nodes of the store (`db`,
    /// the one the loader was created on) for a label outside the load.
    pub fn edges<'a>(
        &self,
        db: &Database,
        rel: &'a str,
        (src_label, dst_label): (&str, &str),
        rows: &[EdgeRow<'a>],
    ) -> EdgeBatch<'a> {
        let mut batch = EdgeBatch {
            rel,
            rows: Vec::with_capacity(rows.len()),
            missing: Vec::new(),
            stored_ends: false,
            temporal: false,
            failed: None,
        };
        batch.failed = self
            .ready_edges(&mut batch, db, (src_label, dst_label), rows)
            .err();
        batch
    }

    fn ready_edges<'a>(
        &self,
        batch: &mut EdgeBatch<'a>,
        db: &Database,
        (src_label, dst_label): (&str, &str),
        rows: &[EdgeRow<'a>],
    ) -> Result<(), BulkError> {
        let Shared { catalog, rels, .. } = &*self.0;
        self.0.check_store(db)?;
        if rows.is_empty() {
            return Ok(());
        }
        let et = catalog
            .edge_type(batch.rel)
            .ok_or_else(|| GraphError::UnknownEdgeType(batch.rel.into()))?;
        if !rels.contains(batch.rel) {
            return Err(refused(format!("{} is not part of the load", batch.rel)));
        }
        let keys = |end: fn(&EdgeRow<'a>) -> &'a str| rows.iter().map(end).collect::<Vec<_>>();
        let (srcs, stored) = self.resolve(db, src_label, &keys(|r| r.src))?;
        batch.stored_ends |= stored;
        let (dsts, stored) = self.resolve(db, dst_label, &keys(|r| r.dst))?;
        batch.stored_ends |= stored;
        for (i, r) in rows.iter().enumerate() {
            check_edge_props(r.props)?;
            for field in &et.merge_key_fields {
                if !matches!(r.props.get(field), Some(Value::Str(v)) if !v.is_empty()) {
                    return Err(key_error(field).into());
                }
            }
            let (Some(src), Some(dst)) = (srcs[i], dsts[i]) else {
                batch.missing.push(i);
                continue;
            };
            if !et.signatures.contains(&(src.type_id(), dst.type_id())) {
                return Err(GraphError::BadSignature(et.name.clone()).into());
            }
            let mut row = Row {
                schema_version: catalog.version,
                ..Row::default()
            };
            apply_props(&mut row, &et.columns, r.props);
            if self.0.typed {
                check_property_types(&row, &et.columns, &et.name)?;
            }
            batch.temporal |= has_temporal(r.props);
            batch.rows.push(ReadyEdge {
                src,
                dst,
                props: r.props,
                value: encode_row(&row),
                row,
                repeated: r.repeated,
            });
        }
        Ok(())
    }
}

pub struct BulkLoader {
    shared: Arc<Shared>,
    budget: usize,
    /// Bytes set aside for looking up keys: the cache of ids, and the key index once open.
    lookup_bytes: usize,
    /// Next node id sequence per label.
    next: HashMap<String, u64>,
    /// Labels that got a row declared repeated: every later row asks the index.
    repeats: HashSet<String>,
    /// Source-table sets of the node ACLs per label, for the counts.
    sources: BTreeMap<u16, BTreeSet<Vec<String>>>,
    first_edge: u64,
    next_edge: u64,
    /// Rows logged as repeated, in order of arrival.
    logged: u64,
    sorters: [Sorter; RUN_FAMILIES.len()],
    /// An end node came from the store.
    stored_ends: bool,
    /// A row holds a date, a time or a duration.
    temporal: bool,
    /// Rows were lost to this error: the load cannot be published.
    broken: Option<Cow<'static, str>>,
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
    /// loaded label and no relationship of a loaded type exists (without exact counts, and for a
    /// relationship type whose source label is outside the load, that walks
    /// the source label's relationships). `publish_bulk` checks again, catalog
    /// included. `budget` bounds the loader's own memory, in
    /// bytes (at least 1 MiB), whatever the number of rows; what does not fit waits in the scratch directory.
    /// Rows must carry every property (NULL to remove), as a repeated
    /// key merges like consecutive transactional writes.
    pub fn bulk_loader(
        &self,
        catalog: &Catalog,
        labels: &[&str],
        rels: &[&str],
        budget: usize,
    ) -> Result<BulkLoader, BulkError> {
        let load = self.begin_bulk(catalog, labels, rels, budget.max(MIN_BUDGET));
        if load.is_err() {
            self.bulk_watch.disarm();
        }
        load
    }

    fn begin_bulk(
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
        let rel_types: Vec<&EdgeType> = rels
            .iter()
            .map(|&rel| {
                catalog
                    .edge_type(rel)
                    .ok_or_else(|| GraphError::UnknownEdgeType(rel.into()))
            })
            .collect::<Result<_, _>>()?;
        let ends: HashSet<TypeId> = rel_types
            .iter()
            .flat_map(|et| et.signatures.iter().flat_map(|(src, dst)| [*src, *dst]))
            .collect();
        // Armed before the checks below, so a write between them and the publish is seen.
        let watch = Arc::clone(&self.bulk_watch);
        watch.arm(ends.iter().map(|ty| ty.0).collect());
        let (mut loaded, mut next) = (HashMap::new(), HashMap::new());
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
            next.insert(label.to_string(), first);
            loaded.insert(
                label.to_string(),
                Label {
                    ty: ty.id,
                    first,
                    resolves: ends.contains(&ty.id),
                },
            );
        }
        let types: HashSet<TypeId> = loaded.values().map(|l| l.ty).collect();
        for et in rel_types {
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
        // A load of nodes alone looks nothing up; one of relationships alone, little else.
        let cache = match (rels.is_empty(), loaded.is_empty()) {
            (true, _) => 0,
            (false, true) => budget / 2,
            (false, false) => budget / 4,
        };
        let resolves = loaded.values().any(|l| l.resolves);
        let mut load = BulkLoader {
            shared: Arc::new(Shared {
                catalog: catalog.clone(),
                typed: self.has_typed_property_format(),
                labels: loaded,
                rels: rels.iter().map(|r| r.to_string()).collect(),
                scratch: Scratch::new(scratch, self.disk_reserve),
                index: Mutex::new(None),
                ids: IdCache::new(cache),
                watch,
            }),
            budget,
            lookup_bytes: cache,
            next,
            repeats: HashSet::new(),
            sources: BTreeMap::new(),
            first_edge,
            next_edge: first_edge,
            logged: 0,
            sorters: std::array::from_fn(|family| Sorter::new(family, chunk)),
            stored_ends: false,
            temporal: false,
            broken: None,
            finished: false,
        };
        if resolves {
            load.open_index()?;
        }
        Ok(load)
    }
}

/// A source outside the load may already hold edges of this type: the loader writes only
/// into types that are empty (a keyless edge writes no counter, so publish asks again).
fn check_rel_is_empty(
    db: &Database,
    et: &EdgeType,
    loaded: &HashSet<TypeId>,
) -> Result<(), BulkError> {
    let holds = || refused(format!("{} already holds relationships", et.name));
    if let Some(counts) = db.begin().counts()? {
        return match counts.edges.get(&et.id) {
            Some(_) => Err(holds()),
            None => Ok(()),
        };
    }
    let mut it = db.db.raw_iterator_cf(&db.cf("out")?);
    for (src, _) in &et.signatures {
        if loaded.contains(src) {
            continue;
        }
        let (mut from, hi) = type_range(*src)?;
        // From node to node, straight to where this type would start.
        loop {
            it.seek(&from);
            let Some(key) = it.key().filter(|k| *k < hi.as_slice()) else {
                break;
            };
            let (node, ty, _, _) = crate::graph::decode_edge_key(key)?;
            if ty == et.id {
                return Err(holds());
            }
            from = if ty < et.id {
                [&node.0.to_be_bytes()[..], &et.id.0.to_be_bytes()].concat()
            } else {
                (node.0 + 1).to_be_bytes().to_vec()
            };
        }
        it.status()?;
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

fn rel_name(catalog: &Catalog, ty: u16) -> &str {
    let found = catalog.edge_types.iter().find(|et| et.id.0 == ty);
    found.map_or("?", |et| et.name.as_str())
}

fn label_name(catalog: &Catalog, ty: u16) -> &str {
    let found = catalog.node_types.iter().find(|t| t.id.0 == ty);
    found.map_or("?", |t| t.label.as_str())
}

/// The error for a key found twice in one run, where the key itself is at hand.
fn duplicate_key(catalog: &Catalog, family: usize, key: &[u8]) -> BulkError {
    let ty = |at: usize| {
        key.get(at..at + 2)
            .map_or(0, |b| u16::from_be_bytes([b[0], b[1]]))
    };
    match family {
        PK => {
            let name = brainwire_core::keys::get_bytes(&mut &key[..]).unwrap_or_default();
            refused(format!(
                "{} key {:?} repeats undeclared",
                label_name(catalog, ty(key.len().saturating_sub(2))),
                String::from_utf8_lossy(&name)
            ))
        }
        OUT | IN => match crate::graph::decode_edge_key(key) {
            Ok((a, _, b, _)) => {
                let (src, dst) = if family == IN { (b, a) } else { (a, b) };
                refused(format!(
                    "{} got the pair (node {}, node {}) twice without repeated=true",
                    rel_name(catalog, ty(8)),
                    src.0,
                    dst.0
                ))
            }
            Err(e) => e.into(),
        },
        MERGE_KEYS => duplicate_type(catalog, family, ty(8)),
        _ => duplicate_type(catalog, family, 0),
    }
}

/// The error for a key found twice across runs, where only its type is known.
fn duplicate_type(catalog: &Catalog, family: usize, ty: u16) -> BulkError {
    match family {
        PK => refused(format!(
            "{} got the same key twice without repeated=true",
            label_name(catalog, ty)
        )),
        OUT | IN => refused(format!(
            "{} got the same pair twice without repeated=true",
            rel_name(catalog, ty)
        )),
        MERGE_KEYS => refused(format!(
            "{} got the same key twice without repeated=true",
            rel_name(catalog, ty)
        )),
        RELATIONSHIP_IDX => refused("a relationship pair was given twice without repeated=true"),
        _ => StoreError::Corrupt(format!("{} holds a key twice", RUN_FAMILIES[family])).into(),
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
    crate::standby::forget(path)?;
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

/// A load whose rows are all in sorted files, ready for `Database::publish_bulk`.
/// Dropping it removes its scratch files.
pub struct PreparedLoad {
    shared: Arc<Shared>,
    /// (type, first seq, next seq) per loaded label.
    labels: Vec<(TypeId, u64, u64)>,
    first_edge: u64,
    next_edge: u64,
    temporal: bool,
    stored_ends: bool,
    /// What the load adds to the counts.
    delta: Delta,
    runs: Vec<Run>,
    published: bool,
}

impl Drop for PreparedLoad {
    fn drop(&mut self) {
        self.shared.watch.disarm();
        if !self.published {
            let _ = remove_scratch(&self.shared.scratch.dir);
        }
    }
}

impl PreparedLoad {
    /// Whether a loaded relationship starts or ends at a node deleted since the load began.
    /// Outgoing keys start with the source, incoming ones with the target.
    fn lost_an_end(&self) -> Result<bool, BulkError> {
        let (mut deleted, overflow) = {
            let seen = lock(&self.shared.watch.seen);
            (seen.deleted.clone(), seen.overflow)
        };
        if !self.stored_ends || deleted.is_empty() {
            return Ok(false);
        }
        if overflow {
            return Ok(true);
        }
        deleted.sort_unstable();
        for family in [OUT, IN] {
            let scratch = &self.shared.scratch;
            // The scratch store takes the files it opens: give it links to them.
            let linked = self.runs[family]
                .linked(scratch)
                .map_err(|e| StoreError::Corrupt(format!("bulk scratch: {e}")))?;
            let dir = scratch.path("check");
            let db = open_runs(&dir, vec![linked])?;
            let mut it = db.raw_iterator();
            for id in &deleted {
                it.seek(id.to_be_bytes());
                if it
                    .key()
                    .is_some_and(|key| key.starts_with(&id.to_be_bytes()))
                {
                    return Ok(true);
                }
                it.status()?;
            }
            drop(it);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(false)
    }
}

#[cfg(test)]
thread_local! {
    /// Test hook: fail the publish after this many families were ingested.
    static STOP_AFTER_INGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Test hook: fail at this point: of `publish_bulk` (1 the record, 2 the drop) or of the
    /// loader (3 before a run is written, 4 after a merge wrote its files, 5 a panic once a merge
    /// took its runs).
    static FAIL_AT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    /// Test hook: wait there to be killed instead of failing.
    static HANG: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn hang_if_told() {
    if HANG.with(|h| h.get()) {
        println!("ready to die");
        loop {
            std::thread::park();
        }
    }
}

pub(crate) fn injected(_point: u8) -> Result<(), StoreError> {
    #[cfg(test)]
    if FAIL_AT.with(|f| f.get()) == _point {
        hang_if_told();
        FAIL_AT.with(|f| f.set(0));
        assert!(_point != 5, "injected panic");
        return Err(StoreError::Corrupt("injected by the test hook".into()));
    }
    Ok(())
}

impl Database {
    /// Ingest a prepared load and publish it as one commit; returns its commit
    /// sequence. Exclusive (`&mut self`): no transaction or snapshot of this
    /// handle is open meanwhile. After a success, reopen the store if [`Self::needs_reopen`]
    /// says so. The checks of `bulk_loader` are repeated
    /// first and refuse (`BulkError::Refused`) before anything is written. A
    /// failure after that leaves the store uncertain: drop this handle; the
    /// next open undoes the partial ingest.
    pub fn publish_bulk(&mut self, mut load: PreparedLoad) -> Result<u64, BulkError> {
        load.shared.check_store(self)?;
        // An index declared meanwhile would miss the loaded nodes.
        if self.catalog()?.as_ref() != Some(&load.shared.catalog) {
            return Err(refused("the catalog changed during the load"));
        }
        for &(ty, first, _) in &load.labels {
            if counter(self, &crate::alloc::node_counter_key(ty), 0)? != first
                || !range_is_empty(self, "node", &type_range(ty)?)
            {
                return Err(refused("a loaded label changed during the load"));
            }
        }
        // Counters do not move when a node is deleted: the watch saw it. The publish is
        // exclusive, so nothing can change after this check.
        if load.lost_an_end()? {
            return Err(refused("a node an edge points to changed during the load"));
        }
        if counter(self, EDGE_COUNTER_KEY, 1)? != load.first_edge {
            return Err(refused("relationships were written during the load"));
        }
        let rels: Vec<&EdgeType> = load
            .shared
            .rels
            .iter()
            .filter_map(|rel| load.shared.catalog.edge_type(rel))
            .collect();
        // Nor does every MERGE move the counter: keyed ids are leased in blocks, keyless ones
        // take none.
        if rels.iter().any(|et| load.shared.watch.written(et.id)) {
            return Err(refused("relationships were written during the load"));
        }
        let nodes: Vec<_> = load
            .labels
            .iter()
            .map(|&(ty, first, next)| serde_json::json!([ty.0, first, next]))
            .collect();
        let mut record = serde_json::json!({ "nodes": nodes });
        if load.stored_ends {
            record["rels"] = rels.iter().map(|et| et.id.0).collect();
        }
        let record = record.to_string();
        // Nothing below but the record and the counters is in the log.
        self.forget_followers()?;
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
        let seq = db.committer.publish_external(db, &load.delta, |batch| {
            let mut ingest = IngestExternalFileOptions::default();
            ingest.set_move_files(true);
            #[cfg(test)]
            let mut ingested = 0;
            for (family, run) in RUN_FAMILIES.iter().zip(&load.runs) {
                if !run.files.is_empty() {
                    let files: Vec<&Path> = run.files.iter().map(|f| f.path.as_path()).collect();
                    db.db
                        .ingest_external_file_cf_opts(&db.cf(family)?, &ingest, files)?;
                    #[cfg(test)]
                    {
                        ingested += 1;
                        if STOP_AFTER_INGESTS.with(|s| s.get()) == ingested {
                            hang_if_told();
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
        let _ = remove_scratch(&load.shared.scratch.dir);
        Ok(seq)
    }
}

impl Database {
    /// Whether this handle refuses to write until the store is opened again, as after a write
    /// whose outcome is unknown.
    pub fn needs_reopen(&self) -> bool {
        self.committer.needs_reopen()
    }
}

impl BulkLoader {
    /// Prepares rows for this load on any thread; see [`BulkReader`].
    pub fn reader(&self) -> BulkReader {
        BulkReader(Arc::clone(&self.shared))
    }

    /// Bytes the loader holds now (buffered rows, and what looks up keys), against its budget.
    pub fn held_bytes(&self) -> usize {
        self.lookup_bytes + self.sorters.iter().map(Sorter::bytes).sum::<usize>()
    }

    /// Bytes of the load's files on disk.
    pub fn scratch_bytes(&self) -> u64 {
        let runs = self.sorters.iter().flat_map(|s| &s.runs).map(Run::bytes);
        runs.sum::<u64>() + self.shared.index().map_or(0, |i| i.disk_bytes())
    }

    /// The key index takes its share of the budget from the row buffers.
    fn open_index(&mut self) -> Result<Arc<KeyIndex>, BulkError> {
        let mut index = lock(&self.shared.index);
        if let Some(open) = &*index {
            return Ok(Arc::clone(open));
        }
        let memory = self.budget / 4;
        self.lookup_bytes += memory;
        let open = KeyIndex::open(&self.shared.scratch.path("keys"), memory)?;
        let open = Arc::new(open);
        *index = Some(Arc::clone(&open));
        Ok(open)
    }

    /// An error or a panic may lose rows: the load must not be published without them.
    fn guard<T>(
        &mut self,
        work: impl FnOnce(&mut Self) -> Result<T, BulkError>,
    ) -> Result<T, BulkError> {
        if let Some(why) = &self.broken {
            return Err(refused(format!("the load failed before: {why}")));
        }
        self.broken = Some("it stopped at work on its rows".into());
        let result = work(self);
        if let Err(e) = &result {
            self.broken = Some(e.to_string().into());
            // The disk may be what failed: give the space back now, not when the load is dropped.
            *lock(&self.shared.index) = None;
            self.sorters = std::array::from_fn(|family| Sorter::new(family, CHUNK));
            let _ = remove_scratch(&self.shared.scratch.dir);
        } else {
            self.broken = None;
        }
        result
    }

    /// Add one node row, as `merge_node` then (`acl`) `set_node_acl` would.
    /// A key that comes more than once must be declared `repeated` at its first row (a later
    /// row may leave it out): its rows merge at finish, the last write winning. Without it the
    /// load is refused, here or at finish.
    pub fn node(
        &mut self,
        label: &str,
        key: &str,
        props: &BTreeMap<String, Value>,
        acl: Option<&NodeAcl>,
        repeated: bool,
    ) -> Result<(), BulkError> {
        let row = NodeRow {
            key,
            props,
            acl: acl.cloned(),
            repeated,
        };
        let batch = self.reader().nodes(label, [row]);
        self.add_nodes(batch).1
    }

    /// Adds the rows of a batch in order and tells how many were added before an error. An
    /// error of the store ends the load; after one about a row, the rows before it stay.
    pub fn add_nodes(&mut self, batch: NodeBatch) -> (u64, Result<(), BulkError>) {
        let mut added = 0;
        if let (Some(label), false) = (self.shared.labels.get(batch.label), batch.rows.is_empty()) {
            let sets = self.sources.entry(label.ty.0).or_default();
            sets.extend(batch.sources);
            while sets.len() > MAX_SOURCE_SETS {
                sets.pop_last();
            }
        }
        self.temporal |= batch.temporal;
        let shared = Arc::clone(&self.shared);
        for row in batch.rows {
            match self.add_node(&shared, batch.label, row) {
                Ok(()) => added += 1,
                Err(e) => return (added, Err(e)),
            }
        }
        (added, batch.failed.map_or(Ok(()), Err))
    }

    fn add_node(&mut self, shared: &Shared, label: &str, n: ReadyNode) -> Result<(), BulkError> {
        let (l, ty) = (
            &shared.labels[label],
            shared.catalog.node_type(label).expect("loaded label"),
        );
        let pk = pk_key(n.key, l.ty);
        let mut known = None;
        if n.repeated || self.repeats.contains(label) {
            let index = self.open_index()?;
            known = index.get(&index_node(&pk))?;
            if matches!(known, Some((_, false))) {
                return Err(refused(format!(
                    "{label} key {:?} repeats undeclared",
                    n.key
                )));
            }
        }
        let repeated = n.repeated || known.is_some();
        let id = match known {
            Some((id, _)) => NodeId(id),
            None => {
                let next = self.next.get_mut(label).expect("loaded label");
                let id = NodeId::new(0, l.ty, *next).map_err(GraphError::from)?;
                *next += 1;
                id
            }
        };
        self.guard(|load| {
            if known.is_none() && (repeated || l.resolves) {
                load.open_index()?.put(&index_node(&pk), id.0, repeated)?;
            }
            if repeated {
                if !load.repeats.contains(label) {
                    load.repeats.insert(label.into());
                }
                let mut value = Vec::with_capacity(n.key.len() + 64);
                brainwire_core::keys::put_bytes(&mut value, n.key.as_bytes());
                let acl = n.acl.as_deref();
                value.extend_from_slice(&acl.map_or(0, |a| a.len() as u32 + 1).to_be_bytes());
                value.extend_from_slice(acl.unwrap_or_default());
                value.extend_from_slice(&encode_delta(n.props));
                load.log(REPEATED_NODES, &node_key(id), &value);
            } else {
                emit_node(
                    &mut load.sorters,
                    ty,
                    (id, &pk),
                    (&n.row, &n.value),
                    n.acl.as_deref(),
                );
            }
            load.within_budget()
        })
    }

    /// Keeps a repeated row for the finish, under what identifies it and its turn.
    fn log(&mut self, family: usize, identity: &[u8], value: &[u8]) {
        self.logged += 1;
        let key = [identity, &self.logged.to_be_bytes()].concat();
        self.sorters[family].put(&key, value);
    }

    /// Add one relationship row, as `merge_keyed_edge` (keyed type) or `merge_edge`
    /// (keyless type: one relationship per source and target, props merged) would, one
    /// direction. Endpoints are nodes of this load or nodes already in the store
    /// (`db` is the store the loader was created on). A merge key (for a keyless type,
    /// a source and target pair) that may repeat must be declared `repeated` on every one of
    /// its rows, the first included; else `finish` refuses the load.
    pub fn edge(
        &mut self,
        db: &Database,
        rel: &str,
        (src_label, src_key): (&str, &str),
        (dst_label, dst_key): (&str, &str),
        props: &BTreeMap<String, Value>,
        repeated: bool,
    ) -> Result<(), BulkError> {
        let row = EdgeRow {
            src: src_key,
            dst: dst_key,
            props,
            repeated,
        };
        self.edges(db, rel, (src_label, dst_label), &[row])
    }

    /// [`Self::edge`] for many rows of one type and pair of labels. The first row, if any,
    /// whose end node does not exist is an error, and no row is added.
    pub fn edges(
        &mut self,
        db: &Database,
        rel: &str,
        (src_label, dst_label): (&str, &str),
        rows: &[EdgeRow],
    ) -> Result<(), BulkError> {
        let reader = self.reader();
        let batch = reader.edges(db, rel, (src_label, dst_label), rows);
        if let Some(row) = batch.missing.first().map(|&i| &rows[i]) {
            let (ids, _) = reader.resolve(db, src_label, &[row.src])?;
            let (label, key) = match ids[0] {
                None => (src_label, row.src),
                Some(_) => (dst_label, row.dst),
            };
            return Err(BulkError::MissingEndpoint {
                label: label.into(),
                key: key.into(),
            });
        }
        self.add_edges(batch).1
    }

    /// Adds the rows of a batch in order, like [`Self::add_nodes`]. Its `missing` rows are not
    /// among them.
    pub fn add_edges(&mut self, batch: EdgeBatch) -> (u64, Result<(), BulkError>) {
        let mut added = 0;
        self.temporal |= batch.temporal;
        self.stored_ends |= batch.stored_ends;
        let shared = Arc::clone(&self.shared);
        if let Some(et) = shared.catalog.edge_type(batch.rel) {
            for row in batch.rows {
                match self.guard(|load| load.add_edge(et, row)) {
                    Ok(()) => added += 1,
                    Err(e) => return (added, Err(e)),
                }
            }
        }
        (added, batch.failed.map_or(Ok(()), Err))
    }

    fn add_edge(&mut self, et: &EdgeType, e: ReadyEdge) -> Result<(), BulkError> {
        let keyless = et.merge_key_fields.is_empty();
        let identity = match keyless {
            true => Vec::new(),
            false => edge_identity((e.src, et.id, e.dst), &et.merge_key_fields, e.props),
        };
        if !e.repeated {
            let id = edge_id(&mut self.next_edge, keyless)?;
            if !keyless {
                self.sorters[MERGE_KEYS].put(&identity, &[]);
            }
            emit_edge(
                &mut self.sorters,
                et,
                (e.src, e.dst, id),
                (&e.row, &e.value),
            );
            return self.within_budget();
        }
        let id = if keyless {
            EdgeId::MERGED
        } else {
            let index = self.open_index()?;
            let key = [b"e", &*identity].concat();
            match index.get(&key)? {
                Some((id, _)) => EdgeId(id),
                None => {
                    let id = edge_id(&mut self.next_edge, false)?;
                    index.put(&key, id.0, true)?;
                    self.sorters[MERGE_KEYS].put(&identity, &[]);
                    id
                }
            }
        };
        let identity = edge_key(e.src, et.id, e.dst, id);
        self.log(REPEATED_EDGES, &identity, &encode_delta(e.props));
        self.within_budget()
    }

    /// Runs a merge reads at once: each needs buffers.
    fn fan(&self) -> usize {
        (self.budget >> 21).clamp(16, 256)
    }

    /// Budget not taken now, for the buffers of a merge.
    fn room(&self) -> usize {
        self.budget.saturating_sub(self.held_bytes())
    }

    /// Writes the row buffers to disk before the budget asks for it, because the process is short
    /// of memory. Where a buffer ends changes nothing of what is loaded. An error ends the load.
    pub fn flush(&mut self) -> Result<(), BulkError> {
        self.guard(|load| load.within(0))
    }

    /// Writes the largest buffers to disk once the load is over its budget.
    fn within_budget(&mut self) -> Result<(), BulkError> {
        self.within(self.budget)
    }

    fn within(&mut self, most: usize) -> Result<(), BulkError> {
        while self.held_bytes() > most {
            let largest = self.sorters.iter().map(Sorter::bytes).max().unwrap_or(0);
            if largest == 0 {
                return Ok(());
            }
            self.spill(largest.div_ceil(2))?;
            let (fan, shared) = (self.fan(), Arc::clone(&self.shared));
            for family in 0..RUN_FAMILIES.len() {
                let room = self.room();
                let duplicate = |ty| duplicate_type(&shared.catalog, family, ty);
                self.sorters[family].compact(&shared.scratch, (fan, room), &duplicate)?;
            }
        }
        Ok(())
    }

    /// Writes every buffer of at least `least` bytes as a sorted run, side by side.
    fn spill(&mut self, least: usize) -> Result<(), BulkError> {
        let Shared {
            catalog, scratch, ..
        } = &*self.shared;
        injected(3)?;
        let due = self.sorters.iter_mut().filter(|s| s.bytes() >= least);
        side_by_side(due.map(|sorter| {
            move || {
                let family = sorter.family;
                sorter.spill(scratch, &|key| duplicate_key(catalog, family, key))
            }
        }))?;
        Ok(())
    }

    /// Write the remaining rows and merge the sorted runs. Publish the result with
    /// `Database::publish_bulk`.
    pub fn finish(mut self) -> Result<PreparedLoad, BulkError> {
        self.guard(Self::finish_runs)
    }

    fn finish_runs(&mut self) -> Result<PreparedLoad, BulkError> {
        // No key is looked up any more.
        *lock(&self.shared.index) = None;
        self.shared.ids.clear();
        // Its share goes to replaying the logs.
        self.lookup_bytes = self.budget / 4;
        self.merge_repeated_nodes()?;
        self.merge_repeated_edges()?;
        self.lookup_bytes = 0;
        self.spill(1)?;
        let shared = Arc::clone(&self.shared);
        // A key that came twice got two ids: only this finds it.
        let duplicate = |ty| duplicate_type(&shared.catalog, MERGE_KEYS, ty);
        self.sorters[MERGE_KEYS].check(&shared.scratch, self.budget, &duplicate)?;
        let mut runs = Vec::with_capacity(INGESTED);
        for family in 0..INGESTED {
            let duplicate = |ty| duplicate_type(&shared.catalog, family, ty);
            runs.push(self.sorters[family].settle(&shared.scratch, self.budget, &duplicate)?);
        }
        let labels: Vec<_> = shared
            .labels
            .iter()
            .map(|(name, l)| (l.ty, l.first, self.next[name]))
            .collect();
        let mut delta = Delta {
            sources: std::mem::take(&mut self.sources),
            ..Delta::default()
        };
        delta.count(
            labels.iter().map(|&(ty, first, next)| (ty.0, next - first)),
            runs[OUT].types.iter().map(|(ty, n)| (*ty, *n)),
        );
        self.finished = true;
        Ok(PreparedLoad {
            labels,
            first_edge: self.first_edge,
            next_edge: self.next_edge,
            temporal: self.temporal,
            stored_ends: self.stored_ends,
            delta,
            runs,
            shared,
            published: false,
        })
    }

    /// Replays a log of repeated rows: `apply` folds a row into the state of its identity, and
    /// `emit` takes the state once its rows end.
    fn merge_log<S: Default>(
        &mut self,
        family: usize,
        mut apply: impl FnMut(&mut S, &[u8], &[u8]) -> Result<(), BulkError>,
        mut emit: impl FnMut(&mut Self, &[u8], S) -> Result<(), BulkError>,
    ) -> Result<(), BulkError> {
        let mut log = std::mem::take(&mut self.sorters[family]);
        log.family = family;
        let shared = Arc::clone(&self.shared);
        let mut open: Option<(Vec<u8>, S)> = None;
        log.replay(&shared.scratch, self.budget / 4, |key, value| {
            let identity = &key[..key.len() - 8];
            if open.as_ref().is_none_or(|(of, _)| of != identity) {
                if let Some((of, state)) = open.take() {
                    emit(self, &of, state)?;
                    self.within_budget()?;
                }
                open = Some((identity.to_vec(), S::default()));
            }
            let (_, state) = open.as_mut().expect("set above");
            apply(state, identity, value)
        })?;
        match open {
            Some((of, state)) => emit(self, &of, state),
            None => Ok(()),
        }
    }

    fn merge_repeated_nodes(&mut self) -> Result<(), BulkError> {
        #[derive(Default)]
        struct Node {
            key: String,
            row: Row,
            acl: Option<Vec<u8>>,
        }
        let shared = Arc::clone(&self.shared);
        let bad = || StoreError::Corrupt("a repeated node's log entry".into());
        let of = |identity: &[u8]| -> Result<(NodeId, &NodeType), BulkError> {
            let id = crate::graph::node_id_value(identity)?;
            let ty = shared.catalog.node_types.iter();
            Ok((
                id,
                ty.into_iter()
                    .find(|t| t.id == id.type_id())
                    .ok_or_else(bad)?,
            ))
        };
        self.merge_log(
            REPEATED_NODES,
            |node: &mut Node, identity, mut value| {
                let key = brainwire_core::keys::get_bytes(&mut value).map_err(|_| bad())?;
                node.key = String::from_utf8(key).map_err(|_| bad())?;
                let (len, rest) = value.split_first_chunk::<4>().ok_or_else(bad)?;
                let len = u32::from_be_bytes(*len) as usize;
                let (acl, delta) = rest
                    .split_at_checked(len.saturating_sub(1))
                    .ok_or_else(bad)?;
                // A row without one leaves the ACL of the rows before it, as `merge_node` does.
                if len > 0 {
                    node.acl = Some(acl.to_vec());
                }
                node.row.schema_version = shared.catalog.version;
                let delta = decode_row(delta).map_err(StoreError::from)?.extra;
                apply_props(&mut node.row, &of(identity)?.1.columns, &delta);
                Ok(())
            },
            |load, identity, node| {
                let (id, ty) = of(identity)?;
                let row = (&node.row, &*encode_node(&node.key, &node.row));
                let pk = pk_key(&node.key, ty.id);
                emit_node(&mut load.sorters, ty, (id, &pk), row, node.acl.as_deref());
                Ok(())
            },
        )
    }

    fn merge_repeated_edges(&mut self) -> Result<(), BulkError> {
        let shared = Arc::clone(&self.shared);
        let of = |identity: &[u8]| -> Result<_, BulkError> {
            let (src, ty, dst, id) = crate::graph::decode_edge_key(identity)?;
            let et = shared.catalog.edge_types.iter().find(|et| et.id == ty);
            let et =
                et.ok_or_else(|| StoreError::Corrupt("a repeated row's relationship type".into()))?;
            Ok((et, (src, dst, id)))
        };
        self.merge_log(
            REPEATED_EDGES,
            |row: &mut Row, identity, delta| {
                row.schema_version = shared.catalog.version;
                let delta = decode_row(delta).map_err(StoreError::from)?.extra;
                apply_props(row, &of(identity)?.0.columns, &delta);
                Ok(())
            },
            |load, identity, row| {
                let (et, edge) = of(identity)?;
                emit_edge(&mut load.sorters, et, edge, (&row, &encode_row(&row)));
                Ok(())
            },
        )
    }
}

fn emit_node(
    sorters: &mut [Sorter; RUN_FAMILIES.len()],
    ty: &NodeType,
    (id, pk): (NodeId, &[u8]),
    (row, value): (&Row, &[u8]),
    acl: Option<&[u8]>,
) {
    sorters[NODE].put(&node_key(id), value);
    sorters[PK].put(pk, &id.0.to_be_bytes());
    if let Some(acl) = acl {
        sorters[ACL].put(&node_key(id), acl);
    }
    for field in &ty.indexed {
        let prefix = index_field_prefix(ty.id, field);
        let open = ty.index_extended(field);
        for k in index_keys(&prefix, row, ty, field, id, open) {
            sorters[IDX].put(&k, &[]);
        }
    }
    for (k, code) in crate::vector::entries(ty, id, row) {
        sorters[VECTOR_IDX].put(&k, &code);
    }
}

fn emit_edge(
    sorters: &mut [Sorter; RUN_FAMILIES.len()],
    et: &EdgeType,
    (src, dst, id): (NodeId, NodeId, EdgeId),
    (row, value): (&Row, &[u8]),
) {
    let edge = edge_key(src, et.id, dst, id);
    sorters[OUT].put(&edge, value);
    crate::relationship_index::bulk_entries(et, &edge, row, |key, value| {
        sorters[RELATIONSHIP_IDX].put(key, value)
    });
    sorters[IN].put(&edge_key(dst, et.id, src, id), &[]);
}

impl Drop for BulkLoader {
    fn drop(&mut self) {
        if !self.finished {
            self.shared.watch.disarm();
            *lock(&self.shared.index) = None;
            let _ = remove_scratch(&self.shared.scratch.dir);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig, COLUMN_FAMILIES};
    use crate::graph::{
        check_invariants, detach_delete, find_typed_entity_id, merge_edge, merge_keyed_edge,
        merge_node, set_node_acl,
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
            // A repeated key: the last row wins, its ACL stays and its index entries move.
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
                if let Some(a) = a {
                    set_node_acl(&mut txn, id, a).unwrap();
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
        STOP_AFTER_INGESTS.with(|s| s.set(INGESTED));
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
        for (budget, early) in [(DEFAULT_BUDGET, false), (DEFAULT_BUDGET, true), (1, false)] {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (_ra, txn_db, catalog) = open(a.path());
            load_by_transactions(&txn_db, &catalog);
            let (_rb, mut bulk_db, catalog) = open(b.path());
            let before = bulk_db.commit_sequence().unwrap();
            // A tiny budget spills runs of a few rows: overlapping runs in one ingest.
            let mut load = bulk_loader(&bulk_db, &catalog, budget.max(4096));
            feed(&bulk_db, &mut load);
            // Short of memory, the server writes the buffers before the budget asks.
            if early {
                load.flush().unwrap();
                assert!(load.scratch_bytes() > 0);
            }
            let prepared = load.finish().unwrap();
            assert_eq!(bulk_db.publish_bulk(prepared).unwrap(), before + 1);
            assert_eq!(bulk_db.commit_sequence(), Some(before + 1));
            let (expected, actual) = (content(&txn_db), content(&bulk_db));
            for name in COLUMN_FAMILIES {
                assert_eq!(
                    expected[name], actual[name],
                    "family {name}, budget {budget}, early {early}"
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
        let (expected, mut actual) = (sst_properties(a.path()), sst_properties(b.path()));
        // A label with one ACL has a file of its own, too small for a block to shrink.
        actual.retain(|(_, compression)| !compression.starts_with("BuiltinV2;;"));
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

    /// 20,000 City rows with 36-byte keys: 2.5 MB of rows.
    fn many_cities(load: &mut BulkLoader) {
        for i in 0..20_000 {
            let key = format!("{i:036}");
            load.node("City", &key, &props(&[("title", s("x"))]), None, false)
                .unwrap();
        }
    }

    /// Runs in memory never pass the budget, whatever the rows; and no budget is too small.
    #[test]
    fn a_load_many_times_its_budget_stays_inside_it() {
        for (budget, rels) in [(100_000, &["LIVES_IN"][..]), (100_000, &[]), (8 << 20, &[])] {
            let dir = tempfile::tempdir().unwrap();
            let (_res, mut db, catalog) = open(dir.path());
            let mut load = db.bulk_loader(&catalog, &["City"], rels, budget).unwrap();
            many_cities(&mut load);
            assert!(load.held_bytes() <= budget, "{} bytes", load.held_bytes());
            assert_eq!(load.scratch_bytes() > 0, budget < 1 << 20);
            db.publish_bulk(load.finish().unwrap()).unwrap();
            assert_eq!(db.stats().unwrap().nodes, 20_000);
            check_invariants(&db).unwrap();
        }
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
            assert!(db.needs_reopen());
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
                    if let Some(acl) = acl {
                        set_node_acl(&mut txn, id, acl).unwrap();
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

    /// A budget that makes every few dozen rows a run.
    const TINY: usize = 16 << 10;
    const PEOPLE: i64 = 1200;

    /// Person `i`, its second row (for one in seven) and its three relationships.
    fn person(i: i64) -> (String, Props) {
        let row = props(&[
            ("name", s(&format!("n{}", i % 50))),
            ("age", Value::Int(i)),
            ("score", Value::Null),
            ("active", Value::Bool(i % 2 == 0)),
            ("tags", Value::Null),
        ]);
        (format!("p{:04}", i * 7919 % PEOPLE), row)
    }

    /// Rows with only some of the properties: what they leave out must survive the merge.
    fn change(i: i64) -> Props {
        props(&[("age", Value::Null), ("nick", s(&format!("k{i}")))])
    }

    fn city(i: i64) -> String {
        format!("c{:03}", i * 31 % 200)
    }

    fn many_by_transactions(db: &Database, catalog: &Catalog) {
        let mut txn = db.begin();
        for i in 0..200 {
            merge_node(&mut txn, catalog, "City", &city(i), &Props::new()).unwrap();
        }
        let mut ids = HashMap::new();
        for i in 0..PEOPLE {
            let (key, row) = person(i);
            let id = merge_node(&mut txn, catalog, "Person", &key, &row).unwrap();
            if i % 3 == 0 {
                set_node_acl(&mut txn, id, &acl("a")).unwrap();
            }
            ids.insert(key, id);
        }
        for i in (0..PEOPLE).step_by(7) {
            merge_node(&mut txn, catalog, "Person", &person(i).0, &change(i)).unwrap();
        }
        let ty = catalog.node_type("City").unwrap().id;
        for i in 0..3 * PEOPLE {
            let dst = find_typed_entity_id(&txn, &city(i), ty).unwrap().unwrap();
            let (src, row) = (ids[&person(i % PEOPLE).0], keyed(i));
            merge_keyed_edge::<GraphError>(
                &mut txn,
                catalog,
                src,
                "LIVES_IN",
                dst,
                false,
                &row,
                |_| Ok(()),
            )
            .unwrap();
            let row = props(&[("since", Value::Int(i))]);
            merge_edge(&mut txn, catalog, src, "VISITED", dst, &row).unwrap();
        }
        txn.commit().unwrap();
    }

    /// One in five keys comes twice, one pass later.
    fn keyed(i: i64) -> Props {
        let key = if i >= PEOPLE && i % 5 == 0 {
            i - PEOPLE
        } else {
            i
        };
        edge_props(&format!("e{key}"), &Value::Int(i))
    }

    /// The same rows as `many_by_transactions`; relationships come from several threads if told.
    fn feed_many(db: &Database, load: &mut BulkLoader, threads: i64) {
        for i in 0..200 {
            load.node("City", &city(i), &Props::new(), None, false)
                .unwrap();
        }
        for i in 0..PEOPLE {
            let ((key, row), who) = (person(i), acl("a"));
            let who = (i % 3 == 0).then_some(&who);
            load.node("Person", &key, &row, who, i % 7 == 0).unwrap();
        }
        for i in (0..PEOPLE).step_by(7) {
            let key = person(i).0;
            load.node("Person", &key, &change(i), None, true).unwrap();
        }
        let (reader, load) = (load.reader(), Mutex::new(load));
        std::thread::scope(|s| {
            for thread in 0..threads {
                let (reader, load) = (reader.clone(), &load);
                s.spawn(move || {
                    for from in (thread * 100..3 * PEOPLE).step_by(100 * threads as usize) {
                        let row = |i: i64| (person(i % PEOPLE).0, city(i), i);
                        let ends: Vec<_> = (from..from + 100).map(row).collect();
                        for rel in ["LIVES_IN", "VISITED"] {
                            let keyed = rel == "LIVES_IN";
                            let row = |i| match keyed {
                                true => self::keyed(i),
                                false => props(&[("since", Value::Int(i))]),
                            };
                            let rows: Vec<Props> = ends.iter().map(|e| row(e.2)).collect();
                            let rows: Vec<_> = ends
                                .iter()
                                .zip(&rows)
                                .map(|((src, dst, i), props)| EdgeRow {
                                    src,
                                    dst,
                                    props,
                                    // The same pair may come from different passes.
                                    repeated: !keyed || i % 5 == 0,
                                })
                                .collect();
                            let batch = reader.edges(db, rel, ("Person", "City"), &rows);
                            assert!(batch.missing.is_empty());
                            let (added, result) = load.lock().unwrap().add_edges(batch);
                            result.unwrap();
                            assert_eq!(added, 100);
                        }
                    }
                });
            }
        });
    }

    fn many_loader(db: &Database, catalog: &Catalog, budget: usize) -> BulkLoader {
        let rels = ["LIVES_IN", "VISITED"];
        db.bulk_loader(catalog, &["Person", "City"], &rels, budget)
            .unwrap()
    }

    /// Hundreds of runs, merged in tiers and in parts, and logs of repeated rows on disk.
    #[test]
    fn hundreds_of_runs_store_what_the_transactions_store() {
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (_ra, txn_db, catalog) = open(a.path());
        many_by_transactions(&txn_db, &catalog);
        let (_rb, mut db, catalog) = open(b.path());
        let mut load = many_loader(&db, &catalog, TINY);
        feed_many(&db, &mut load, 1);
        assert!(load.held_bytes() <= TINY);
        assert!(load.scratch_bytes() > 10 * TINY as u64);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        let (expected, actual) = (content(&txn_db), content(&db));
        for name in COLUMN_FAMILIES {
            assert!(expected[name] == actual[name], "family {name} differs");
        }
        check_invariants(&db).unwrap();
        assert!(!b.path().join(SCRATCH_DIR).exists());
    }

    #[test]
    fn several_threads_can_feed_one_load() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut load = many_loader(&db, &catalog, TINY);
        feed_many(&db, &mut load, 4);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        check_invariants(&db).unwrap();
        let counts = db.begin().counts().unwrap().unwrap();
        assert_eq!(counts.total_nodes(), 200 + PEOPLE as u64);
        let rel = |name: &str| counts.edges[&catalog.edge_type(name).unwrap().id];
        // The second and third pass each repeat a fifth of the pass before or two before.
        let keys: HashSet<_> = (0..3 * PEOPLE)
            .map(|i| {
                (
                    person(i % PEOPLE).0,
                    city(i),
                    format!("{:?}", keyed(i)["edge_key"]),
                )
            })
            .collect();
        assert_eq!(rel("LIVES_IN"), keys.len() as u64);
        let pairs: HashSet<_> = keys.iter().map(|(src, dst, _)| (src, dst)).collect();
        assert_eq!(rel("VISITED"), pairs.len() as u64);
    }

    /// The counts and source sets a publish leaves are the ones a recount finds.
    #[test]
    fn exact_counts_stay_exact_without_a_recount() {
        let dir = tempfile::tempdir().unwrap();
        let (res, mut db, catalog) = open(dir.path());
        assert!(db.counts_tracked());
        let mut load = many_loader(&db, &catalog, TINY);
        feed_many(&db, &mut load, 1);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        assert!(db.counts_tracked());
        let kept = crate::counts::load(&db.db, db.commit_sequence()).unwrap();
        assert!(kept.is_some());
        let meta = db.cf("meta").unwrap();
        db.db.delete_cf(&meta, crate::counts::MARKER).unwrap();
        drop(meta);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert!(db.rebuild_counts().unwrap());
        assert_eq!(
            crate::counts::load(&db.db, db.commit_sequence()).unwrap(),
            kept
        );
    }

    /// A key given twice undeclared is refused wherever its two rows end up.
    #[test]
    fn a_node_key_given_twice_is_refused_in_one_run_and_across_runs() {
        for (budget, rels) in [
            (DEFAULT_BUDGET, &[][..]),
            (TINY, &[]),
            (TINY, &["LIVES_IN"]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (_res, db, catalog) = open(dir.path());
            let mut load = db.bulk_loader(&catalog, &["City"], rels, budget).unwrap();
            let mut give = |i: i64| load.node("City", &format!("k{i}"), &Props::new(), None, false);
            for i in 0..2000 {
                give(i).unwrap();
            }
            // The error may come now or with a merge, but the load never publishes.
            let result = give(3).and_then(|()| load.finish().map(|_| ()));
            let Err(BulkError::Refused(why)) = result else {
                panic!("{result:?}")
            };
            assert!(why.contains("City") && why.contains("repeat"), "{why}");
        }
        // Undeclared first, declared later.
        let dir = tempfile::tempdir().unwrap();
        let (_res, db, catalog) = open(dir.path());
        let mut load = db.bulk_loader(&catalog, &["City"], &[], TINY).unwrap();
        load.node("City", "k", &Props::new(), None, false).unwrap();
        let again = load.node("City", "k", &Props::new(), None, true);
        assert!(again.is_err() || load.finish().is_err());
    }

    /// A failure while rows go to disk ends the load: no later call may publish without them.
    #[test]
    fn a_failed_spill_or_merge_ends_the_load_and_leaves_the_store_alone() {
        for point in [3, 4] {
            let dir = tempfile::tempdir().unwrap();
            let (_res, mut db, catalog) = open(dir.path());
            let before = raw(&db);
            let mut load = db.bulk_loader(&catalog, &["City"], &[], TINY).unwrap();
            FAIL_AT.with(|f| f.set(point));
            let mut failures = 0;
            for i in 0..20_000 {
                let key = format!("k{}", i * 7919 % 20_000);
                failures += u32::from(load.node("City", &key, &Props::new(), None, false).is_err());
            }
            assert!(failures > 1, "point {point}: {failures}");
            assert!(matches!(load.finish(), Err(BulkError::Refused(_))));
            assert!(raw(&db) == before && !dir.path().join(SCRATCH_DIR).exists());
            let mut load = many_loader(&db, &catalog, TINY);
            feed_many(&db, &mut load, 1);
            db.publish_bulk(load.finish().unwrap()).unwrap();
        }
    }

    /// A panic loses rows as an error does: what the merge had taken is gone.
    #[test]
    fn a_panic_while_merging_ends_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let before = raw(&db);
        let mut load = db.bulk_loader(&catalog, &["City"], &[], TINY).unwrap();
        FAIL_AT.with(|f| f.set(5));
        let mut panics = 0;
        for i in 0..20_000 {
            let key = format!("k{}", i * 7919 % 20_000);
            let row = std::panic::AssertUnwindSafe(|| {
                let _ = load.node("City", &key, &Props::new(), None, false);
            });
            panics += u32::from(std::panic::catch_unwind(row).is_err());
        }
        assert_eq!(panics, 1);
        let published = load.finish().and_then(|l| db.publish_bulk(l));
        assert!(matches!(published, Err(BulkError::Refused(_))));
        assert!(raw(&db) == before);
    }

    /// The store at the same path may be another one: the ids of the load mean nothing there.
    #[test]
    fn a_load_belongs_to_the_store_it_began_on() {
        let dir = tempfile::tempdir().unwrap();
        let (path, other) = (dir.path().join("a"), dir.path().join("b"));
        let one_edge = |db: &Database, catalog: &Catalog| {
            for (label, key) in [("Person", "p"), ("City", "c")] {
                let mut txn = db.begin();
                merge_node(&mut txn, catalog, label, key, &Props::new()).unwrap();
                txn.commit().unwrap();
            }
            let mut load = db
                .bulk_loader(catalog, &[], &["LIVES_IN"], 1 << 20)
                .unwrap();
            let p = edge_props("e1", &Value::Null);
            load.edge(db, "LIVES_IN", ("Person", "p"), ("City", "c"), &p, false)
                .unwrap();
            load
        };
        let (_res, db, catalog) = open(&path);
        let mut load = one_edge(&db, &catalog);
        drop(db);
        std::fs::rename(&path, &other).unwrap();
        let (_res, mut db, _) = open(&path);
        let p = edge_props("e1", &Value::Null);
        let ends = (("Person", "p"), ("City", "c"));
        let row = load.edge(&db, "LIVES_IN", ends.0, ends.1, &p, true);
        assert!(matches!(row, Err(BulkError::Refused(_))), "{row:?}");
        assert!(load.finish().is_err());
        // A load that was ready before the other store took the place.
        let (_res, old, _) = open(&other);
        let load = one_edge(&old, &catalog);
        let published = db.publish_bulk(load.finish().unwrap());
        assert!(matches!(published, Err(BulkError::Refused(why)) if why.contains("replaced")));
        check_invariants(&db).unwrap();
    }

    /// Ids come in leased blocks, so a keyed MERGE may move no counter: the watch sees it.
    #[test]
    fn a_keyed_merge_during_a_load_makes_the_publish_refuse() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let mut txn = db.begin();
        let mut node = |label, key| merge_node(&mut txn, &catalog, label, key, &Props::new());
        let (p, c, gone) = (
            node("Person", "p").unwrap(),
            node("City", "c").unwrap(),
            node("City", "gone").unwrap(),
        );
        txn.commit().unwrap();
        let merge = |db: &Database, dst| {
            let mut txn = db.begin();
            let props = edge_props("k", &Value::Null);
            merge_keyed_edge::<GraphError>(
                &mut txn,
                &catalog,
                p,
                "LIVES_IN",
                dst,
                false,
                &props,
                |_| Ok(()),
            )
            .unwrap();
            txn.commit().unwrap();
        };
        // Leases the block, and leaves the type empty again.
        merge(&db, gone);
        let mut txn = db.begin();
        detach_delete(&mut txn, gone).unwrap();
        txn.commit().unwrap();

        let mut load = db
            .bulk_loader(&catalog, &[], &["LIVES_IN"], 1 << 20)
            .unwrap();
        let props = edge_props("k", &Value::Null);
        load.edge(
            &db,
            "LIVES_IN",
            ("Person", "p"),
            ("City", "c"),
            &props,
            false,
        )
        .unwrap();
        merge(&db, c);
        let published = db.publish_bulk(load.finish().unwrap());
        assert!(
            matches!(published, Err(BulkError::Refused(_))),
            "{published:?}"
        );
        // One relationship: the key can still be merged.
        merge(&db, c);
        assert_eq!(db.stats().unwrap().edges, 1);
    }

    /// One key, two rows, every way to flag them: merged into one, or refused. Never two.
    #[test]
    fn a_key_sent_twice_is_merged_or_refused_whatever_its_flags() {
        for (kind, first, second, far) in ["node", "pair", "key"]
            .into_iter()
            .flat_map(|kind| (0..8).map(move |b| (kind, b & 1 > 0, b & 2 > 0, b & 4 > 0)))
        {
            let dir = tempfile::tempdir().unwrap();
            let (_res, mut db, catalog) = open(dir.path());
            let what = format!("{kind} {first} {second} far={far}");
            let rel = if kind == "pair" {
                "VISITED"
            } else {
                "LIVES_IN"
            };
            let mut load = db
                .bulk_loader(&catalog, &["Person", "City", "Tag"], &[rel], TINY)
                .unwrap();
            for i in 0..400 {
                let key = i.to_string();
                load.node("Person", &key, &Props::new(), None, false)
                    .unwrap();
            }
            load.node("City", "c", &Props::new(), None, false).unwrap();
            let mut send = |i: usize, repeated| {
                let key = format!("k{i}");
                if kind == "node" {
                    return load.node("Tag", &key, &Props::new(), None, repeated);
                }
                let ends = (("Person", &*i.to_string()), ("City", "c"));
                let p = edge_props(&key, &Value::Null);
                load.edge(&db, rel, ends.0, ends.1, &p, repeated)
            };
            let mut sent = send(7, first);
            // Far apart, the two are in different runs.
            for i in (8..if far { 400 } else { 9 }).rev() {
                sent = sent.and_then(|()| send(i, false));
            }
            sent = sent.and_then(|()| send(7, second));
            let published = sent
                .and_then(|()| load.finish())
                .and_then(|l| db.publish_bulk(l));
            // The first row of a node's key speaks for the ones after it.
            let merges = first && (second || kind == "node");
            match published {
                Ok(_) => assert!(merges, "{what}"),
                Err(BulkError::Refused(why)) => {
                    assert!(!merges, "{what}: {why}");
                    let known = ["twice without repeated=true", "repeats undeclared"];
                    assert!(known.iter().any(|k| why.contains(k)), "{what}: {why}");
                }
                Err(e) => panic!("{what}: {e}"),
            }
            check_invariants(&db).unwrap();
        }
    }

    /// Run by the test below in a process of its own, which may open few files.
    #[test]
    fn a_load_with_few_files_to_open() {
        let Ok(dir) = std::env::var("BULK_FEW_FILES") else {
            return;
        };
        let (_res, mut db, catalog) = open(Path::new(&dir));
        // Keys in order, then scattered; nodes, then what is logged as repeated.
        for (label, step, repeated) in [("City", 1, false), ("Tag", 7919, true)] {
            let mut load = db.bulk_loader(&catalog, &[label], &[], TINY).unwrap();
            for i in 0..30_000 {
                let key = format!("k{:06}", i * step % 30_000);
                load.node(label, &key, &Props::new(), Some(&acl("a")), repeated)
                    .unwrap();
            }
            db.publish_bulk(load.finish().unwrap()).unwrap();
        }
        assert_eq!(db.stats().unwrap().nodes, 60_000);
        println!("loaded with few files");
    }

    #[test]
    #[cfg(unix)]
    fn the_files_open_at_once_do_not_grow_with_the_load() {
        let dir = tempfile::tempdir().unwrap();
        let run =
            "ulimit -n 256 && exec \"$0\" --exact bulk::tests::a_load_with_few_files_to_open \
                   --nocapture";
        let out = std::process::Command::new("sh")
            .args(["-c", run])
            .arg(std::env::current_exe().unwrap())
            .env("BULK_FEW_FILES", dir.path())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
        assert!(said.contains("loaded with few files"), "{said}");
    }

    #[test]
    fn a_volume_without_room_ends_the_load_before_it_is_full() {
        let dir = tempfile::tempdir().unwrap();
        let (_res, mut db, catalog) = open(dir.path());
        let before = raw(&db);
        db.disk_reserve = 1 << 62;
        let mut load = db.bulk_loader(&catalog, &["City"], &[], TINY).unwrap();
        let failed = (0..20_000)
            .find_map(|i| {
                let key = format!("k{i}");
                load.node("City", &key, &Props::new(), None, false).err()
            })
            .unwrap();
        assert!(matches!(
            failed,
            BulkError::Store(StoreError::DiskFull { .. })
        ));
        assert!(!dir.path().join(SCRATCH_DIR).exists());
        assert!(load.finish().is_err());
        assert!(raw(&db) == before && !dir.path().join(SCRATCH_DIR).exists());
    }

    /// Run by the test below in a process of its own, which it kills at the point given.
    #[test]
    fn a_load_to_be_killed() {
        let Ok(told) = std::env::var("BULK_KILL") else {
            return;
        };
        let (point, dir) = told.split_once(' ').unwrap();
        let point: usize = point.parse().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let mut db = Database::open(Path::new(dir), &res).unwrap();
        let catalog = db.catalog().unwrap().unwrap();
        HANG.with(|h| h.set(true));
        match point {
            0..10 => FAIL_AT.with(|f| f.set(point as u8)),
            _ => STOP_AFTER_INGESTS.with(|s| s.set(point - 10)),
        }
        let mut load = many_loader(&db, &catalog, TINY);
        feed_many(&db, &mut load, 1);
        db.publish_bulk(load.finish().unwrap()).unwrap();
        unreachable!("point {point} was never reached");
    }

    #[test]
    fn a_process_killed_at_any_step_leaves_the_store_as_it_was() {
        use std::io::BufRead;
        // A run, a merge, the pending record, one ingested family, all of them, the end.
        for point in [3, 4, 1, 11, 16, 2] {
            let dir = tempfile::tempdir().unwrap();
            let (res, db, catalog) = open(dir.path());
            let before = raw(&db);
            drop(db);
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "bulk::tests::a_load_to_be_killed", "--nocapture"])
                .env("BULK_KILL", format!("{point} {}", dir.path().display()))
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let mut said = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
            let reached = said.any(|line| line.unwrap().contains("ready to die"));
            child.kill().unwrap();
            child.wait().unwrap();
            assert!(reached, "point {point}");
            assert!(dir.path().join(SCRATCH_DIR).exists());
            let mut db = Database::open(dir.path(), &res).unwrap();
            assert!(!dir.path().join(SCRATCH_DIR).exists());
            check_invariants(&db).unwrap();
            // At point 2 the commit had landed.
            if point == 2 {
                assert_eq!(db.stats().unwrap().nodes, 200 + PEOPLE as u64);
                continue;
            }
            assert!(raw(&db) == before, "point {point}");
            let mut load = many_loader(&db, &catalog, TINY);
            feed_many(&db, &mut load, 1);
            db.publish_bulk(load.finish().unwrap()).unwrap();
            check_invariants(&db).unwrap();
        }
    }

    /// Only the deletion of a node that a loaded relationship uses stops the publish.
    #[test]
    fn deleting_stored_nodes_during_a_load_matters_only_to_its_relationships() {
        let deletions: [(&str, std::ops::Range<i64>, bool); 5] = [
            ("Person", 0..1, true),
            ("City", 0..1, true),
            ("Person", 1..3, false),
            ("Tag", 0..90, false),
            // More than the watch remembers: any of them may be an end node.
            ("Person", 1..90, true),
        ];
        for (label, gone, refused) in deletions {
            let dir = tempfile::tempdir().unwrap();
            let (_res, mut db, catalog) = open(dir.path());
            let mut txn = db.begin();
            for i in 0..90 {
                for label in ["Person", "City", "Tag"] {
                    merge_node(&mut txn, &catalog, label, &format!("k{i}"), &Props::new()).unwrap();
                }
            }
            txn.commit().unwrap();
            let mut load = db
                .bulk_loader(&catalog, &[], &["VISITED"], DEFAULT_BUDGET)
                .unwrap();
            let ends = (("Person", "k0"), ("City", "k0"));
            load.edge(&db, "VISITED", ends.0, ends.1, &Props::new(), false)
                .unwrap();
            let ty = catalog.node_type(label).unwrap().id;
            let mut txn = db.begin();
            for i in gone.clone() {
                let id = find_typed_entity_id(&txn, &format!("k{i}"), ty).unwrap();
                detach_delete(&mut txn, id.unwrap()).unwrap();
            }
            txn.commit().unwrap();
            let result = db.publish_bulk(load.finish().unwrap());
            assert_eq!(result.is_err(), refused, "{label} {gone:?}: {result:?}");
            check_invariants(&db).unwrap();
        }
    }
}
