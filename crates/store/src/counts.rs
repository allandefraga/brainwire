//! Exact node counts per label and relationship counts per type, kept on commit.
//!
//! Every commit that adds or removes a node or an outgoing adjacency key writes the
//! new absolute count of each touched label or type in the same batch, together with
//! a marker holding its commit sequence. A reader trusts the counts of its snapshot
//! only when that marker equals the snapshot's commit sequence; otherwise (a store
//! written by an older release, a bulk publish, a rebuild in progress) it falls back
//! to scanning. `Database::rebuild_counts` recounts once from a snapshot, folding in
//! the commits that land while it scans.
//!
//! Beside the counts, the same lifecycle keeps, per label, every distinct set of source
//! tables a node ACL of that label ever named (a superset: deletes do not shrink it).
//! A reader whose table scope blocks every one of those sets cannot see any node of the
//! label, so its scan is skipped instead of checking each node.
use std::collections::{BTreeMap, BTreeSet};

use brainwire_core::ids::{EdgeTypeId, NodeId, TypeId};

use crate::db::{Database, StoreError};
use crate::txn::Cf;

/// Reserved metadata: only the committer writes keys under it.
pub(crate) const PREFIX: &[u8] = b"counts/";
/// Commit sequence the stored counts are exact at.
pub(crate) const MARKER: &[u8] = b"counts/marker";
const NODE: &[u8] = b"counts/n/";
const NODE_END: &[u8] = b"counts/n0";
const EDGE: &[u8] = b"counts/e/";
const EDGE_END: &[u8] = b"counts/e0";
const SOURCES: &[u8] = b"counts/s/";
const SOURCES_END: &[u8] = b"counts/s0";
/// Distinct source-table sets kept per label; past it the label is never pruned.
const MAX_SOURCE_SETS: usize = 64;
const NODE_KEY_BYTES: usize = 8;
const EDGE_KEY_BYTES: usize = 26;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum Counted {
    Node(u16),
    Edge(u16),
}

impl Counted {
    fn key(self) -> Vec<u8> {
        let (prefix, ty) = match self {
            Counted::Node(ty) => (NODE, ty),
            Counted::Edge(ty) => (EDGE, ty),
        };
        let mut key = prefix.to_vec();
        key.extend_from_slice(&ty.to_be_bytes());
        key
    }

    /// The counted thing a staged key of `cf` adds or removes, if any.
    pub(crate) fn of(cf: Cf, key: &[u8]) -> Option<Counted> {
        match cf {
            Cf::Node if key.len() == NODE_KEY_BYTES => {
                let id = u64::from_be_bytes(key.try_into().ok()?);
                Some(Counted::Node(NodeId(id).type_id().0))
            }
            Cf::Out if key.len() == EDGE_KEY_BYTES => Some(Counted::Edge(u16::from_be_bytes(
                key[8..10].try_into().ok()?,
            ))),
            _ => None,
        }
    }
}

/// The label and source-table set of a stored node ACL (`acl` family key and value).
pub(crate) fn acl_sources(key: &[u8], value: &[u8]) -> Option<(u16, Vec<String>)> {
    let id = u64::from_be_bytes(key.try_into().ok()?);
    let acl = crate::graph::decode_node_acl(value).ok()?;
    let mut set = acl.sources;
    set.sort();
    set.dedup();
    Some((NodeId(id).type_id().0, set))
}

/// Source-table sets one label's node ACLs name; `None` past `MAX_SOURCE_SETS`.
pub(crate) type SourceSets = Option<BTreeSet<Vec<String>>>;

/// Count and source-set changes of one commit.
#[derive(Debug, Default)]
pub(crate) struct Delta {
    pub counts: BTreeMap<Counted, i64>,
    /// Source sets of node ACLs the commit writes, by label.
    pub sources: BTreeMap<u16, BTreeSet<Vec<String>>>,
}

impl Delta {
    /// Adds nodes per label and relationships per type.
    pub(crate) fn count(
        &mut self,
        nodes: impl Iterator<Item = (u16, u64)>,
        edges: impl Iterator<Item = (u16, u64)>,
    ) {
        let nodes = nodes.map(|(ty, n)| (Counted::Node(ty), n));
        for (counted, n) in nodes.chain(edges.map(|(ty, n)| (Counted::Edge(ty), n))) {
            if n > 0 {
                *self.counts.entry(counted).or_default() += n as i64;
            }
        }
    }

    fn merge(&mut self, other: &Delta) {
        for (counted, change) in &other.counts {
            *self.counts.entry(*counted).or_default() += change;
        }
        for (ty, sets) in &other.sources {
            self.sources
                .entry(*ty)
                .or_default()
                .extend(sets.iter().cloned());
        }
    }
}

/// Exact counts and source sets of the latest state.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Stats {
    pub counts: BTreeMap<Counted, u64>,
    pub sources: BTreeMap<u16, SourceSets>,
}

/// Adds `sets` to `known`; returns whether it changed.
fn widen(known: &mut SourceSets, sets: &BTreeSet<Vec<String>>) -> bool {
    let Some(present) = known else { return false };
    let before = present.len();
    present.extend(sets.iter().cloned());
    if present.len() > MAX_SOURCE_SETS {
        *known = None;
        return true;
    }
    present.len() != before
}

fn sources_key(ty: u16) -> Vec<u8> {
    let mut key = SOURCES.to_vec();
    key.extend_from_slice(&ty.to_be_bytes());
    key
}

fn encode_sources(sets: &SourceSets) -> Vec<u8> {
    serde_json::to_vec(sets).expect("source sets serialize")
}

/// What the committer knows about the counts.
#[derive(Debug, Default)]
pub(crate) enum State {
    /// Unknown (old store, bulk publish): commits do not maintain them.
    #[default]
    Invalid,
    /// A recount is scanning a snapshot; commits after it accumulate here.
    Building(Delta),
    /// Exact as of the last assigned commit.
    Valid(Stats),
}

impl State {
    pub(crate) fn tracked(&self) -> bool {
        !matches!(self, State::Invalid)
    }

    /// Folds one commit's `delta` in; while valid, stages the new absolute counts and
    /// the marker for `seq` into the commit's batch.
    pub(crate) fn apply(
        &mut self,
        delta: &Delta,
        batch: &mut rocksdb::WriteBatch,
        meta: &impl rocksdb::AsColumnFamilyRef,
        seq: u64,
    ) {
        match self {
            State::Invalid => {}
            State::Building(pending) => pending.merge(delta),
            State::Valid(stats) => {
                for (ty, sets) in &delta.sources {
                    let known = stats
                        .sources
                        .entry(*ty)
                        .or_insert_with(|| Some(BTreeSet::new()));
                    if widen(known, sets) {
                        batch.put_cf(meta, sources_key(*ty), encode_sources(known));
                    }
                }
                for (counted, change) in &delta.counts {
                    let total = stats.counts.entry(*counted).or_default();
                    let Some(next) = total.checked_add_signed(*change) else {
                        // A count below zero means it was never exact: recount.
                        *self = State::Invalid;
                        return;
                    };
                    *total = next;
                    batch.put_cf(meta, counted.key(), next.to_be_bytes());
                }
                batch.put_cf(meta, MARKER, seq.to_be_bytes());
            }
        }
    }
}

/// Exact counts of one snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counts {
    pub nodes: BTreeMap<TypeId, u64>,
    pub edges: BTreeMap<EdgeTypeId, u64>,
}

impl Counts {
    pub fn total_nodes(&self) -> u64 {
        self.nodes.values().sum()
    }

    pub fn total_edges(&self) -> u64 {
        self.edges.values().sum()
    }
}

fn decode_sources(key: &[u8], value: &[u8]) -> Result<(u16, SourceSets), StoreError> {
    let corrupt = || StoreError::Corrupt("source set entry".into());
    let ty = u16::from_be_bytes(key[key.len() - 2..].try_into().map_err(|_| corrupt())?);
    Ok((ty, serde_json::from_slice(value).map_err(|_| corrupt())?))
}

fn decode(key: &[u8], value: &[u8]) -> Result<(Counted, u64), StoreError> {
    let corrupt = || StoreError::Corrupt("count entry".into());
    let ty = u16::from_be_bytes(key[key.len() - 2..].try_into().map_err(|_| corrupt())?);
    let n = u64::from_be_bytes(value.try_into().map_err(|_| corrupt())?);
    if key.starts_with(NODE) {
        Ok((Counted::Node(ty), n))
    } else {
        Ok((Counted::Edge(ty), n))
    }
}

/// Counts stored in `db` as of its latest state, when exact at `sequence`.
pub(crate) fn load(db: &rocksdb::DB, sequence: Option<u64>) -> Result<Option<Stats>, StoreError> {
    let meta = db
        .cf_handle("meta")
        .ok_or(StoreError::MissingColumnFamily("meta"))?;
    let Some(marker) = db.get_cf(&meta, MARKER)? else {
        let empty = ["node", "out"].into_iter().all(|family| {
            db.cf_handle(family).is_some_and(|cf| {
                let mut it = db.raw_iterator_cf(&cf);
                it.seek_to_first();
                it.status().is_ok() && !it.valid()
            })
        });
        return Ok((sequence.is_none() && empty).then(Stats::default));
    };
    if marker.as_slice() != sequence.unwrap_or(0).to_be_bytes() {
        return Ok(None);
    }
    let mut stats = Stats::default();
    for (lo, hi) in [(EDGE, EDGE_END), (NODE, NODE_END), (SOURCES, SOURCES_END)] {
        let mut options = rocksdb::ReadOptions::default();
        options.set_iterate_upper_bound(hi);
        let mut it = db.raw_iterator_cf_opt(&meta, options);
        it.seek(lo);
        while let (Some(key), Some(value)) = (it.key(), it.value()) {
            if lo == SOURCES {
                let (ty, sets) = decode_sources(key, value)?;
                stats.sources.insert(ty, sets);
            } else {
                let (counted, n) = decode(key, value)?;
                stats.counts.insert(counted, n);
            }
            it.next();
        }
        it.status()?;
    }
    Ok(Some(stats))
}

impl crate::txn::Txn<'_> {
    /// Exact node and relationship counts of this snapshot, or `None` when the store
    /// does not hold exact counts for it (callers then scan) or this transaction has
    /// staged node or relationship changes of its own.
    pub fn counts(&self) -> Result<Option<Counts>, StoreError> {
        if self.stages_graph_changes() {
            return Ok(None);
        }
        let sequence = self.snapshot_commit_sequence();
        match self.get(Cf::Meta, MARKER)? {
            Some(marker) if sequence.is_some_and(|s| marker == s.to_be_bytes()) => {}
            _ => return Ok(None),
        }
        let mut counts = Counts::default();
        for (lo, hi) in [(EDGE, EDGE_END), (NODE, NODE_END)] {
            self.visit_range::<StoreError>(Cf::Meta, lo, hi, |key, value| {
                match decode(key, value)? {
                    (_, 0) => {}
                    (Counted::Node(ty), n) => {
                        counts.nodes.insert(TypeId(ty), n);
                    }
                    (Counted::Edge(ty), n) => {
                        counts.edges.insert(EdgeTypeId(ty), n);
                    }
                }
                Ok(())
            })?;
        }
        Ok(Some(counts))
    }
}

impl crate::txn::Txn<'_> {
    /// True when no node of label `ty` can pass `reads` (a reader's table scope): every
    /// source-table set its node ACLs ever named, and the empty set of a node without
    /// one, is refused. False when unsure (no exact metadata for this snapshot, too many
    /// distinct sets, staged changes of this transaction).
    pub fn label_hidden(
        &self,
        ty: TypeId,
        reads: impl Fn(&[String]) -> bool,
    ) -> Result<bool, StoreError> {
        if reads(&[]) || self.stages_graph_changes() {
            return Ok(false);
        }
        let sequence = self.snapshot_commit_sequence();
        match self.get(Cf::Meta, MARKER)? {
            Some(marker) if sequence.is_some_and(|s| marker == s.to_be_bytes()) => {}
            _ => return Ok(false),
        }
        let key = sources_key(ty.0);
        let sets = match self.get(Cf::Meta, &key)? {
            Some(value) => decode_sources(&key, &value)?.1,
            None => Some(BTreeSet::new()),
        };
        Ok(sets.is_some_and(|sets| sets.iter().all(|set| !reads(set))))
    }
}

impl Database {
    /// Whether commits maintain exact counts (or a recount is running).
    pub fn counts_tracked(&self) -> bool {
        self.committer.counts_tracked()
    }

    /// Recounts nodes per label and relationships per type from a snapshot, once,
    /// when the store does not hold exact counts (a store from an older release, after
    /// a bulk publish). Commits continue meanwhile and are folded in. Returns whether
    /// it recounted. The scan reads keys only, uncached.
    pub fn rebuild_counts(&self) -> Result<bool, StoreError> {
        let Some((snapshot, _)) = self.committer.begin_count_rebuild(&self.db) else {
            return Ok(false);
        };
        let mut stats = Stats::default();
        for (family, cf) in [("node", Cf::Node), ("out", Cf::Out), ("acl", Cf::Acl)] {
            let mut options = rocksdb::ReadOptions::default();
            options.set_snapshot(&snapshot);
            options.fill_cache(false);
            let _place = self.readahead.take(&mut options);
            let mut it = self.db.raw_iterator_cf_opt(&self.cf(family)?, options);
            it.seek_to_first();
            while let Some(key) = it.key() {
                if cf == Cf::Acl {
                    if let Some((ty, set)) = acl_sources(key, it.value().unwrap_or_default()) {
                        let known = stats
                            .sources
                            .entry(ty)
                            .or_insert_with(|| Some(BTreeSet::new()));
                        widen(known, &BTreeSet::from([set]));
                    }
                } else if let Some(counted) = Counted::of(cf, key) {
                    *stats.counts.entry(counted).or_default() += 1;
                }
                it.next();
            }
            it.status()?;
        }
        drop(snapshot);
        self.committer.finish_count_rebuild(self, stats)
    }

    /// Stages, in `batch`, every count of `totals` and the marker for `seq`, replacing
    /// whatever counts the store held.
    pub(crate) fn put_all_counts(
        &self,
        batch: &mut rocksdb::WriteBatch,
        stats: &Stats,
        seq: u64,
    ) -> Result<(), StoreError> {
        let meta = self.cf("meta")?;
        batch.delete_range_cf(&meta, EDGE, EDGE_END);
        batch.delete_range_cf(&meta, NODE, NODE_END);
        batch.delete_range_cf(&meta, SOURCES, SOURCES_END);
        for (counted, n) in &stats.counts {
            batch.put_cf(&meta, counted.key(), n.to_be_bytes());
        }
        for (ty, sets) in &stats.sources {
            batch.put_cf(&meta, sources_key(*ty), encode_sources(sets));
        }
        batch.put_cf(&meta, MARKER, seq.to_be_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig};
    use crate::graph::{detach_delete, merge_edge, merge_node, nodes_of_type, GraphStats};
    use brainwire_core::schema::{Catalog, GraphMapping};
    use std::collections::BTreeMap;

    fn setup() -> (tempfile::TempDir, Resources, Database, Catalog) {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(&dir.path().join("g"), &res).unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        let cat = db.apply_ontology(&mapping).unwrap();
        (dir, res, db, cat)
    }

    /// Counts computed by scanning, the reference the maintained ones must match.
    fn scanned(db: &Database, cat: &Catalog) -> Counts {
        let txn = db.begin();
        let mut counts = Counts::default();
        for ty in &cat.node_types {
            let n = nodes_of_type(&txn, ty.id).unwrap().len() as u64;
            if n > 0 {
                counts.nodes.insert(ty.id, n);
            }
        }
        txn.visit_prefix::<StoreError>(Cf::Out, &[], |key, _| {
            let Some(Counted::Edge(ty)) = Counted::of(Cf::Out, key) else {
                panic!("adjacency key")
            };
            *counts.edges.entry(EdgeTypeId(ty)).or_default() += 1;
            Ok(())
        })
        .unwrap();
        counts
    }

    fn exact(db: &Database) -> Counts {
        db.begin().counts().unwrap().expect("exact counts")
    }

    fn workload(db: &Database, cat: &Catalog) {
        let none = BTreeMap::new();
        let mut t = db.begin();
        let k = merge_node(&mut t, cat, "Company", "k:1", &none).unwrap();
        let mut people = Vec::new();
        for i in 0..20 {
            let c = merge_node(&mut t, cat, "Customer", &format!("c:{i}"), &none).unwrap();
            merge_edge(&mut t, cat, c, "WORKS_AT", k, &none).unwrap();
            people.push(c);
        }
        t.commit().unwrap();
        // Updates and repeated merges change nothing.
        let mut t = db.begin();
        for (i, person) in people.iter().enumerate() {
            merge_node(&mut t, cat, "Customer", &format!("c:{i}"), &none).unwrap();
            merge_edge(&mut t, cat, *person, "WORKS_AT", k, &none).unwrap();
        }
        t.commit().unwrap();
        // Deletes, and a node created and deleted inside one transaction.
        let mut t = db.begin();
        for c in &people[..3] {
            detach_delete(&mut t, *c).unwrap();
        }
        let gone = merge_node(&mut t, cat, "Segment", "s:x", &none).unwrap();
        detach_delete(&mut t, gone).unwrap();
        t.commit().unwrap();
    }

    #[test]
    fn counts_are_maintained_on_commit_and_correct_under_deletes() {
        let (_dir, _res, db, cat) = setup();
        workload(&db, &cat);
        let counts = exact(&db);
        assert_eq!(counts, scanned(&db, &cat));
        assert_eq!(counts.total_nodes(), 18);
        assert_eq!(counts.total_edges(), 17);
        assert_eq!(
            db.stats().unwrap(),
            GraphStats {
                nodes: counts.total_nodes(),
                edges: counts.total_edges()
            }
        );
    }

    #[test]
    fn counts_survive_reopen_and_a_transaction_with_its_own_changes_scans() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let path = dir.path().join("g");
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        let (cat, before) = {
            let db = Database::open(&path, &res).unwrap();
            let cat = db.apply_ontology(&mapping).unwrap();
            workload(&db, &cat);
            (cat, exact(&db))
        };
        let db = Database::open(&path, &res).unwrap();
        assert_eq!(exact(&db), before);
        let mut t = db.begin();
        merge_node(&mut t, &cat, "Segment", "s:1", &BTreeMap::new()).unwrap();
        assert_eq!(t.counts().unwrap(), None);
    }

    #[test]
    fn a_store_without_counts_is_recounted_while_commits_continue() {
        let (_dir, _res, db, cat) = setup();
        workload(&db, &cat);
        // As a store written by an older release: no counts, marker stale.
        db.committer.init_counts(None);
        let mut t = db.begin();
        merge_node(&mut t, &cat, "Segment", "s:1", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        assert_eq!(db.begin().counts().unwrap(), None);
        // A commit staged before the recount and committed while it runs is folded in.
        let mut racing = db.begin();
        merge_node(&mut racing, &cat, "Segment", "s:2", &BTreeMap::new()).unwrap();
        let (snapshot, _) = db.committer.begin_count_rebuild(&db.db).unwrap();
        drop(snapshot);
        racing.commit().unwrap();
        let mut totals = BTreeMap::new();
        for (ty, n) in scanned(&db, &cat).nodes {
            // The snapshot predates `racing`: its Segment is not in the scan.
            let n = if cat.node_type("Segment").unwrap().id == ty {
                n - 1
            } else {
                n
            };
            totals.insert(Counted::Node(ty.0), n);
        }
        for (ty, n) in scanned(&db, &cat).edges {
            totals.insert(Counted::Edge(ty.0), n);
        }
        let totals = Stats {
            counts: totals,
            sources: BTreeMap::new(),
        };
        assert!(db.committer.finish_count_rebuild(&db, totals).unwrap());
        assert_eq!(exact(&db), scanned(&db, &cat));
        assert!(!db.rebuild_counts().unwrap(), "already exact");
        // The real recount gives the same answer.
        db.committer.init_counts(None);
        assert!(db.rebuild_counts().unwrap());
        assert_eq!(exact(&db), scanned(&db, &cat));
        workload_more(&db, &cat);
        assert_eq!(exact(&db), scanned(&db, &cat));
    }

    #[test]
    fn a_label_is_hidden_only_when_every_source_set_it_ever_named_is_refused() {
        use brainwire_core::acl::NodeAcl;
        let (_dir, _res, db, cat) = setup();
        let segment = cat.node_type("Segment").unwrap().id;
        let customer = cat.node_type("Customer").unwrap().id;
        let stamp = |key: &str, label: &str, sources: &[&str]| {
            let mut t = db.begin();
            let id = merge_node(&mut t, &cat, label, key, &BTreeMap::new()).unwrap();
            let acl = NodeAcl {
                allow: vec!["u".into()],
                sources: sources.iter().map(|s| s.to_string()).collect(),
                ..NodeAcl::default()
            };
            crate::graph::set_node_acl(&mut t, id, &acl).unwrap();
            t.commit().unwrap();
        };
        let blocks_b = |tables: &[String]| tables.iter().any(|t| t != "b" && t != "*");
        stamp("s1", "Segment", &["b"]);
        stamp("s2", "Segment", &["*"]);
        stamp("c1", "Customer", &["a"]);
        let hidden = |ty| db.begin().label_hidden(ty, blocks_b).unwrap();
        assert!(hidden(segment));
        assert!(!hidden(customer));
        // A reader that reads a node without tables never prunes.
        assert!(!db.begin().label_hidden(segment, |_| true).unwrap());
        // Survives reopen-free recount, and widens on a new readable set.
        db.committer.init_counts(None);
        // A commit the metadata no longer follows: the marker goes stale.
        stamp("c2", "Customer", &["a"]);
        assert!(!hidden(segment), "unsure while the metadata is not exact");
        db.rebuild_counts().unwrap();
        assert!(hidden(segment));
        stamp("s3", "Segment", &["b", "a"]);
        assert!(!hidden(segment));
    }

    fn workload_more(db: &Database, cat: &Catalog) {
        let mut t = db.begin();
        merge_node(&mut t, cat, "Customer", "late", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
    }
}
