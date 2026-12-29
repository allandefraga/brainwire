//! Rows and adjacency lists of the nodes queries keep reading, by node id.
//!
//! A hop through RocksDB costs an iterator per source and a point read per node, each a few
//! binary searches in blocks that are already in memory. This holds the bytes those reads
//! return: the `node` and `acl` row of a node, and its `out` and `in` keys, of one type or all, packed together.
//! Only stored bytes are kept, never a decision about them: what a reader may see is judged
//! on every read.
//!
//! An entry answers a snapshot only when no commit changed its key in between. Every commit
//! calls [`Records::forget`] with its sequence before its writes can be seen: that drops the
//! entries and raises the shard's floor, so a reader with an older snapshot can no longer
//! put back what it read.
use crate::txn::Cf;
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard,
    },
};

/// An entry besides its bytes: two map slots at their usual load and the shared allocation.
const ENTRY_BYTES: usize = 96;
const SHARDS: usize = 64;

/// The memory every database's records share, so ten databases fit the budget of one.
#[derive(Default)]
pub(crate) struct Pool {
    pub(crate) limit: AtomicUsize,
    pub(crate) used: AtomicUsize,
}

/// `None`: the row does not exist.
pub(crate) type Record = Option<Arc<[u8]>>;
/// A node's row, its relationships of one type (type id + 1) or of every type (0), or an ACL
/// page ([`acl_page_key`]).
pub(crate) type Key = (u64, Cf, u32);
/// Ids whose ACL rows are kept together, see [`crate::graph::visible_page`].
pub(crate) const ACL_PAGE: u64 = 1024;
type Entries = HashMap<Key, (u64, Record), BuildHasherDefault<IdHasher>>;

/// Two generations: a full `young` becomes `old` and what `old` still held is dropped, unless
/// it was read since, which moved it back.
#[derive(Default)]
struct Shard {
    /// The last commit that changed a key of this shard.
    floor: u64,
    young: Entries,
    young_bytes: usize,
    old: Entries,
    old_bytes: usize,
}

pub(crate) struct Records {
    shards: Vec<Mutex<Shard>>,
    pool: Arc<Pool>,
}

/// Ids are assigned by the engine in sequence: spreading their bits is enough.
#[derive(Default)]
pub struct IdHasher(u64);
impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(byte.into());
        }
    }
    fn write_u32(&mut self, n: u32) {
        self.write_u64(n.into());
    }
    fn write_isize(&mut self, n: isize) {
        self.write_u64(n as u64);
    }
    fn write_u64(&mut self, n: u64) {
        let mixed = (self.0.rotate_left(5) ^ n).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        self.0 = mixed ^ (mixed >> 32);
    }
}

fn cost(record: &Record) -> usize {
    ENTRY_BYTES + record.as_ref().map_or(0, |bytes| bytes.len())
}

impl Records {
    pub(crate) fn new(pool: Arc<Pool>) -> Records {
        Records {
            shards: (0..SHARDS).map(|_| Mutex::default()).collect(),
            pool,
        }
    }

    /// Bytes the records of every database hold.
    pub(crate) fn used(&self) -> usize {
        self.pool.used.load(Ordering::Relaxed)
    }

    /// Bytes they may hold.
    pub(crate) fn limit(&self) -> usize {
        self.pool.limit.load(Ordering::Relaxed)
    }

    /// The longest record worth keeping: a larger one would push out too much of its shard.
    pub(crate) fn longest(&self) -> usize {
        self.pool.limit.load(Ordering::Relaxed) / SHARDS / 8
    }

    fn shard(&self, (id, cf, _): Key) -> MutexGuard<'_, Shard> {
        let mut hasher = IdHasher::default();
        hasher.write_u64(id);
        hasher.write_u64(cf as u64);
        lock(&self.shards[(hasher.finish() >> 8) as usize % SHARDS])
    }

    /// What `key` held at commit `seq`, if it is known.
    pub(crate) fn get(&self, key: Key, seq: u64) -> Option<Record> {
        let mut shard = self.shard(key);
        if let Some((from, record)) = shard.young.get(&key) {
            return (*from <= seq).then(|| record.clone());
        }
        let (from, record) = shard.old.remove(&key)?;
        let bytes = cost(&record);
        shard.old_bytes -= bytes;
        shard.young_bytes += bytes;
        shard.young.insert(key, (from, record.clone()));
        (from <= seq).then_some(record)
    }

    /// Keep what a snapshot of commit `seq` read for `key`.
    pub(crate) fn put(&self, key: Key, seq: u64, record: Record) {
        let bytes = cost(&record);
        let limit = self.pool.limit.load(Ordering::Relaxed);
        if bytes > self.longest() {
            return;
        }
        // Freed after the lock.
        let mut dropped = Entries::default();
        let mut shard = self.shard(key);
        if seq < shard.floor || shard.young.contains_key(&key) || shard.old.contains_key(&key) {
            return;
        }
        let full = shard.young_bytes + bytes > limit / SHARDS / 2;
        if full || self.pool.used.load(Ordering::Relaxed) + bytes > limit {
            let shard = &mut *shard;
            dropped = std::mem::replace(&mut shard.old, std::mem::take(&mut shard.young));
            self.pool.used.fetch_sub(shard.old_bytes, Ordering::Relaxed);
            shard.old_bytes = std::mem::take(&mut shard.young_bytes);
        }
        // Another database may hold the rest.
        if self.pool.used.fetch_add(bytes, Ordering::Relaxed) + bytes > limit {
            self.pool.used.fetch_sub(bytes, Ordering::Relaxed);
        } else {
            let floor = shard.floor;
            shard.young.insert(key, (floor, record));
            shard.young_bytes += bytes;
        }
        drop(shard);
        drop(dropped);
    }

    /// Commit `seq` changes `keys`. Call before any snapshot can see it.
    pub(crate) fn forget<'k>(&self, seq: u64, keys: impl Iterator<Item = (Cf, &'k [u8])>) {
        let (mut last, mut last_page) = (None, None);
        for (cf, key) in keys {
            // The schema says which column makes a node a document.
            if cf == Cf::Meta && key == crate::graph::CATALOG_KEY {
                self.clear(seq);
            }
            let Some(key) = record_key(cf, key) else {
                continue;
            };
            // A node's relationships of one type follow each other: forgotten once.
            if last.replace(key) == Some(key) {
                continue;
            }
            let (id, family, kind) = key;
            self.forget_in(seq, [(id, family, 0), (id, family, kind)]);
            if matches!(family, Cf::Node | Cf::Acl) {
                let page = acl_page_key(id, false);
                if last_page.replace(page) != Some(page) {
                    self.forget_in(seq, [page, acl_page_key(id, true)]);
                }
            }
        }
    }

    /// Two keys of one shard.
    fn forget_in(&self, seq: u64, keys: [Key; 2]) {
        let mut shard = self.shard(keys[0]);
        let shard = &mut *shard;
        shard.floor = shard.floor.max(seq);
        for key in keys {
            for (entries, held) in [
                (&mut shard.young, &mut shard.young_bytes),
                (&mut shard.old, &mut shard.old_bytes),
            ] {
                if let Some((_, record)) = entries.remove(&key) {
                    *held -= cost(&record);
                    self.pool.used.fetch_sub(cost(&record), Ordering::Relaxed);
                }
            }
        }
    }

    /// Drop everything read before commit `seq`, which may have changed any key.
    pub(crate) fn clear(&self, seq: u64) {
        for shard in &self.shards {
            let mut shard = lock(shard);
            let held = shard.young_bytes + shard.old_bytes;
            let floor = shard.floor.max(seq);
            *shard = Shard {
                floor,
                ..Shard::default()
            };
            self.pool.used.fetch_sub(held, Ordering::Relaxed);
        }
    }
}

impl Drop for Records {
    fn drop(&mut self) {
        self.clear(0);
    }
}

/// A holder that panicked may have left entries that do not match the byte counts, or a
/// commit half forgotten: neither may be trusted, so the process stops using the shard's
/// entries. No code here panics; this is for the day one does.
fn lock(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shard.lock().unwrap_or_else(|poisoned| {
        let mut shard = poisoned.into_inner();
        shard.floor = u64::MAX;
        shard.young.clear();
        shard.old.clear();
        shard
    })
}

/// Where the ACL rows of the page of node `id` are kept together, with or without which of
/// its nodes are documents.
pub(crate) fn acl_page_key(id: u64, documents: bool) -> Key {
    (id - id % ACL_PAGE, Cf::Acl, 1 + u32::from(documents))
}

/// The record a stored key, or a prefix of one, belongs to: these families key everything by
/// the node id, then relationships by their type.
pub(crate) fn record_key(cf: Cf, key: &[u8]) -> Option<Key> {
    let id = u64::from_be_bytes(*key.first_chunk()?);
    match cf {
        Cf::Node | Cf::Acl if key.len() == 8 => Some((id, cf, 0)),
        Cf::Out | Cf::In => Some((
            id,
            cf,
            key[8..]
                .first_chunk()
                .map_or(0, |kind| u32::from(u16::from_be_bytes(*kind)) + 1),
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Database, Resources, StoreConfig, StoreError};
    use crate::graph::{read_acl_page, visible_page, GraphError as Error};
    use brainwire_core::{acl::ReadVisibility, ids::NodeId};

    fn edge(node: u64, kind: u16, other: u64) -> Vec<u8> {
        let mut key = node.to_be_bytes().to_vec();
        key.extend(kind.to_be_bytes());
        key.extend(other.to_be_bytes());
        key.extend([0; 8]);
        key
    }

    /// Writers and readers race; every read is compared with one that never uses records.
    #[test]
    fn records_answer_as_the_snapshot_does_while_commits_race() {
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &resources).unwrap();
        let next = |state: &mut u64| {
            *state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *state >> 33
        };
        let policy = std::sync::Arc::<ReadVisibility>::default();
        let grants = std::sync::Arc::new(ReadVisibility {
            knowledge_grants: Some(vec![]),
            ..Default::default()
        });
        let catalog = &brainwire_core::schema::Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let node_row = crate::graph::encode_node("", &Default::default());
        let check = |txn: &crate::txn::Txn<'_>, node: u64, kind: u64| {
            for cf in [Cf::Node, Cf::Acl] {
                let key = node.to_be_bytes();
                let read = |row: Option<&[u8]>| Ok::<_, StoreError>(row.map(<[u8]>::to_vec));
                let mut plain = None;
                txn.with_multi_get::<StoreError>(cf, &[key], true, |_, row| {
                    plain = read(row)?;
                    Ok(())
                })
                .unwrap();
                assert_eq!(txn.with_get(cf, &key, read).unwrap(), plain);
            }
            let ids = [node, node + 1, node];
            txn.with_node_rows::<StoreError>(&ids, |i, row| {
                let mut plain = None;
                let key = ids[i].to_be_bytes();
                txn.with_multi_get::<StoreError>(Cf::Node, &[key], true, |_, row| {
                    plain = row.map(<[u8]>::to_vec);
                    Ok(())
                })?;
                assert_eq!(row, plain.as_deref());
                Ok(())
            })
            .unwrap();
            // Reading the page keeps it (these ACLs only look like one, so it judges nothing);
            // what was kept is what the rows say.
            for (documents, policy) in [(None, &policy), (Some(catalog), &grants)] {
                let read = read_acl_page::<Error>(txn, documents, NodeId(0), &mut |_| Ok(()));
                let _ = visible_page::<Error>(txn, catalog, NodeId(0), policy, |_| Ok(()));
                if let Some(kept) = txn.acl_page(0, documents.is_some()) {
                    assert_eq!(Some(kept.to_vec()), read.unwrap());
                }
            }
            for prefix in [
                node.to_be_bytes().to_vec(),
                edge(node, kind as u16, 0)[..10].to_vec(),
            ] {
                let (mut plain, mut kept) = (vec![], vec![]);
                txn.visit_prefix::<StoreError>(Cf::Out, &prefix, |key, _| {
                    plain.push(key.to_vec());
                    Ok(())
                })
                .unwrap();
                txn.visit_adjacency::<StoreError>(Cf::Out, &prefix, |key| {
                    kept.push(key.to_vec());
                    Ok(())
                })
                .unwrap();
                assert_eq!(kept, plain);
            }
        };
        let (db, check, node_row) = (&db, &check, &node_row);
        std::thread::scope(|scope| {
            for seed in 1..=3_u64 {
                scope.spawn(move || {
                    let mut state = seed;
                    for round in 0..250_u64 {
                        let mut txn = db.begin();
                        for _ in 0..3 {
                            let node = next(&mut state) % 24;
                            let mut value = vec![1];
                            value.extend(((seed << 32) | (round % 9)).to_be_bytes());
                            match next(&mut state) % 4 {
                                0 => txn.delete(Cf::Node, node.to_be_bytes().to_vec()),
                                1 => txn.put(Cf::Acl, node.to_be_bytes().to_vec(), value),
                                2 => {
                                    txn.put(Cf::Node, node.to_be_bytes().to_vec(), node_row.clone())
                                }
                                _ => {
                                    let other = next(&mut state);
                                    let key = edge(node, (other % 2) as u16, other % 9);
                                    if other & 64 == 0 {
                                        txn.put(Cf::Out, key, vec![]);
                                    } else {
                                        txn.delete(Cf::Out, key);
                                    }
                                }
                            }
                            // Its own writes, before anyone else sees them.
                            check(&txn, node, round % 2);
                        }
                        let _ = txn.commit();
                    }
                });
            }
            for seed in 10..=12_u64 {
                scope.spawn(move || {
                    let mut state = seed;
                    let mut old = db.begin();
                    for _ in 0..150 {
                        let new = db.begin();
                        for _ in 0..20 {
                            let (node, kind) = (next(&mut state) % 24, next(&mut state) % 2);
                            check(&new, node, kind);
                            check(&old, node, kind);
                        }
                        if next(&mut state) % 8 == 0 {
                            old = new;
                        }
                    }
                });
            }
        });
        assert!(db.records.used() > 0, "the reads were kept");
    }

    #[test]
    fn records_stay_under_their_limit_and_count_every_byte() {
        let pool = Arc::new(Pool::default());
        let limit = 4 << 20;
        pool.limit.store(limit, Ordering::Relaxed);
        let (one, two) = (Records::new(pool.clone()), Records::new(pool.clone()));
        for id in 0..60_000_u64 {
            let bytes = vec![7; (id % 700) as usize];
            [&one, &two][id as usize % 2].put((id, Cf::Node, 0), 5, Some(bytes.into()));
            one.get((id / 2, Cf::Node, 0), 5);
            assert!(one.used() <= limit);
        }
        assert!(one.used() > limit / 2, "{} bytes kept", one.used());
        let held = |records: &Records| -> usize {
            let shards = records.shards.iter().map(|shard| {
                let shard = lock(shard);
                let entries = shard.young.values().chain(shard.old.values());
                let bytes = entries.map(|(_, record)| cost(record)).sum::<usize>();
                assert_eq!(bytes, shard.young_bytes + shard.old_bytes);
                bytes
            });
            shards.sum()
        };
        assert_eq!(held(&one) + held(&two), one.used());
        drop(two);
        assert_eq!(held(&one), one.used());
        // Too long for its shard: left to the block cache.
        one.put((1, Cf::Out, 0), 5, Some(vec![0; one.longest()].into()));
        assert!(one.get((1, Cf::Out, 0), 5).is_none());
        one.clear(9);
        assert_eq!(one.used(), 0);
        // What a snapshot older than the last change read is not put back.
        one.put((1, Cf::Node, 0), 8, None);
        assert!(one.get((1, Cf::Node, 0), 9).is_none());
    }
}
