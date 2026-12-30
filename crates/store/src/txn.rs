//! Snapshot-isolated transactions with an in-house write overlay and a
//! committer that lets the first committer win (spec 1.4). The crate does not
//! expose WriteBatchWithIndex, hence the overlay. The committer's conflict
//! history is bounded by `StoreConfig::conflict_history_keys` and a conservative
//! 64 MiB retained-size budget per database. Once either limit forces pruning,
//! the oldest commits are evicted even if a
//! still-open transaction could have depended on them. `pruned_through`
//! tracks the highest commit sequence ever evicted — on every eviction, safe
//! or not, and on recovery from a poisoned lock — so a transaction old
//! enough to predate it fails closed (`Conflict`) at commit if it touched
//! anything, instead of silently skipping a check it can no longer make.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use crate::db::{Database, ReadaheadPlace, StoreError, COMMIT_SEQUENCE_KEY};
use crate::fulltext::is_posting_key;
use crate::intents::{Claim, Wanted};
use crate::records::{acl_page_key, record_key, Key as RecordKey, Records, ACL_PAGE};
use brainwire_core::schema::Catalog;

/// Keys a range scan reads through the block cache before it switches to an
/// uncached, read-ahead iterator (see `visit_matching`).
const LONG_SCAN_KEYS: usize = 4096;
/// A transaction that touches more keys than this claims none: the table's lock is shared.
/// About 10,000 rows that each merge two nodes and a relationship.
const MAX_CLAIMED_KEYS: usize = 200_000;
/// The families whose staged keys a transaction claims (`Txn::wanted`).
const CLAIMED: [Cf; 4] = [Cf::Meta, Cf::Node, Cf::Pk, Cf::Acl];
/// The longest a statement should wait for others that write the same nodes.
pub const TURN: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Cf {
    Meta,
    Node,
    Pk,
    Out,
    In,
    Lbl,
    Idx,
    Ident,
    Event,
    Acl,
    Note,
    RelationshipIdx,
    VectorIdx,
}

impl Cf {
    pub fn name(self) -> &'static str {
        match self {
            Cf::Meta => "meta",
            Cf::Node => "node",
            Cf::Pk => "pk",
            Cf::Out => "out",
            Cf::In => "in",
            Cf::Lbl => "lbl",
            Cf::Idx => "idx",
            Cf::Ident => "ident",
            Cf::Event => "event",
            Cf::Acl => "acl",
            Cf::Note => "note",
            Cf::RelationshipIdx => crate::db::RELATIONSHIP_INDEX_FAMILY,
            Cf::VectorIdx => crate::db::VECTOR_INDEX_FAMILY,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TxnError {
    #[error("conflict with a transaction that committed first")]
    Conflict,
    #[error(transparent)]
    Store(#[from] StoreError),
}

type Key = (Cf, Vec<u8>);

// Conservative retention accounting per database, separate from overlay memory.
const MAX_CONFLICT_HISTORY_BYTES: usize = 64 << 20;

/// Group commit. A committing transaction checks conflicts, takes the next
/// sequence and joins a queue under the lock. When no group is being written,
/// it becomes the leader: it takes the whole queue, writes it as one synced
/// RocksDB batch outside the lock, then publishes the group's last sequence
/// and wakes the others. Each caller returns only after the batch holding its
/// writes is durable, in sequence order, exactly as with one write per commit.
pub(crate) struct Committer {
    state: Mutex<CommitState>,
    /// Mirrors `CommitState::counts.tracked()`, read before the lock to decide
    /// whether a commit computes its count delta outside it.
    counts_tracked: std::sync::atomic::AtomicBool,
    /// Notified when a group is published or failed and when a drain ends.
    changed: Condvar,
    /// Held by the one checkpoint being made.
    checkpointing: Mutex<()>,
}

/// Names, inside the database, the checkpoint being made. RocksDB builds it in
/// `<destination>.tmp`, whose hard links would hold deleted data's space for good if the
/// process died there and nobody asked for the same name again.
const PENDING_CHECKPOINT: &str = "checkpoint.pending";
/// Where a checkpoint is captured, inside the database: hard links on its own file system,
/// so commits wait for an instant and not for a copy to another disk.
const CHECKPOINT_STAGE: &str = "checkpoint.stage";

/// Remove what an interrupted checkpoint of the database in `path` left behind.
pub(crate) fn clear_partial_checkpoint(path: &std::path::Path) -> std::io::Result<()> {
    let absent = |e: std::io::Error| match e.kind() {
        std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(e),
    };
    for stage in [CHECKPOINT_STAGE, "checkpoint.stage.tmp"] {
        std::fs::remove_dir_all(path.join(stage)).or_else(absent)?;
    }
    let marker = path.join(PENDING_CHECKPOINT);
    let destination = match std::fs::read_to_string(&marker) {
        Ok(destination) => destination,
        Err(e) => return absent(e),
    };
    // Cut short by the same crash, the name is empty: nothing was started yet.
    if !destination.is_empty() {
        // Refuses a symlink, and never follows one inside.
        std::fs::remove_dir_all(format!("{destination}.tmp")).or_else(absent)?;
    }
    std::fs::remove_file(&marker).or_else(absent)
}

#[cfg(test)]
type DuringCopy = Box<dyn Fn()>;
#[cfg(test)]
thread_local! {
    /// Treats the destination as another file system, and runs while the copy is made.
    pub(crate) static OTHER_DISK: std::cell::RefCell<Option<DuringCopy>> =
        const { std::cell::RefCell::new(None) };
}

/// Give a captured checkpoint its final name: renamed on one file system, else copied to
/// `<destination>.tmp`, made durable and renamed there.
fn place_checkpoint(stage: &std::path::Path, destination: &std::path::Path) -> std::io::Result<()> {
    #[cfg(test)]
    let one_disk = OTHER_DISK.with_borrow(|during| {
        during.iter().for_each(|run| run());
        during.is_none()
    });
    #[cfg(not(test))]
    let one_disk = true;
    let sync = |path: &std::path::Path| std::fs::File::open(path)?.sync_all();
    let parent = destination.parent().expect("checked by the caller");
    if one_disk {
        match std::fs::rename(stage, destination) {
            Ok(()) => return sync(parent),
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {}
            Err(e) => return Err(e),
        }
    }
    let mut partial = destination.as_os_str().to_owned();
    partial.push(".tmp");
    let partial = std::path::PathBuf::from(partial);
    std::fs::create_dir(&partial)?;
    for file in std::fs::read_dir(stage)? {
        let file = file?;
        let copy = partial.join(file.file_name());
        std::fs::copy(file.path(), &copy)?;
        sync(&copy)?;
    }
    sync(&partial)?;
    std::fs::rename(&partial, destination)?;
    sync(parent)
}

impl Committer {
    pub(crate) fn new(conflict_history_keys: usize, sequence: Option<u64>) -> Committer {
        Committer {
            checkpointing: Mutex::new(()),
            state: Mutex::new(CommitState {
                cap: conflict_history_keys,
                byte_cap: MAX_CONFLICT_HISTORY_BYTES,
                seq: sequence.unwrap_or(0),
                assigned: sequence.unwrap_or(0),
                tracked: sequence.is_some(),
                ..CommitState::default()
            }),
            counts_tracked: std::sync::atomic::AtomicBool::new(false),
            changed: Condvar::new(),
        }
    }

    /// Installs the counts loaded at open (`None`: not exact, a rebuild is needed).
    pub(crate) fn init_counts(&self, totals: Option<crate::counts::Stats>) {
        let mut st = self.lock();
        st.counts = totals.map_or(crate::counts::State::Invalid, crate::counts::State::Valid);
        self.sync_counts_flag(&st);
    }

    fn sync_counts_flag(&self, st: &CommitState) {
        self.counts_tracked
            .store(st.counts.tracked(), std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn counts_tracked(&self) -> bool {
        self.counts_tracked
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Starts a recount unless one runs or the counts are exact: returns a snapshot
    /// of every published commit; later commits accumulate their changes.
    pub(crate) fn begin_count_rebuild<'a>(
        &self,
        db: &'a rocksdb::DB,
    ) -> Option<(rocksdb::Snapshot<'a>, u64)> {
        let mut st = self.lock_quiet();
        if st.counts.tracked() || st.unknown_write {
            return None;
        }
        st.counts = crate::counts::State::Building(Default::default());
        self.sync_counts_flag(&st);
        Some((db.snapshot(), st.seq))
    }

    /// Ends a recount begun by `begin_count_rebuild` with the snapshot's `totals`.
    pub(crate) fn finish_count_rebuild(
        &self,
        db: &Database,
        mut totals: crate::counts::Stats,
    ) -> Result<bool, StoreError> {
        let mut st = self.lock_quiet();
        let crate::counts::State::Building(pending) = std::mem::take(&mut st.counts) else {
            // A bulk publish invalidated the recount meanwhile.
            self.sync_counts_flag(&st);
            return Ok(false);
        };
        for (ty, sets) in &pending.sources {
            let known = totals
                .sources
                .entry(*ty)
                .or_insert_with(|| Some(Default::default()));
            if let Some(present) = known {
                present.extend(sets.iter().cloned());
            }
        }
        for (counted, change) in pending.counts {
            let total = totals.counts.entry(counted).or_default();
            let Some(next) = total.checked_add_signed(change) else {
                self.sync_counts_flag(&st);
                return Err(StoreError::Corrupt("count below zero after recount".into()));
            };
            *total = next;
        }
        let mut batch = rocksdb::WriteBatch::default();
        db.put_all_counts(&mut batch, &totals, st.seq)?;
        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(true);
        let written = db.db.write_opt(batch, &opts);
        if written.is_ok() {
            st.counts = crate::counts::State::Valid(totals);
        }
        self.sync_counts_flag(&st);
        written?;
        Ok(true)
    }

    pub(crate) fn checkpoint(
        &self,
        db: &rocksdb::DB,
        destination: &std::path::Path,
    ) -> Result<Option<u64>, StoreError> {
        // One at a time: they share the stage and the marker. Commits do not wait here.
        let _one = self.checkpointing.lock().unwrap_or_else(|p| p.into_inner());
        let error = |e: std::io::Error| StoreError::Checkpoint(e.to_string());
        std::fs::write(
            db.path().join(PENDING_CHECKPOINT),
            destination.as_os_str().as_encoded_bytes(),
        )
        .map_err(error)?;
        let stage = db.path().join(CHECKPOINT_STAGE);
        let capture = || -> Result<Option<u64>, StoreError> {
            let st = self.lock_quiet();
            if st.unknown_write {
                return Err(StoreError::Corrupt(
                    "uncertain storage write requires reopen".into(),
                ));
            }
            rocksdb::checkpoint::Checkpoint::new(db)?.create_checkpoint(&stage)?;
            Ok(st.tracked.then_some(st.seq))
        };
        let made = capture().and_then(|sequence| {
            place_checkpoint(&stage, destination).map_err(error)?;
            Ok(sequence)
        });
        clear_partial_checkpoint(db.path()).map_err(error)?;
        made
    }

    pub(crate) fn known_request_read<T>(
        &self,
        read: impl FnOnce() -> Result<T, crate::db::request_ledger::LedgerError>,
    ) -> Result<T, crate::db::request_ledger::LedgerError> {
        let state = self.lock_quiet();
        if state.unknown_write {
            return Err(
                StoreError::Corrupt("uncertain storage write requires reopen".into()).into(),
            );
        }
        read()
    }

    /// Run `f` while holding the committer lock: no commit lands meanwhile.
    pub(crate) fn exclusive<R>(&self, f: impl FnOnce() -> R) -> R {
        let _state = self.lock_quiet();
        f()
    }

    /// The lock once no group is queued or being written. New group commits
    /// wait while a caller drains, so a steady stream of them cannot starve it.
    fn lock_quiet(&self) -> MutexGuard<'_, CommitState> {
        let mut st = self.lock();
        st.draining += 1;
        while st.writing || !st.queue.is_empty() {
            st = self.wait(st);
        }
        st.draining -= 1;
        // Commits held back by the drain retry once this guard is released.
        self.changed.notify_all();
        st
    }

    fn wait<'a>(&'a self, st: MutexGuard<'a, CommitState>) -> MutexGuard<'a, CommitState> {
        self.changed
            .wait(st)
            .unwrap_or_else(|poisoned| self.recover(poisoned.into_inner()))
    }

    fn recover<'a>(&self, mut st: MutexGuard<'a, CommitState>) -> MutexGuard<'a, CommitState> {
        st.pruned_through = st.pruned_through.max(st.assigned);
        self.state.clear_poison();
        st
    }

    pub(crate) fn needs_reopen(&self) -> bool {
        self.lock().unknown_write
    }

    /// Stop every later commit until reopen, as after an ambiguous write.
    /// Commits still queued are never written and fail as rolled back; a
    /// group already being written publishes normally.
    pub(crate) fn mark_uncertain(&self) {
        let mut st = self.lock();
        st.unknown_write = true;
        st.queue.clear();
        self.changed.notify_all();
    }

    /// Publish data written outside the transaction overlay as one commit
    /// (the bulk loader's ingest). `publish` runs under the committer lock
    /// once no group is queued or being written, so no transaction begins or
    /// commits meanwhile, and fills a batch that is written synchronously
    /// with the next sequence marker. Writers that began before fail closed:
    /// their conflicts with the published keys cannot be checked. `delta` is what
    /// the data adds to the counts, so exact ones stay exact. A failure leaves the
    /// store uncertain until reopen.
    pub(crate) fn publish_external(
        &self,
        db: &Database,
        delta: &crate::counts::Delta,
        publish: impl FnOnce(&mut rocksdb::WriteBatch) -> Result<(), StoreError>,
    ) -> Result<u64, StoreError> {
        db.check_free_disk(0, false)?;
        let mut st = self.lock_quiet();
        if st.unknown_write {
            return Err(StoreError::Corrupt(
                "uncertain storage write requires reopen".into(),
            ));
        }
        // Quiet: every assigned sequence is published.
        debug_assert_eq!(st.seq, st.assigned);
        let seq = st
            .assigned
            .checked_add(1)
            .ok_or_else(|| StoreError::Corrupt("commit sequence exhausted".into()))?;
        // Read right before the marker write: `publish` may sync the WAL itself.
        #[cfg(test)]
        let mut syncs = None;
        let mut batch = rocksdb::WriteBatch::default();
        let mut counts = std::mem::take(&mut st.counts);
        let written = publish(&mut batch).and_then(|()| {
            put_marker(db, &mut batch, seq)?;
            // A recount under way ended with the handles that ran it: only exact counts go on.
            if !matches!(counts, crate::counts::State::Valid(_)) {
                counts = crate::counts::State::Invalid;
            }
            counts.apply(delta, &mut batch, &db.cf("meta")?, seq);
            let mut opts = rocksdb::WriteOptions::default();
            opts.set_sync(true);
            #[cfg(test)]
            {
                syncs = Some(db.wal_syncs());
            }
            Ok(db.db.write_opt(batch, &opts)?)
        });
        if let Err(error) = written {
            st.unknown_write = true;
            self.changed.notify_all();
            return Err(error);
        }
        #[cfg(test)]
        if db.wal_syncs() > syncs.flatten() {
            st.synced_through = seq;
        }
        st.seq = seq;
        st.assigned = seq;
        st.tracked = true;
        st.counts = counts;
        self.sync_counts_flag(&st);
        // Raises `pruned_through` to `seq`: a writer that began before fails closed.
        st.discard_history(seq);
        db.records.clear(seq);
        #[cfg(test)]
        assert_synced(db, &st, seq);
        Ok(seq)
    }

    /// The one place that locks the committer. A poisoned lock means an
    /// earlier holder panicked partway through updating `last_write` /
    /// `history` for a commit, so that update can no longer be trusted for
    /// any key it might or might not have finished recording. Recovering
    /// raises `pruned_through` to the sequence at the time of poisoning —
    /// the same fail-closed-at-commit mechanism every eviction uses (see
    /// `CommitState::prune`) — so every transaction old enough to have
    /// possibly missed that update retries. It then clears the poison flag:
    /// `PoisonError::into_inner` recovers the guard but leaves the `Mutex`
    /// marked poisoned, and left set, this whole recovery — including the
    /// `pruned_through` bump, against whatever `seq` has become by then —
    /// would rerun on every later `begin`, `commit` and `drop` instead of
    /// once, eventually raising `pruned_through` past transactions that
    /// never had anything to do with the original panic.
    fn lock(&self) -> MutexGuard<'_, CommitState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| self.recover(poisoned.into_inner()))
    }
}

/// The RocksDB error a group's write returned, for every commit in that group.
fn copy_error(error: &StoreError) -> StoreError {
    match error {
        StoreError::Rocks(error) => StoreError::Rocks(error.clone()),
        StoreError::UncertainWrite(message) => StoreError::UncertainWrite(message.clone()),
        other => StoreError::Corrupt(other.to_string()),
    }
}

/// One batch holding `batches` in order. A serialized RocksDB batch is a
/// 12-byte header (sequence, then record count, little endian) followed by
/// its records, which is also the WAL record format; appending records and
/// adding the counts is what RocksDB's own `WriteBatchInternal::Append` does.
pub(crate) fn concat(batches: Vec<rocksdb::WriteBatch>) -> Result<rocksdb::WriteBatch, StoreError> {
    const HEADER: usize = 12;
    let mut batches = batches.into_iter();
    let first = batches.next().expect("a group has a commit");
    let mut batches = batches.peekable();
    if batches.peek().is_none() {
        return Ok(first);
    }
    let mut data = first.data().to_vec();
    let mut count = first.len();
    for batch in batches {
        data.extend_from_slice(&batch.data()[HEADER..]);
        count += batch.len();
    }
    let count = u32::try_from(count)
        .map_err(|_| StoreError::Corrupt("commit group exceeds the batch record limit".into()))?;
    data[8..HEADER].copy_from_slice(&count.to_le_bytes());
    Ok(rocksdb::WriteBatch::from_data(&data))
}

#[derive(Default)]
struct CommitState {
    /// Last published sequence: its group is durable and visible.
    seq: u64,
    /// Last sequence handed to a commit; above `seq` while a group is pending.
    assigned: u64,
    /// Validated commits waiting for the next group, in sequence order.
    queue: Vec<(u64, rocksdb::WriteBatch)>,
    /// A leader is writing a group outside the lock.
    writing: bool,
    /// Callers waiting for the queue to empty (`Committer::lock_quiet`).
    draining: usize,
    /// The last sequence of a group whose write failed, and its error.
    failed: Option<(u64, StoreError)>,
    #[cfg(test)]
    after_write: Option<std::sync::mpsc::Receiver<()>>,
    #[cfg(test)]
    groups: usize,
    /// Members of the largest group written so far.
    #[cfg(test)]
    largest_group: usize,
    /// Fails the next group without writing it.
    #[cfg(test)]
    fail_group_write: Option<StoreError>,
    /// Last sequence of a write after which RocksDB counted a WAL sync.
    #[cfg(test)]
    synced_through: u64,
    /// Panics the next group's leader after its write, outside the lock.
    #[cfg(test)]
    panic_after_group_write: bool,
    /// Panics the next group commit while it joins the queue.
    #[cfg(test)]
    panic_on_enqueue: bool,
    // RAM commit state cannot be trusted after an ambiguous RocksDB error.
    unknown_write: bool,
    /// Node and relationship counts (`crate::counts`).
    counts: crate::counts::State,
    #[cfg(any(test, feature = "test-fault-injection"))]
    fail_after_write: Option<StoreError>,
    tracked: bool,
    // BTreeMap, not HashMap: a prefix dependency (`Txn::scan_prefix_for_update`)
    // needs a range scan over "every key of this Cf starting with this
    // prefix", which only an ordered map gives cheaply.
    last_write: BTreeMap<Key, u64>,
    /// Committed keys, ordered by commit sequence, so pruning removes an
    /// exact prefix instead of rescanning `last_write` in full.
    history: VecDeque<(u64, Vec<Key>)>,
    /// Running total of keys held across `history`, kept in step with it so
    /// checking the cap never has to sum the deque.
    history_keys: usize,
    /// Conservative key/container estimate, including both copies of each key.
    /// The deque backing allocation is counted separately by `retained_bytes`.
    history_bytes: usize,
    byte_cap: usize,
    active: BTreeMap<u64, usize>,
    /// Start sequences of active transactions that have written or recorded
    /// a dependency. Read-only snapshots never check conflicts, so history
    /// they alone pin may be dropped once over the cap.
    writers: BTreeMap<u64, usize>,
    /// The highest commit sequence ever evicted from `history`: raised on
    /// every eviction in `prune` (whether the entry was safe to drop or
    /// not) and on recovery from a poisoned lock (`Committer::lock`). A
    /// transaction that began before this and touched anything can no
    /// longer be checked precisely, so `Txn::commit` fails it closed
    /// instead of trusting a check it can't fully make.
    pruned_through: u64,
    cap: usize,
}

impl CommitState {
    fn release(&mut self, start: u64, writer: bool) {
        for map in [&mut self.active]
            .into_iter()
            .chain(writer.then_some(&mut self.writers))
        {
            if let Some(n) = map.get_mut(&start) {
                *n -= 1;
                if *n == 0 {
                    map.remove(&start);
                }
            }
        }
        self.prune();
    }

    // The BTreeMap and history keep separate key copies. Include their inline
    // fields plus a conservative per-key allowance for B-tree node pointers,
    // padding and allocation metadata. Allocator slack is not an RSS guarantee.
    fn key_bytes(key: &Key) -> usize {
        key.1.len().saturating_mul(2).saturating_add(
            2 * std::mem::size_of::<Key>()
                + std::mem::size_of::<u64>()
                + 8 * std::mem::size_of::<usize>(),
        )
    }

    fn retained_bytes(&self) -> usize {
        self.history_bytes.saturating_add(
            self.history
                .capacity()
                .saturating_mul(std::mem::size_of::<(u64, Vec<Key>)>()),
        )
    }

    fn discard_history(&mut self, through: u64) {
        self.history = VecDeque::new();
        self.last_write.clear();
        self.history_keys = 0;
        self.history_bytes = 0;
        self.pruned_through = self.pruned_through.max(through);
    }

    fn evict_oldest(&mut self) {
        let (seq, keys) = self.history.pop_front().expect("history is not empty");
        self.history_keys -= keys.len();
        for key in &keys {
            self.history_bytes -= Self::key_bytes(key);
            if self.last_write.get(key) == Some(&seq) {
                self.last_write.remove(key);
            }
        }
        self.pruned_through = self.pruned_through.max(seq);
        if self.history.is_empty() {
            self.history = VecDeque::new();
        }
    }

    /// Called only after the durable write succeeds. A commit too large to
    /// retain invalidates older conflict checks without rejecting a commit
    /// that has already happened or allocating its key clones.
    fn record_history(&mut self, seq: u64, writes: &BTreeMap<Key, Option<Vec<u8>>>) {
        let marker = (Cf::Meta, COMMIT_SEQUENCE_KEY.to_vec());
        // Postings follow a document key of the same commit, which is
        // recorded; keeping them would let one indexed batch evict the history.
        let recorded = || writes.keys().filter(|(cf, key)| !is_posting_key(*cf, key));
        let bytes = recorded().fold(Self::key_bytes(&marker), |sum, key| {
            sum.saturating_add(Self::key_bytes(key))
        });
        let entry_bytes = std::mem::size_of::<(u64, Vec<Key>)>();
        if bytes.saturating_add(entry_bytes) > self.byte_cap {
            self.discard_history(seq);
            return;
        }
        while !self.history.is_empty()
            && self
                .retained_bytes()
                .saturating_add(bytes)
                .saturating_add(entry_bytes)
                > self.byte_cap
        {
            self.evict_oldest();
        }
        // Grow geometrically while that backing fits the budget. Reserving
        // exactly one slot on every commit repeatedly reallocates the deque.
        let available_slots = self
            .byte_cap
            .saturating_sub(self.history_bytes)
            .saturating_sub(bytes)
            / entry_bytes;
        let growth = self.history.capacity().saturating_mul(2).max(4);
        let reserved = if self.history.len() < self.history.capacity() || growth <= available_slots
        {
            self.history.try_reserve(1)
        } else {
            self.history.try_reserve_exact(1)
        };
        if reserved.is_err() || self.retained_bytes().saturating_add(bytes) > self.byte_cap {
            self.discard_history(seq);
            return;
        }
        let mut keys: Vec<Key> = recorded().cloned().collect();
        keys.push(marker);
        for key in &keys {
            self.last_write.insert(key.clone(), seq);
        }
        self.history_keys += keys.len();
        self.history_bytes += bytes;
        self.history.push_back((seq, keys));
    }

    /// Evict whole commits in sequence order. Advancing the watermark makes
    /// any older writer fail closed when precise conflict checks were lost.
    fn prune(&mut self) {
        let horizon = self.active.keys().next().copied().unwrap_or(self.seq);
        let writer_horizon = self.writers.keys().next().copied().unwrap_or(self.seq);
        let hard_cap = self.cap.saturating_mul(8);
        while let Some(&(front_seq, _)) = self.history.front() {
            let safe = front_seq <= horizon;
            let readers_only = front_seq <= writer_horizon && self.history_keys > self.cap;
            let forced = self.history_keys > hard_cap || self.retained_bytes() > self.byte_cap;
            if !(safe || readers_only || forced) {
                break;
            }
            self.evict_oldest();
        }
    }
}

/// What the graph writes of a transaction did, as Neo4j counts it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Changes {
    pub nodes_created: u64,
    pub nodes_deleted: u64,
    pub relationships_created: u64,
    pub relationships_deleted: u64,
    /// Every property a write gave a value, the same one included, or removed.
    pub properties_set: u64,
    pub labels_added: u64,
}

impl Changes {
    pub fn add(&mut self, other: &Changes) {
        self.nodes_created += other.nodes_created;
        self.nodes_deleted += other.nodes_deleted;
        self.relationships_created += other.relationships_created;
        self.relationships_deleted += other.relationships_deleted;
        self.properties_set += other.properties_set;
        self.labels_added += other.labels_added;
    }
}

pub struct Txn<'db> {
    db: &'db Database,
    snapshot: rocksdb::Snapshot<'db>,
    /// Sequence the snapshot reflects: every commit up to it and none after.
    start_seq: u64,
    /// Key of this transaction in the committer's `active`/`writers` maps;
    /// at most `start_seq`, so it protects all history the checks need.
    registered: u64,
    snapshot_commit_sequence: Option<u64>,
    writes: BTreeMap<Key, Option<Vec<u8>>>,
    /// Full-text posting puts of the online build (`put_posting`): written
    /// at commit after `writes`, invisible to this transaction's reads, and
    /// never in the conflict history (like every posting key).
    postings: Vec<(Vec<u8>, Vec<u8>)>,
    /// Key ranges `[from, to)` deleted at commit before `writes`, by the drop
    /// of a full-text or vector index (`delete_index_range`); invisible to this
    /// transaction's reads and never in the conflict history.
    range_deletes: Vec<(Cf, Vec<u8>, Vec<u8>)>,
    depends: BTreeSet<Key>,
    /// Range dependencies recorded by `scan_prefix_for_update`: (cf, prefix)
    /// pairs such that a write landing anywhere under that prefix, by a
    /// transaction that commits first, conflicts this one — including a key
    /// that did not exist yet when this transaction scanned (a phantom).
    depends_prefix: BTreeSet<Key>,
    done: bool,
    /// Registered in the committer's writer set (first write or dependency).
    writer: bool,
    estimated_bytes: usize,
    pub(crate) replicated_ids: bool,
    pub(crate) used_standalone_ids: bool,
    replication_valid: bool,
    /// Full-text statistics staged by this transaction's writes.
    pub(crate) fulltext: crate::fulltext::Delta,
    /// Point reads of the node and primary-key families skip the block cache
    /// (see [`Txn::set_cold_reads`]).
    cold_reads: bool,
    /// A vector index was declared: its column family exists from this commit on.
    pub(crate) vector_format: bool,
    pub(crate) changes: Changes,
    /// What others wait for until this transaction ends (`crate::intents`).
    claim: Option<Claim<'db>>,
}

impl Database {
    #[cfg(any(test, feature = "test-fault-injection"))]
    #[doc(hidden)]
    pub fn inject_unknown_result_after_next_write(&self, error: StoreError) {
        self.committer.lock().fail_after_write = Some(error);
    }

    /// Latest durable per-store commit sequence. Missing legacy metadata is
    /// untracked until the first successful write; reads never create a marker.
    /// A store with an uncertain write result is untracked until reopen.
    pub fn commit_sequence(&self) -> Option<u64> {
        let st = self.committer.lock();
        (st.tracked && !st.unknown_write).then_some(st.seq)
    }

    pub fn begin(&self) -> Txn<'_> {
        let mut st = self.committer.lock();
        let registered = st.seq;
        let healthy = !st.unknown_write;
        let mut tracked = st.tracked;
        *st.active.entry(registered).or_insert(0) += 1;
        // Taken under the lock, so no group starts or publishes meanwhile. A
        // group being written may already be visible: its own sequence marker
        // then says which commits the snapshot holds.
        let snapshot = self.db.snapshot();
        let in_flight = st.writing;
        drop(st);
        let mut start_seq = registered;
        if in_flight {
            match self
                .cf("meta")
                .and_then(|meta| Ok(snapshot.get_pinned_cf(&meta, COMMIT_SEQUENCE_KEY)?))
            {
                Ok(Some(marker)) if marker.len() == 9 && marker[0] == 1 => {
                    let visible = u64::from_be_bytes(marker[1..].try_into().expect("length"));
                    start_seq = start_seq.max(visible);
                    tracked = true;
                }
                Ok(None) => {}
                // Unreadable: claim nothing; conflict checks stay conservative.
                _ => tracked = false,
            }
        }
        Txn {
            db: self,
            snapshot,
            start_seq,
            registered,
            snapshot_commit_sequence: (tracked && healthy).then_some(start_seq),
            writes: BTreeMap::new(),
            postings: Vec::new(),
            range_deletes: Vec::new(),
            vector_format: false,
            depends: BTreeSet::new(),
            depends_prefix: BTreeSet::new(),
            done: false,
            writer: false,
            estimated_bytes: 0,
            replicated_ids: false,
            used_standalone_ids: false,
            replication_valid: true,
            fulltext: Default::default(),
            cold_reads: false,
            changes: Changes::default(),
            claim: None,
        }
    }
}

/// The formats a commit is the first to need. Their markers are made once nothing but the write
/// itself can stop it: a commit that is refused must not shut out the versions before them.
struct NewFormats {
    temporal: bool,
    extended_index: bool,
}

impl NewFormats {
    /// Durable when it returns, so before the first row or catalog of the format. The caller
    /// holds the committer lock.
    fn mark(&self, db: &Database) -> Result<(), StoreError> {
        if self.temporal {
            db.ensure_temporal_format_locked()?;
        }
        if self.extended_index {
            db.ensure_extended_index_format_locked()?;
        }
        Ok(())
    }
}

impl<'db> Txn<'db> {
    /// What was written since the last call.
    pub fn take_changes(&mut self) -> Changes {
        std::mem::take(&mut self.changes)
    }

    /// Counts what other transactions of the same query wrote as this one's.
    pub fn add_changes(&mut self, other: &Changes) {
        self.changes.add(other);
    }

    /// Opt into staged ID counters before any mutation or standalone allocation.
    /// Replicated writes must be prepared, never committed directly.
    pub fn with_replicated_ids(mut self) -> Self {
        self.replication_valid &= self.writes.is_empty() && !self.used_standalone_ids;
        self.replicated_ids = true;
        self
    }

    pub fn database(&self) -> &'db Database {
        self.db
    }

    /// Durable sequence captured with this transaction's snapshot at begin.
    /// Pending writes and later commits do not change it.
    pub fn snapshot_commit_sequence(&self) -> Option<u64> {
        self.snapshot_commit_sequence
    }

    pub(crate) fn has_relationship_index_format(&self) -> bool {
        self.db.has_relationship_index_format()
    }

    pub(crate) fn has_typed_property_format(&self) -> bool {
        self.db.has_typed_property_format()
    }

    /// Conservative O(1) overlay/dependency estimate, excluding RocksDB internals.
    pub fn estimated_memory_bytes(&self) -> usize {
        self.estimated_bytes
    }

    /// While on, point reads of the `node` and `pk` families (`get`, `with_get`,
    /// `with_multi_get`) leave the block cache as they found it: blocks already cached
    /// are used, blocks read from disk are not inserted. A bulk write that merges
    /// thousands of nodes by key reads every one of them once, and would otherwise
    /// push out what queries keep hot. Answers do not change: the write overlay and
    /// the snapshot decide them, not the cache. Returns the previous setting.
    pub fn set_cold_reads(&mut self, on: bool) -> bool {
        std::mem::replace(&mut self.cold_reads, on)
    }

    fn cold(&self, cf: Cf) -> bool {
        self.cold_reads && matches!(cf, Cf::Node | Cf::Pk)
    }

    /// The catalog of this snapshot. Every query asks for it and it seldom changes, so it is
    /// decoded again only when its stored bytes are not those of the last one.
    pub fn catalog(&self) -> Result<Arc<Catalog>, StoreError> {
        self.with_get(Cf::Meta, crate::graph::CATALOG_KEY, |stored| {
            let stored = stored.unwrap_or_default();
            let last = || self.db.catalog.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((_, catalog)) = last().as_ref().filter(|(bytes, _)| bytes == stored) {
                return Ok(Arc::clone(catalog));
            }
            let catalog = Arc::new(match stored {
                [] => Catalog {
                    version: 0,
                    node_types: vec![],
                    edge_types: vec![],
                    streams: vec![],
                    virtual_source: None,
                },
                _ => serde_json::from_slice(stored)
                    .map_err(|e| StoreError::Catalog(e.to_string()))?,
            });
            *last() = Some((stored.to_vec(), Arc::clone(&catalog)));
            Ok(catalog)
        })
    }

    pub fn get(&self, cf: Cf, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        self.with_get(cf, key, |value| Ok(value.map(<[u8]>::to_vec)))
    }

    /// Whether `key` holds a value, like [`Self::get`], but without filling the block
    /// cache: a maintenance pass that checks every key once (the orphan scan) must not
    /// evict the blocks queries keep hot.
    pub fn exists_uncached(&self, cf: Cf, key: &[u8]) -> Result<bool, StoreError> {
        if let Some(v) = self.writes.get(&(cf, key.to_vec())) {
            return Ok(v.is_some());
        }
        let mut options = rocksdb::ReadOptions::default();
        options.fill_cache(false);
        Ok(self
            .snapshot
            .get_pinned_cf_opt(&self.db.cf(cf.name())?, key, options)?
            .is_some())
    }

    /// Visit one value without copying it before the caller can account for
    /// decoding. Pending writes (including deletes) take precedence over the
    /// transaction's pinned RocksDB snapshot.
    pub fn with_get<E: From<StoreError>, R>(
        &self,
        cf: Cf,
        key: &[u8],
        visit: impl FnOnce(Option<&[u8]>) -> Result<R, E>,
    ) -> Result<R, E> {
        if !self.writes.is_empty() {
            if let Some(value) = self.writes.get(&(cf, key.to_vec())) {
                return visit(value.as_deref());
            }
        }
        let record = matches!(cf, Cf::Node | Cf::Acl)
            .then(|| self.record(cf, key))
            .flatten();
        if let Some((records, seq, at)) = record {
            if let Some(row) = records.get(at, seq) {
                // In debug builds every test looks for a write path that did not `forget`.
                #[cfg(debug_assertions)]
                assert_eq!(
                    row.as_deref(),
                    self.snapshot
                        .get_pinned_cf(&self.db.cf(cf.name())?, key)
                        .map_err(StoreError::from)?
                        .as_deref(),
                    "a stale {cf:?} row in memory"
                );
                return visit(row.as_deref());
            }
        }
        let value = if self.cold(cf) {
            let mut options = rocksdb::ReadOptions::default();
            options.fill_cache(false);
            self.snapshot
                .get_pinned_cf_opt(&self.db.cf(cf.name())?, key, options)
        } else {
            self.snapshot.get_pinned_cf(&self.db.cf(cf.name())?, key)
        }
        .map_err(StoreError::from)?;
        if let Some((records, seq, key)) = record {
            if value
                .as_ref()
                .is_none_or(|row| row.len() <= records.longest())
            {
                records.put(key, seq, value.as_deref().map(Into::into));
            }
        }
        visit(value.as_deref())
    }

    /// [`Self::with_get`] for each of `ids` in order. The rows no record holds are read in one call.
    pub fn with_node_rows<E: From<StoreError>>(
        &self,
        ids: &[u64],
        mut visit: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E> {
        // The commits a snapshot holds do not depend on the key.
        let known = self
            .record(Cf::Node, &[0; 8])
            .filter(|_| self.writes.is_empty());
        let Some((records, seq, _)) = known else {
            return ids.iter().enumerate().try_for_each(|(i, id)| {
                self.with_get(Cf::Node, &id.to_be_bytes(), |row| visit(i, row))
            });
        };
        let kept: Vec<_> = ids
            .iter()
            .map(|id| records.get((*id, Cf::Node, 0), seq))
            .collect();
        let missing: Vec<[u8; 8]> = ids
            .iter()
            .zip(&kept)
            .filter(|(_, row)| row.is_none())
            .map(|(id, _)| id.to_be_bytes())
            .collect();
        let mut read = if missing.is_empty() {
            vec![]
        } else {
            let mut options = rocksdb::ReadOptions::default();
            options.set_snapshot(&self.snapshot);
            self.db.db.batched_multi_get_cf_opt(
                &self.db.cf(Cf::Node.name())?,
                &missing,
                missing.is_sorted(),
                &options,
            )
        }
        .into_iter();
        for (i, row) in kept.into_iter().enumerate() {
            if let Some(row) = row {
                visit(i, row.as_deref())?;
                continue;
            }
            let row = read
                .next()
                .expect("one result per key")
                .map_err(StoreError::from)?;
            if row
                .as_ref()
                .is_none_or(|row| row.len() <= records.longest())
            {
                records.put((ids[i], Cf::Node, 0), seq, row.as_deref().map(Into::into));
            }
            visit(i, row.as_deref())?;
        }
        Ok(())
    }

    /// Where this snapshot's committed rows under `key` are kept, with its commit sequence:
    /// nowhere when the store cannot say which commits the snapshot holds.
    fn record(&self, cf: Cf, key: &[u8]) -> Option<(&'db Records, u64, RecordKey)> {
        let seq = self.snapshot_commit_sequence.filter(|_| !self.cold(cf))?;
        Some((&self.db.records, seq, record_key(cf, key)?))
    }

    /// What [`Self::keep_acl_page`] kept for the ids from `lo`, when it is what this
    /// transaction would read.
    pub(crate) fn acl_page(&self, lo: u64, documents: bool) -> Option<std::sync::Arc<[u8]>> {
        let (records, seq, _) = self
            .record(Cf::Acl, &lo.to_be_bytes())
            .filter(|_| self.writes.is_empty() && lo.is_multiple_of(ACL_PAGE))?;
        records.get(acl_page_key(lo, documents), seq).flatten()
    }

    /// Keep what was read of the [`ACL_PAGE`] ids from `lo`, for later snapshots too.
    pub(crate) fn keep_acl_page(&self, lo: u64, documents: bool, page: &[u8]) {
        if let Some((records, seq, _)) = self
            .record(Cf::Acl, &lo.to_be_bytes())
            .filter(|_| self.writes.is_empty() && lo.is_multiple_of(ACL_PAGE))
        {
            records.put(acl_page_key(lo, documents), seq, Some(page.into()));
        }
    }

    /// The `cf` (`Out` or `In`) keys under `prefix`, a node id and maybe a relationship type:
    /// [`Self::visit_prefix`] without the values, from memory when the same list was read to
    /// its end before.
    pub(crate) fn visit_adjacency<E: From<StoreError>>(
        &self,
        cf: Cf,
        prefix: &[u8],
        mut visit: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let known = self.record(cf, prefix);
        let Some((records, seq, record)) = known.filter(|_| !self.staged_under(cf, prefix)) else {
            return self.visit_prefix(cf, prefix, |key, _| visit(key));
        };
        const KEY: usize = crate::relationship_index::EDGE_KEY_BYTES;
        if let Some(Some(list)) = records.get(record, seq) {
            #[cfg(debug_assertions)]
            {
                let mut stored = Vec::new();
                self.visit_prefix::<StoreError>(cf, prefix, |key, _| {
                    stored.extend_from_slice(&key[prefix.len()..]);
                    Ok(())
                })?;
                assert_eq!(*list, *stored, "a stale {cf:?} list in memory");
            }
            let mut key = [0; KEY];
            key[..prefix.len()].copy_from_slice(prefix);
            for rest in list.chunks_exact(KEY - prefix.len()) {
                key[prefix.len()..].copy_from_slice(rest);
                visit(&key)?;
            }
            return Ok(());
        }
        // Copied while the caller visits, so a caller that stops early reads nothing more.
        let mut list = Some(Vec::new());
        let longest = records.longest();
        self.visit_prefix(cf, prefix, |key, _| {
            list = list
                .take()
                .filter(|list| key.len() == KEY && list.len() + KEY <= longest)
                .map(|mut list| {
                    list.extend_from_slice(&key[prefix.len()..]);
                    list
                });
            visit(key)
        })?;
        if let Some(list) = list {
            records.put(record, seq, Some(list.into()));
        }
        Ok(())
    }

    /// Whether this transaction changed anything that is not committed.
    pub fn has_writes(&self) -> bool {
        !self.writes.is_empty()
    }

    fn staged_under(&self, cf: Cf, prefix: &[u8]) -> bool {
        let staged = |((family, key), _): (&Key, _)| *family == cf && key.starts_with(prefix);
        !self.writes.is_empty()
            && self
                .writes
                .range((cf, prefix.to_vec())..)
                .next()
                .is_some_and(staged)
    }

    /// Reads the lists of `prefixes`, all of one length, that are not in memory and leaves
    /// there those of up to `limit` keys, for the visits that follow: an iterator for them all
    /// instead of one each. `seen` gets the keys of each, without the prefix.
    pub(crate) fn adjacency_ahead(
        &self,
        cf: Cf,
        prefixes: &[Vec<u8>],
        limit: usize,
        seen: &mut dyn FnMut(&[u8]),
    ) -> Result<(), StoreError> {
        const KEY: usize = crate::relationship_index::EDGE_KEY_BYTES;
        let mut wanted = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            let known = self.record(cf, prefix);
            let Some((records, seq, record)) = known.filter(|_| self.writes.is_empty()) else {
                return Ok(());
            };
            match records.get(record, seq) {
                Some(Some(list)) => seen(&list),
                _ => wanted.push((prefix, record)),
            }
        }
        // One is read as well by its visit.
        if wanted.len() < 2 {
            return Ok(());
        }
        wanted.sort_unstable_by_key(|(prefix, _)| *prefix);
        wanted.dedup_by_key(|(prefix, _)| *prefix);
        let (records, seq) = match self.record(cf, wanted[0].0) {
            Some((records, seq, _)) => (records, seq),
            None => return Ok(()),
        };
        let mut options = rocksdb::ReadOptions::default();
        if let Some(upper) = prefix_end(wanted[wanted.len() - 1].0) {
            options.set_iterate_upper_bound(upper);
        }
        // Relationships deleted a moment ago are still passed one by one.
        options.set_max_skippable_internal_keys(8 * limit as u64);
        let mut disk = self
            .snapshot
            .raw_iterator_cf_opt(&self.db.cf(cf.name())?, options);
        let mut list = Vec::new();
        for (prefix, record) in wanted {
            disk.seek(prefix);
            list.clear();
            let most = limit * (KEY - prefix.len());
            let mut whole = true;
            while let Some(key) = disk.key().filter(|key| key.starts_with(prefix)) {
                whole = key.len() == KEY && list.len() < most;
                if !whole {
                    break;
                }
                list.extend_from_slice(&key[prefix.len()..]);
                disk.next();
            }
            match disk.status() {
                Ok(()) if whole => {
                    seen(&list);
                    records.put(record, seq, Some(list.as_slice().into()));
                }
                Ok(()) => {}
                Err(error) if error.kind() == rocksdb::ErrorKind::Incomplete => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// The keys [`Self::visit_adjacency`] visits, in order and without their `prefix`, when
    /// they are in memory or few enough to be read and kept there. `None`: look for the one
    /// wanted instead (a long list, one this transaction changed, one just emptied).
    pub(crate) fn short_adjacency(
        &self,
        cf: Cf,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Option<std::sync::Arc<[u8]>>, StoreError> {
        const KEY: usize = crate::relationship_index::EDGE_KEY_BYTES;
        let known = self.record(cf, prefix);
        let Some((records, seq, record)) = known.filter(|_| !self.staged_under(cf, prefix)) else {
            return Ok(None);
        };
        if let Some(Some(list)) = records.get(record, seq) {
            return Ok(Some(list));
        }
        let mut options = rocksdb::ReadOptions::default();
        if let Some(upper) = prefix_end(prefix) {
            options.set_iterate_upper_bound(upper);
        }
        // Relationships deleted a moment ago are still passed one by one.
        options.set_max_skippable_internal_keys(8 * limit as u64);
        let mut disk = self
            .snapshot
            .raw_iterator_cf_opt(&self.db.cf(cf.name())?, options);
        disk.seek(prefix);
        let mut list = Vec::new();
        while let Some(key) = disk.key().filter(|key| key.starts_with(prefix)) {
            if key.len() != KEY || list.len() == limit * (KEY - prefix.len()) {
                return Ok(None);
            }
            list.extend_from_slice(&key[prefix.len()..]);
            disk.next();
        }
        match disk.status() {
            Ok(()) => {}
            Err(error) if error.kind() == rocksdb::ErrorKind::Incomplete => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let list: std::sync::Arc<[u8]> = list.into();
        if list.len() <= records.longest() {
            records.put(record, seq, Some(list.clone()));
        }
        Ok(Some(list))
    }

    /// A reader of `cf` for keys asked in ascending order (an ACL row per node of a label
    /// scan): one iterator moving forward instead of a point read per key, with the same
    /// answers as [`Self::with_get`].
    pub fn sorted_reader(&self, cf: Cf) -> Result<SortedReader<'_, 'db>, StoreError> {
        let mut options = rocksdb::ReadOptions::default();
        options.fill_cache(false);
        let place = self.db.readahead.take(&mut options);
        Ok(SortedReader {
            _place: place,
            txn: self,
            cf,
            disk: self
                .snapshot
                .raw_iterator_cf_opt(&self.db.cf(cf.name())?, options),
            last: None,
        })
    }

    /// [`Self::sorted_reader`] for keys that may be far apart (the owners of an edge scan):
    /// through the block cache, with no fixed readahead per seek.
    pub fn sparse_reader(&self, cf: Cf) -> Result<SortedReader<'_, 'db>, StoreError> {
        Ok(SortedReader {
            _place: None,
            txn: self,
            cf,
            disk: self.snapshot.raw_iterator_cf(&self.db.cf(cf.name())?),
            last: None,
        })
    }

    /// Read many keys of one family in one batched RocksDB call, with exactly
    /// the semantics of `with_get` per key: a pending write or delete wins
    /// over the pinned snapshot. `visit` gets each key's index and value, in
    /// input order. `sorted` promises the keys ascend bytewise (a speed hint
    /// RocksDB relies on).
    pub fn with_multi_get<E: From<StoreError>>(
        &self,
        cf: Cf,
        keys: &[impl AsRef<[u8]>],
        sorted: bool,
        mut visit: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E> {
        debug_assert!(
            !sorted || keys.windows(2).all(|w| w[0].as_ref() <= w[1].as_ref()),
            "with_multi_get: keys promised sorted"
        );
        let overlay: Vec<Option<&Option<Vec<u8>>>> = if self.writes.is_empty() {
            vec![None; keys.len()]
        } else {
            keys.iter()
                .map(|k| self.writes.get(&(cf, k.as_ref().to_vec())))
                .collect()
        };
        // Keys the overlay does not answer, in input order (still ascending
        // when the input is).
        let disk_keys: Vec<&[u8]> = keys
            .iter()
            .zip(&overlay)
            .filter(|(_, o)| o.is_none())
            .map(|(k, _)| k.as_ref())
            .collect();
        let mut options = rocksdb::ReadOptions::default();
        options.set_snapshot(&self.snapshot);
        options.fill_cache(!self.cold(cf));
        let mut disk = self
            .db
            .db
            .batched_multi_get_cf_opt(&self.db.cf(cf.name())?, disk_keys, sorted, &options)
            .into_iter();
        for (i, hit) in overlay.into_iter().enumerate() {
            match hit {
                Some(value) => visit(i, value.as_deref())?,
                None => {
                    let value = disk
                        .next()
                        .expect("one result per key")
                        .map_err(StoreError::from)?;
                    visit(i, value.as_deref())?
                }
            }
        }
        Ok(())
    }

    /// Join the committer's writer set before the first write or dependency,
    /// so conflict history this transaction needs is kept past the cap.
    fn touch(&mut self) {
        if !self.writer {
            self.writer = true;
            *self
                .db
                .committer
                .lock()
                .writers
                .entry(self.registered)
                .or_insert(0) += 1;
        }
    }

    /// Record a point dependency without reading the key.
    pub fn depend(&mut self, cf: Cf, key: &[u8]) {
        self.touch();
        if self.depends.insert((cf, key.to_vec())) {
            self.estimated_bytes = self.estimated_bytes.saturating_add(128 + key.len());
        }
    }

    pub fn get_for_update(&mut self, cf: Cf, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        self.touch();
        if self.depends.insert((cf, key.to_vec())) {
            self.estimated_bytes = self.estimated_bytes.saturating_add(128 + key.len());
        }
        self.get(cf, key)
    }

    pub fn put(&mut self, cf: Cf, key: Vec<u8>, value: Vec<u8>) {
        self.stage(cf, key, Some(value));
    }

    pub fn delete(&mut self, cf: Cf, key: Vec<u8>) {
        self.stage(cf, key, None);
    }

    /// A blind posting put that skips the ordered overlay: no read of this
    /// transaction sees it. For a builder that writes each posting once and
    /// never reads one back; the posting's document key, read for update
    /// and written with `put`, is what conflicts.
    pub(crate) fn put_posting(&mut self, key: Vec<u8>, value: Vec<u8>) {
        debug_assert!(crate::fulltext::is_posting_key(Cf::Idx, &key));
        self.touch();
        self.estimated_bytes = self
            .estimated_bytes
            .saturating_add(48 + key.len() + value.len());
        self.postings.push((key, value));
    }

    /// Delete every key of `cf` in `[from, to)` with one range tombstone. No writer conflicts
    /// with it: only for a dropped full-text or vector index id, which nothing writes any more,
    /// and for a dropped index of a replica, which has one writer.
    pub(crate) fn delete_index_range(&mut self, cf: Cf, from: Vec<u8>, to: Vec<u8>) {
        debug_assert!(matches!(cf, Cf::Idx | Cf::VectorIdx));
        self.touch();
        self.range_deletes.push((cf, from, to));
    }

    fn stage(&mut self, cf: Cf, key: Vec<u8>, value: Option<Vec<u8>>) {
        // A writer that began before the first relationship index must conflict
        // with its declaration even though no index family existed at the time.
        if cf == Cf::Out && !self.has_relationship_index_format() {
            self.depend(Cf::Meta, crate::graph::CATALOG_KEY);
        }
        self.touch();
        let bytes = value.as_ref().map_or(0, Vec::len);
        let key_bytes = key.len();
        match self.writes.insert((cf, key), value) {
            Some(old) => {
                self.estimated_bytes = self
                    .estimated_bytes
                    .saturating_sub(old.as_ref().map_or(0, Vec::len))
                    .saturating_add(bytes);
            }
            None => {
                self.estimated_bytes = self
                    .estimated_bytes
                    .saturating_add(192 + key_bytes)
                    .saturating_add(bytes);
            }
        }
    }
    pub(crate) fn depend_prefix(&mut self, cf: Cf, prefix: &[u8]) {
        self.touch();
        if self.depends_prefix.insert((cf, prefix.to_vec())) {
            self.estimated_bytes = self.estimated_bytes.saturating_add(128 + prefix.len());
        }
    }

    /// Visit one prefix in key order, merging the snapshot with this
    /// transaction's overlay without copying/materializing all stored values.
    /// Callback errors stop the scan immediately. This is a snapshot read,
    /// not a serializable range dependency.
    pub fn visit_prefix<E: From<StoreError>>(
        &self,
        cf: Cf,
        prefix: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        self.visit_matching(
            cf,
            prefix,
            prefix_end(prefix),
            |key| key.starts_with(prefix),
            false,
            visit,
        )
    }

    /// Stream a half-open key range, including this snapshot's pending writes.
    pub fn visit_range<E: From<StoreError>>(
        &self,
        cf: Cf,
        lo: &[u8],
        hi: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        if lo >= hi {
            return Ok(());
        }
        self.visit_matching(cf, lo, Some(hi.to_vec()), |key| key < hi, false, visit)
    }

    /// [`Self::visit_range`] that never fills the block cache, not even with its first
    /// keys: for one long scan split over many short ranges.
    pub fn visit_range_uncached<E: From<StoreError>>(
        &self,
        cf: Cf,
        lo: &[u8],
        hi: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        if lo >= hi {
            return Ok(());
        }
        self.visit_matching(cf, lo, Some(hi.to_vec()), |key| key < hi, true, visit)
    }

    /// Stream every key of a family from `lo` (inclusive) to its end.
    pub fn visit_from<E: From<StoreError>>(
        &self,
        cf: Cf,
        lo: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        self.visit_matching(cf, lo, None, |_| true, false, visit)
    }

    fn visit_matching<E: From<StoreError>>(
        &self,
        cf: Cf,
        lo: &[u8],
        upper: Option<Vec<u8>>,
        in_range: impl Fn(&[u8]) -> bool,
        uncached: bool,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        // An upper bound stops RocksDB at the end of the range instead of
        // skipping every newer, snapshot-invisible key past it (concurrent
        // writers make that skip grow with the write rate).
        let handle = self.db.cf(cf.name())?;
        let mut _place = None;
        let mut iterator = |long: bool| {
            let mut options = rocksdb::ReadOptions::default();
            if let Some(upper) = &upper {
                options.set_iterate_upper_bound(upper.clone());
            }
            if long {
                // A long scan (a label, every edge) reads each block once: keeping it out
                // of the block cache leaves the cache to the hot point reads and keeps
                // process memory flat; the OS page cache and readahead serve the scan.
                options.fill_cache(false);
                _place = self.db.readahead.take(&mut options);
            }
            self.snapshot.raw_iterator_cf_opt(&handle, options)
        };
        let mut disk = iterator(uncached);
        disk.seek(lo);
        let mut read = 0_usize;
        let mut overlay = self
            .writes
            .range((cf, lo.to_vec())..)
            .take_while(|((family, key), _)| *family == cf && in_range(key))
            .peekable();
        loop {
            disk.status().map_err(StoreError::from)?;
            read += 1;
            if read == LONG_SCAN_KEYS && !uncached {
                if let Some(key) = disk.key().map(<[u8]>::to_vec) {
                    disk = iterator(true);
                    disk.seek(&key);
                    disk.status().map_err(StoreError::from)?;
                }
            }
            let disk_key = disk.key().filter(|key| in_range(key));
            let staged = overlay.peek();
            match (disk_key, staged) {
                (None, None) => break,
                (Some(key), Some(((_, staged_key), _))) if key < staged_key.as_slice() => {
                    visit(key, disk.value().expect("valid iterator"))?;
                    disk.next();
                }
                (Some(key), None) => {
                    visit(key, disk.value().expect("valid iterator"))?;
                    disk.next();
                }
                (key, Some(((_, staged_key), value))) => {
                    let replace = key == Some(staged_key.as_slice());
                    if let Some(value) = value {
                        visit(staged_key, value)?;
                    }
                    overlay.next();
                    if replace {
                        disk.next();
                    }
                }
            }
        }
        Ok(())
    }

    /// The keys of `[lo, hi)`, pending writes included, in key order or, with `back`, from the
    /// last to the first. For a read that ends after a few keys, or that merges several.
    pub fn walk_keys(
        &self,
        cf: Cf,
        lo: &[u8],
        hi: &[u8],
        back: bool,
    ) -> Result<KeyWalk<'_>, StoreError> {
        let mut options = rocksdb::ReadOptions::default();
        options.set_iterate_lower_bound(lo);
        options.set_iterate_upper_bound(hi);
        let mut disk = self
            .snapshot
            .raw_iterator_cf_opt(&self.db.cf(cf.name())?, options);
        // A map refuses a range that ends before it starts.
        let bounds = (cf, lo.to_vec())..(cf, hi.max(lo).to_vec());
        let staged = self
            .writes
            .range(bounds)
            .map(|((_, k), v)| (k, v.is_some()));
        let staged: StagedKeys<'_> = if back {
            disk.seek_to_last();
            Box::new(staged.rev())
        } else {
            disk.seek_to_first();
            Box::new(staged)
        };
        Ok(KeyWalk {
            disk,
            staged: staged.peekable(),
            back,
        })
    }

    /// Stream a prefix while tracking concurrent inserts, updates and deletes.
    pub fn visit_prefix_for_update<E: From<StoreError>>(
        &mut self,
        cf: Cf,
        prefix: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        self.depend_prefix(cf, prefix);
        self.visit_prefix(cf, prefix, visit)
    }

    // The pair-of-byte-vectors return type is the brief's required interface
    // (spec 1.4); factoring it into a named alias is not worth doing for one
    // call site, so the complexity lint is silenced locally instead.
    #[allow(clippy::type_complexity)]
    pub fn scan_prefix(
        &self,
        cf: Cf,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError> {
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let handle = self.db.cf(cf.name())?;
        let mode = rocksdb::IteratorMode::From(prefix, rocksdb::Direction::Forward);
        let mut options = rocksdb::ReadOptions::default();
        if let Some(upper) = prefix_end(prefix) {
            options.set_iterate_upper_bound(upper);
        }
        for item in self.snapshot.iterator_cf_opt(&handle, options, mode) {
            let (k, v) = item?;
            if !k.starts_with(prefix) {
                break;
            }
            merged.insert(k.to_vec(), Some(v.to_vec()));
        }
        for ((c, k), v) in self.writes.range((cf, prefix.to_vec())..) {
            if *c != cf || !k.starts_with(prefix) {
                break;
            }
            merged.insert(k.clone(), v.clone());
        }
        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect())
    }

    /// Reads the half-open key range from this transaction's snapshot and
    /// applies its pending writes and deletes in key order.
    #[allow(clippy::type_complexity)]
    pub fn scan_range(
        &self,
        cf: Cf,
        lo: &[u8],
        hi: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError> {
        if lo >= hi {
            return Ok(Vec::new());
        }

        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let handle = self.db.cf(cf.name())?;
        let mut options = rocksdb::ReadOptions::default();
        options.set_iterate_upper_bound(hi);
        let mode = rocksdb::IteratorMode::From(lo, rocksdb::Direction::Forward);
        for item in self.snapshot.iterator_cf_opt(&handle, options, mode) {
            let (key, value) = item?;
            merged.insert(key.to_vec(), Some(value.to_vec()));
        }
        for ((_, key), value) in self.writes.range((cf, lo.to_vec())..(cf, hi.to_vec())) {
            merged.insert(key.clone(), value.clone());
        }
        Ok(merged
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .collect())
    }

    /// A range read that is also a dependency: unlike `scan_prefix`, a key
    /// under `prefix` written by a transaction that commits first makes this
    /// one conflict — even a key this snapshot never saw, because it did not
    /// exist yet (a phantom). Callers that scan a range to decide what to
    /// delete or fold over, and need that decision to still hold at commit
    /// time, should use this or `visit_prefix_for_update` instead of a plain
    /// `scan_prefix`.
    #[allow(clippy::type_complexity)]
    pub fn scan_prefix_for_update(
        &mut self,
        cf: Cf,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError> {
        self.depend_prefix(cf, prefix);
        self.scan_prefix(cf, prefix)
    }

    fn has_conflict(&self, st: &CommitState) -> bool {
        self.conflicts_on(st, |_| true)
    }

    /// [`Self::has_conflict`], looking only at the staged keys of the families `counts` names.
    fn conflicts_on(&self, st: &CommitState, counts: impl Fn(Cf) -> bool) -> bool {
        let start = self.start_seq;
        let touched_anything = !self.writes.is_empty()
            || !self.postings.is_empty()
            || !self.range_deletes.is_empty()
            || !self.depends.is_empty()
            || !self.depends_prefix.is_empty();
        // A transaction old enough to predate `pruned_through` can no longer
        // be checked precisely — some eviction (safe or not) or a poison
        // recovery might have removed the one entry that mattered — so fail
        // it closed rather than silently skip the check. Cheap and broad,
        // so it runs before the precise per-key scan.
        (touched_anything && start < st.pruned_through)
            || self
                .writes
                .keys()
                .filter(|(cf, key)| counts(*cf) && !is_posting_key(*cf, key))
                .chain(self.depends.iter())
                .any(|k| st.last_write.get(k).is_some_and(|&s| s > start))
            || self.depends_prefix.iter().any(|(cf, prefix)| {
                st.last_write
                    .range((*cf, prefix.clone())..)
                    .take_while(|((c, k), _)| c == cf && k.starts_with(prefix))
                    .any(|(_, &s)| s > start)
            })
    }

    /// Claims what this transaction wrote and depends on, so that others which claim too
    /// wait for it to end. True: it may be answered, and its commit then loses only to a
    /// writer that claims nothing. False: another transaction holds one of the keys, or
    /// changed one since this snapshot. Commit all the same, or [`Self::restart`].
    pub fn claim(&mut self) -> bool {
        if self.writes.len() + self.depends.len() > MAX_CLAIMED_KEYS {
            self.claim = None;
            return true;
        }
        let wanted = self.wanted();
        let held = self
            .claim
            .as_mut()
            .is_some_and(|claim| claim.extend(&wanted));
        if !held {
            // Out of every queue before joining again: a holder never waits.
            self.claim = None;
            self.claim = Some(self.db.intents.join(wanted));
        }
        if !self.claim.as_ref().is_some_and(Claim::holds) {
            return false;
        }
        // The other keys follow these; the commit looks at all of them.
        let decides = |cf| CLAIMED.contains(&cf);
        let st = self.db.committer.lock();
        st.assigned == self.start_seq || !self.conflicts_on(&st, decides)
    }

    /// After [`Self::claim`] said no: drops what was staged, waits for the turn of this
    /// transaction until `end` or until `gone`, and begins it again on a fresh snapshot.
    /// Without its turn it begins with no claim.
    pub fn restart(mut self, end: std::time::Instant, gone: &dyn Fn() -> bool) -> Txn<'db> {
        let (db, claim) = (self.db, self.claim.take());
        drop(self);
        let claim = claim.and_then(|mut claim| claim.wait(end, gone).then_some(claim));
        let mut txn = db.begin();
        txn.claim = claim;
        txn
    }

    /// The statement was answered: a client that does not end its transaction soon no
    /// longer makes others wait, and one that did not get its turn leaves the line.
    pub fn answered(&mut self) {
        self.claim = self.claim.take().filter(Claim::holds);
        if let Some(claim) = &self.claim {
            claim.idle();
        }
    }

    /// The keys that decide a conflict between two transactions. A row's index, label and
    /// adjacency entries follow its node key. In `Meta` every writer depends on the catalog,
    /// with the others, and a schema change writes it, alone.
    fn wanted(&self) -> Wanted {
        use std::hash::{Hash, Hasher};
        let hash = |prefix: bool, key: &Key| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            (prefix, key).hash(&mut hasher);
            hasher.finish()
        };
        let mut wanted = Wanted::default();
        for key in &self.depends {
            wanted.insert(hash(false, key), self.writes.contains_key(key));
        }
        for prefix in &self.depends_prefix {
            let writes = self.staged_under(prefix.0, &prefix.1);
            wanted.insert(hash(true, prefix), writes);
        }
        for family in CLAIMED {
            let staged = self.writes.range((family, Vec::new())..);
            for (key, _) in staged.take_while(|((cf, _), _)| *cf == family) {
                wanted.insert(hash(false, key), true);
            }
        }
        wanted
    }

    /// Move trusted overlay mutations into a canonical entry after MVCC validation.
    /// No local write or network operation occurs. The leader must serialize the
    /// interval between preparation and quorum/apply; revision CAS rejects stale entries.
    pub fn prepare_replication(
        mut self,
        limits: crate::replicated_apply::ApplyLimits,
    ) -> Result<Option<crate::replicated_apply::Batch>, crate::replicated_apply::ApplyError> {
        use crate::replicated_apply::{ApplyError, Batch, Mutation};
        if self.db.has_typed_property_format() {
            return Err(ApplyError::Invalid(
                "typed properties require standalone storage",
            ));
        }
        if self.db.has_relationship_index_format() {
            return Err(ApplyError::Invalid(
                "relationship indexes require standalone storage",
            ));
        }
        if self.db.has_vector_index_format() || self.vector_format {
            return Err(ApplyError::Invalid(
                "vector indexes require standalone storage",
            ));
        }
        if self.db.committer.lock().unknown_write {
            return Err(ApplyError::Invalid(
                "uncertain storage write requires reopen",
            ));
        }
        if !self.replicated_ids || !self.replication_valid {
            return Err(ApplyError::Invalid(
                "replicated IDs must be enabled before writes",
            ));
        }
        if !self.postings.is_empty() || !self.range_deletes.is_empty() {
            return Err(ApplyError::Invalid(
                "full-text builds require standalone storage",
            ));
        }
        if self.writes.is_empty() {
            return Ok(None);
        }
        let current = crate::replicated_apply::applied_state_in(&mut self)?;
        let index = current.map_or(Ok(1), |state| {
            state
                .index
                .checked_add(1)
                .ok_or(ApplyError::Invalid("apply revision exhausted"))
        })?;
        let mut st = self.db.committer.lock();
        // A different transaction may have hit an ambiguous write while the
        // apply ledger was read above. Recheck under the final preparation lock.
        if st.unknown_write {
            return Err(ApplyError::Invalid(
                "uncertain storage write requires reopen",
            ));
        }
        if self.has_conflict(&st) {
            return Err(TxnError::Conflict.into());
        }
        // A replica that cannot read these rows must refuse the batch, not store it.
        let version = if self.stages_temporals() { 2 } else { 1 };
        let writes = std::mem::take(&mut self.writes);
        let batch = Batch {
            version,
            index,
            mutations: writes
                .into_iter()
                .map(|((cf, key), value)| Mutation {
                    cf: cf.name().into(),
                    key,
                    value,
                })
                .collect(),
        };
        // Validate bounds/reserved metadata without persisting anything.
        batch.validate(limits)?;
        st.release(self.registered, self.writer);
        self.done = true;
        Ok(Some(batch))
    }

    /// Whether a staged node or relationship holds a date, a time or a duration.
    fn stages_temporals(&self) -> bool {
        [Cf::Node, Cf::Out].into_iter().any(|cf| {
            self.writes
                .range((cf, Vec::new())..)
                .take_while(|((family, _), _)| *family == cf)
                .filter_map(|(_, value)| value.as_deref())
                .any(|value| {
                    let row = match cf {
                        Cf::Node => crate::graph::split_node(value).map(|(_, row)| row),
                        _ => Ok(value),
                    };
                    // A row that does not read is not this check's to report.
                    row.is_ok_and(|row| {
                        brainwire_core::codec::row_has_temporal(row).unwrap_or(false)
                    })
                })
        })
    }

    /// Whether the staged catalog declares an index in the form of v0.46.
    fn stages_extended_index(&self) -> bool {
        let catalog = self
            .writes
            .get(&(Cf::Meta, crate::graph::CATALOG_KEY.to_vec()));
        catalog.and_then(|value| value.as_deref()).is_some_and(|c| {
            // One that does not read is not this check's to report.
            serde_json::from_slice::<brainwire_core::schema::Catalog>(c)
                .is_ok_and(|c| c.has_extended_index())
        })
    }

    /// Whether this transaction stages a node or adjacency change.
    pub(crate) fn stages_graph_changes(&self) -> bool {
        [Cf::Node, Cf::Out].into_iter().any(|cf| {
            self.writes
                .range((cf, Vec::new())..)
                .next()
                .is_some_and(|((family, _), _)| *family == cf)
        })
    }

    /// Nodes per label and relationships per type this commit adds or removes,
    /// against its snapshot. The commit's conflict check guarantees that no other
    /// commit changed those keys since, so the snapshot is also the state it replaces.
    fn count_delta(&self) -> Result<crate::counts::Delta, StoreError> {
        let mut delta = crate::counts::Delta::default();
        for ((_, key), value) in self
            .writes
            .range((Cf::Acl, Vec::new())..)
            .take_while(|((family, _), _)| *family == Cf::Acl)
        {
            if let Some((ty, set)) = value
                .as_deref()
                .and_then(|value| crate::counts::acl_sources(key, value))
            {
                delta.sources.entry(ty).or_default().insert(set);
            }
        }
        for cf in [Cf::Node, Cf::Out] {
            let staged: Vec<(&[u8], bool)> = self
                .writes
                .range((cf, Vec::new())..)
                .take_while(|((family, _), _)| *family == cf)
                .map(|((_, key), value)| (key.as_slice(), value.is_some()))
                .collect();
            if staged.is_empty() {
                continue;
            }
            let mut options = rocksdb::ReadOptions::default();
            options.set_snapshot(&self.snapshot);
            let before = self.db.db.batched_multi_get_cf_opt(
                &self.db.cf(cf.name())?,
                staged.iter().map(|(key, _)| *key),
                true,
                &options,
            );
            for ((key, after), before) in staged.iter().zip(before) {
                let change = i64::from(*after) - i64::from(before?.is_some());
                if let (true, Some(counted)) = (change != 0, crate::counts::Counted::of(cf, key)) {
                    *delta.counts.entry(counted).or_default() += change;
                }
            }
        }
        Ok(delta)
    }

    /// Folds this commit's count change into the committer and its batch.
    fn count(
        &self,
        st: &mut CommitState,
        batch: &mut rocksdb::WriteBatch,
        delta: Option<crate::counts::Delta>,
        seq: u64,
    ) -> Result<(), StoreError> {
        if !st.counts.tracked() {
            return Ok(());
        }
        // The counts became tracked after this commit checked: read under the lock.
        let delta = match delta {
            Some(delta) => delta,
            None => self.count_delta()?,
        };
        st.counts.apply(&delta, batch, &self.db.cf("meta")?, seq);
        self.db.committer.sync_counts_flag(st);
        Ok(())
    }

    pub fn commit(self) -> Result<u64, TxnError> {
        self.commit_inner(None).map_err(|error| match error {
            crate::db::request_ledger::LedgerError::Transaction(error) => error,
            crate::db::request_ledger::LedgerError::Store(error) => TxnError::Store(error),
            other => TxnError::Store(StoreError::Corrupt(format!(
                "unexpected request ledger error: {other}"
            ))),
        })
    }

    /// Experimental trusted-storage operation. The fingerprint covers the exact
    /// staged mutations. The authenticated opt-in server establishes the principal
    /// scope and graph authorization before calling this trusted storage method.
    #[doc(hidden)]
    pub fn commit_identified(
        self,
        scope: &str,
        seed: &str,
    ) -> Result<crate::db::request_ledger::CommitReceipt, crate::db::request_ledger::LedgerError>
    {
        let fingerprint = crate::db::request_ledger::fingerprint(
            self.writes
                .iter()
                .map(|((cf, key), value)| (*cf, key.as_slice(), value.as_deref())),
        );
        let request = self.db.prepare_request(scope, seed, fingerprint)?;
        let incarnation = self
            .db
            .request_ledger
            .expect("validated identified store")
            .incarnation;
        let sequence = self.commit_inner(Some(request))?;
        Ok(crate::db::request_ledger::CommitReceipt {
            incarnation,
            sequence,
        })
    }

    fn commit_inner(
        mut self,
        request: Option<crate::db::request_ledger::PreparedRequest>,
    ) -> Result<u64, crate::db::request_ledger::LedgerError> {
        let fulltext_job = !self.postings.is_empty() || !self.range_deletes.is_empty();
        if fulltext_job && (self.replicated_ids || request.is_some()) {
            return Err(StoreError::Corrupt(
                "full-text builds require standalone, unidentified commits".into(),
            )
            .into());
        }
        if self.replicated_ids && (!self.writes.is_empty() || request.is_some()) {
            return Err(
                StoreError::Corrupt("replicated write requires quorum preparation".into()).into(),
            );
        }
        let db = self.db;
        if self
            .writes
            .contains_key(&(Cf::Meta, COMMIT_SEQUENCE_KEY.to_vec()))
        {
            return Err(StoreError::Corrupt("commit sequence metadata is reserved".into()).into());
        }
        if self
            .writes
            .range((Cf::Meta, crate::counts::PREFIX.to_vec())..)
            .next()
            .is_some_and(|((cf, key), _)| *cf == Cf::Meta && key.starts_with(crate::counts::PREFIX))
        {
            return Err(StoreError::Corrupt("count metadata is reserved".into()).into());
        }
        if self
            .writes
            .range((Cf::Meta, crate::fulltext::STATS_KEY.to_vec())..)
            .next()
            .is_some_and(|((cf, key), _)| crate::fulltext::is_stats_key(*cf, key))
        {
            return Err(StoreError::Corrupt("full-text statistics are reserved".into()).into());
        }
        // Here, not where rows are encoded: this is the one place every row passes, a replicated
        // batch included.
        let formats = NewFormats {
            temporal: !db.has_temporal_format() && self.stages_temporals(),
            extended_index: !db.has_extended_index_format() && self.stages_extended_index(),
        };
        if self.vector_format {
            db.ensure_vector_format()?;
        }
        // The staged mutations go into the batch before the committer lock:
        // a full-text build batch sorts up to 262,144 postings, and writers
        // would wait on it. Under the lock only the request ledger (its own
        // family), the sequence marker and the statistics join the batch;
        // their keys are disjoint from these, so the order does not matter.
        let mut batch = rocksdb::WriteBatch::default();
        // Range deletions first, so a put of this batch inside a range survives.
        let idx = db.cf(Cf::Idx.name())?;
        for (cf, from, to) in &self.range_deletes {
            batch.delete_range_cf(&db.cf(cf.name())?, from, to);
        }
        let mut removed = 0;
        for ((cf, key), value) in &self.writes {
            let handle = db.cf(cf.name())?;
            match value {
                Some(v) => batch.put_cf(&handle, key, v),
                None => {
                    removed += 1;
                    batch.delete_cf(&handle, key);
                }
            }
        }
        // In key order: the memtable inserts a sorted run much faster.
        // A stable sort merges the builder's presorted runs in O(n log runs).
        self.postings.sort();
        for (key, value) in &self.postings {
            batch.put_cf(&idx, key, value);
        }
        let writes = !self.writes.is_empty() || fulltext_job;
        if writes || request.is_some() {
            let added = self.writes.len() - removed + self.postings.len();
            let removes = !self.range_deletes.is_empty() || removed > added;
            db.check_free_disk(batch.size_in_bytes(), removes)?;
        }
        // Outside the lock: one batched read of every staged node and adjacency key.
        let delta = if db.committer.counts_tracked() {
            Some(self.count_delta()?)
        } else {
            None
        };
        // Full-text jobs and statistics persist totals computed from the
        // published table, and identified requests read the ledger for
        // duplicates: both need every earlier commit published first, so
        // they write alone, holding the lock, as every commit used to.
        if !writes || fulltext_job || request.is_some() || !self.fulltext.is_empty() {
            let st = if writes || request.is_some() {
                db.committer.lock_quiet()
            } else {
                db.committer.lock()
            };
            return self.commit_alone(st, batch, request, delta, formats);
        }
        let mut st = db.committer.lock();
        while st.draining > 0 && !st.unknown_write {
            st = db.committer.wait(st);
        }
        if st.unknown_write {
            return Err(
                StoreError::Corrupt("uncertain storage write requires reopen".into()).into(),
            );
        }
        if self.has_conflict(&st) {
            st.release(self.registered, self.writer);
            self.done = true;
            return Err(TxnError::Conflict.into());
        }
        formats.mark(db)?;
        let seq = st
            .assigned
            .checked_add(1)
            .ok_or_else(|| StoreError::Corrupt("commit sequence exhausted".into()))?;
        put_marker(db, &mut batch, seq)?;
        self.count(&mut st, &mut batch, delta, seq)?;
        // Recorded now, before the write: a later committer must see this
        // one's keys to lose to it. If the write fails, the store is
        // quarantined until reopen and this history no longer matters.
        // Recorded before the sequence is taken: a panic in here leaves no
        // gap, only history for a sequence the next commit reuses, which can
        // add a conflict but never hide one.
        #[cfg(test)]
        if std::mem::take(&mut st.panic_on_enqueue) {
            panic!("injected panic while recording the commit's history");
        }
        st.record_history(seq, &self.writes);
        db.records.forget(seq, written_keys(&self.writes));
        st.assigned = seq;
        st.queue.push((seq, batch));
        st.release(self.registered, self.writer);
        self.done = true;
        loop {
            if st.seq >= seq {
                #[cfg(test)]
                assert_synced(db, &st, seq);
                drop(st);
                db.bulk_watch.note(&self.writes);
                return Ok(seq);
            }
            if st.unknown_write {
                return Err(match &st.failed {
                    // Part of the group whose write failed: outcome unknown.
                    Some((last, error)) if seq <= *last => copy_error(error).into(),
                    // Never written.
                    _ => {
                        StoreError::Corrupt("uncertain storage write requires reopen".into()).into()
                    }
                });
            }
            if !st.writing {
                st = db.committer.write_group(db, st);
                continue;
            }
            st = db.committer.wait(st);
        }
    }

    /// The commit path for work that cannot join a group: `st` is held with
    /// no group queued or in flight, so this batch is written under the lock.
    fn commit_alone(
        &mut self,
        mut st: MutexGuard<'_, CommitState>,
        mut batch: rocksdb::WriteBatch,
        request: Option<crate::db::request_ledger::PreparedRequest>,
        delta: Option<crate::counts::Delta>,
        formats: NewFormats,
    ) -> Result<u64, crate::db::request_ledger::LedgerError> {
        let db = self.db;
        if st.unknown_write {
            return Err(
                StoreError::Corrupt("uncertain storage write requires reopen".into()).into(),
            );
        }
        let writes =
            !self.writes.is_empty() || !self.postings.is_empty() || !self.range_deletes.is_empty();
        let next_sequence = if writes || request.is_some() {
            st.seq
                .checked_add(1)
                .ok_or_else(|| StoreError::Corrupt("commit sequence exhausted".into()))?
        } else {
            st.seq
        };
        if let Some(request) = &request {
            db.append_request(request, next_sequence, &mut batch)?;
        }
        let conflict = self.has_conflict(&st);
        if conflict {
            st.release(self.registered, self.writer);
            self.done = true;
            return Err(TxnError::Conflict.into());
        }
        if writes || request.is_some() {
            formats.mark(db)?;
            let seq = next_sequence;
            put_marker(db, &mut batch, seq)?;
            self.count(&mut st, &mut batch, delta, seq)?;
            db.fulltext
                .persist(&self.fulltext, &mut batch, &db.cf("meta")?);
            #[cfg(test)]
            let syncs = db.wal_syncs();
            let mut opts = rocksdb::WriteOptions::default();
            opts.set_sync(true);
            let written = db.db.write_opt(batch, &opts).map_err(StoreError::from);
            #[cfg(test)]
            if written.is_ok() && db.wal_syncs() > syncs {
                st.synced_through = seq;
            }
            #[cfg(any(test, feature = "test-fault-injection"))]
            let written = written.and_then(|()| match st.fail_after_write.take() {
                Some(error) => Err(error),
                None => Ok(()),
            });
            if let Err(error) = written {
                // A failed native write may have reached disk; reopen before trusting RAM.
                st.unknown_write = true;
                return Err(error.into());
            }
            #[cfg(test)]
            assert_synced(db, &st, seq);
            st.seq = seq;
            st.assigned = seq;
            st.tracked = true;
            db.fulltext.apply(&self.fulltext);
            // Explicit point/prefix dependencies include the sequence marker.
            st.record_history(seq, &self.writes);
            db.records.forget(seq, written_keys(&self.writes));
            db.bulk_watch.note(&self.writes);
        }
        let seq = st.seq;
        st.release(self.registered, self.writer);
        self.done = true;
        Ok(seq)
    }
}

fn written_keys(writes: &BTreeMap<Key, Option<Vec<u8>>>) -> impl Iterator<Item = (Cf, &[u8])> + '_ {
    writes.keys().map(|(cf, key)| (*cf, key.as_slice()))
}

/// Keep this internal write outside `Txn::writes`: ordinary disjoint writers
/// must not implicitly depend on the shared marker. In a group the last
/// commit's marker wins, so the durable marker is the group's last sequence.
fn put_marker(db: &Database, batch: &mut rocksdb::WriteBatch, seq: u64) -> Result<(), StoreError> {
    let mut marker = [0; 9];
    marker[0] = 1;
    marker[1..].copy_from_slice(&seq.to_be_bytes());
    batch.put_cf(&db.cf("meta")?, COMMIT_SEQUENCE_KEY, marker);
    Ok(())
}

/// Test builds check every acknowledgement: the commit must be covered by a
/// write after which RocksDB counted a WAL sync (`rocksdb.wal.synced`).
#[cfg(test)]
fn assert_synced(db: &Database, st: &CommitState, seq: u64) {
    if db.statistics.is_some() {
        assert!(
            seq <= st.synced_through,
            "commit {seq} acknowledged before a synced write covered it"
        );
    }
}

#[cfg(test)]
impl Database {
    fn wal_syncs(&self) -> Option<u64> {
        self.statistics
            .as_ref()
            .map(|options| options.get_ticker_count(rocksdb::statistics::Ticker::WalFileSynced))
    }
}

/// Fails the group if its leader unwinds before publishing it, so no member,
/// later commit, checkpoint or drain waits for a publication that never comes.
struct LeaderUnwind<'a> {
    committer: &'a Committer,
    last: u64,
}

impl Drop for LeaderUnwind<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let mut st = self.committer.lock();
        st.writing = false;
        if st.seq < self.last && !st.unknown_write {
            // The write may or may not have happened.
            st.unknown_write = true;
            st.queue.clear();
            st.failed = Some((
                self.last,
                StoreError::UncertainWrite("the commit group's writer panicked".into()),
            ));
        }
        self.committer.changed.notify_all();
    }
}

impl Committer {
    /// Lead one group: write the whole queue as one synced batch outside the
    /// lock, then publish it. The caller's own commit is in the queue.
    fn write_group<'a>(
        &'a self,
        db: &Database,
        mut st: MutexGuard<'a, CommitState>,
    ) -> MutexGuard<'a, CommitState> {
        let group = std::mem::take(&mut st.queue);
        let last = group.last().expect("the leader's commit is queued").0;
        st.writing = true;
        #[cfg(test)]
        let (gate, fail, syncs, panic_after_write) = {
            st.largest_group = st.largest_group.max(group.len());
            (
                st.after_write.take(),
                st.fail_group_write.take(),
                db.wal_syncs(),
                std::mem::take(&mut st.panic_after_group_write),
            )
        };
        drop(st);
        let _unwind = LeaderUnwind {
            committer: self,
            last,
        };
        let written =
            concat(group.into_iter().map(|(_, batch)| batch).collect()).and_then(|batch| {
                #[cfg(test)]
                if let Some(error) = fail {
                    return Err(error);
                }
                let mut opts = rocksdb::WriteOptions::default();
                opts.set_sync(true);
                db.db.write_opt(batch, &opts).map_err(StoreError::from)
            });
        #[cfg(test)]
        if let Some(gate) = gate {
            // Bounded: a test that fails before releasing the gate must fail,
            // not leave its scoped threads joined on a leader that never ends.
            let _ = gate.recv_timeout(std::time::Duration::from_secs(120));
        }
        #[cfg(test)]
        if panic_after_write {
            panic!("injected panic after the group write");
        }
        let mut st = self.lock();
        st.writing = false;
        #[cfg(test)]
        {
            st.groups += 1;
            if written.is_ok() && db.wal_syncs() > syncs {
                st.synced_through = last;
            }
        }
        #[cfg(any(test, feature = "test-fault-injection"))]
        let written = written.and_then(|()| match st.fail_after_write.take() {
            Some(error) => Err(error),
            None => Ok(()),
        });
        match written {
            Ok(()) => {
                st.seq = last;
                st.tracked = true;
            }
            Err(error) => {
                // A failed native write may have reached disk; reopen before trusting RAM.
                st.unknown_write = true;
                st.queue.clear();
                st.failed = Some((last, error));
            }
        }
        self.changed.notify_all();
        st
    }
}

/// The smallest key greater than every key starting with `prefix`, if any.
pub(crate) fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

impl Drop for Txn<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.db
                .committer
                .lock()
                .release(self.registered, self.writer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Database, Resources, StoreConfig};

    fn open() -> (tempfile::TempDir, Resources, Database) {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        (dir, res, db)
    }

    #[test]
    fn sorted_reader_matches_get_through_overlay_snapshot_and_skips() {
        let (_dir, _res, db) = open();
        let mut seed = db.begin();
        for i in (0..200u8).step_by(2) {
            seed.put(Cf::Note, vec![b'k', i], vec![i]);
        }
        seed.commit().unwrap();
        let mut tx = db.begin();
        let mut other = db.begin();
        other.put(Cf::Note, vec![b'k', 3], b"later".to_vec());
        other.commit().unwrap();
        tx.put(Cf::Note, vec![b'k', 5], b"overlay".to_vec());
        tx.delete(Cf::Note, vec![b'k', 8]);
        let mut reader = tx.sorted_reader(Cf::Note).unwrap();
        // Ascending with gaps longer than the forward steps, then a key behind the reader.
        let keys: Vec<u8> = (0..200u8)
            .filter(|i| i % 3 != 1)
            .chain([100, 0, 199, 4])
            .collect();
        for i in keys {
            let key = [b'k', i];
            let got = reader
                .with_get::<StoreError, _>(&key, |v| Ok(v.map(<[u8]>::to_vec)))
                .unwrap();
            assert_eq!(got, tx.get(Cf::Note, &key).unwrap(), "key {i}");
        }
    }

    #[test]
    fn with_multi_get_matches_get_through_overlay_and_snapshot() {
        let (_dir, _res, db) = open();
        let mut seed = db.begin();
        for i in 0..40u8 {
            seed.put(Cf::Note, vec![b'k', i], vec![i]);
        }
        seed.commit().unwrap();
        let mut tx = db.begin();
        // A later commit is invisible to the snapshot; the overlay is not.
        let mut other = db.begin();
        other.put(Cf::Note, vec![b'k', 3], b"later".to_vec());
        other.put(Cf::Note, vec![b'k', 99], b"later".to_vec());
        other.commit().unwrap();
        tx.put(Cf::Note, vec![b'k', 5], b"overlay".to_vec());
        tx.put(Cf::Note, vec![b'k', 60], b"new".to_vec());
        tx.delete(Cf::Note, vec![b'k', 7]);
        tx.delete(Cf::Note, vec![b'k', 61]);
        let keys: Vec<Vec<u8>> = (0..100u8).map(|i| vec![b'k', i]).collect();
        let mut seen = 0;
        tx.with_multi_get::<StoreError>(Cf::Note, &keys, true, |i, value| {
            assert_eq!(
                value,
                tx.get(Cf::Note, &keys[i]).unwrap().as_deref(),
                "key {i}"
            );
            seen += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, keys.len());
        // k99 was committed after the snapshot: invisible to this transaction.
        assert_eq!(tx.get(Cf::Note, &[b'k', 99]).unwrap(), None);
        // No pending writes: the fast branch; unsorted input with `sorted = false`.
        let plain = db.begin();
        let mut shuffled = keys.clone();
        shuffled.reverse();
        let mut seen = 0;
        plain
            .with_multi_get::<StoreError>(Cf::Note, &shuffled, false, |i, value| {
                assert_eq!(value, plain.get(Cf::Note, &shuffled[i]).unwrap().as_deref());
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, keys.len());
        assert_eq!(tx.get(Cf::Note, &[b'k', 3]).unwrap(), Some(vec![3]));
        assert_eq!(tx.get(Cf::Note, &[b'k', 7]).unwrap(), None);
    }

    #[test]
    fn ambiguous_standalone_write_quarantines_commits_until_reopen() {
        let (dir, res, db) = open();
        let mut seed = db.begin();
        seed.put(Cf::Note, b"seed".to_vec(), b"first".to_vec());
        assert_eq!(seed.commit().unwrap(), 1);
        let mut pending = db.begin();
        pending.put(Cf::Note, b"pending".to_vec(), b"must-not-commit".to_vec());
        let old_snapshot = db.begin();

        let invalid_path = dir.path().join("not-a-database");
        std::fs::write(&invalid_path, b"file").unwrap();
        let native_error = rocksdb::DB::open_default(&invalid_path).err().unwrap();
        db.inject_unknown_result_after_next_write(StoreError::Rocks(native_error));
        let mut uncertain = db.begin();
        uncertain.put(Cf::Note, b"uncertain".to_vec(), b"durable".to_vec());
        assert!(matches!(
            uncertain.commit(),
            Err(TxnError::Store(StoreError::Rocks(_)))
        ));

        assert_eq!(db.commit_sequence(), None);
        assert_eq!(db.begin().snapshot_commit_sequence(), None);
        assert_eq!(old_snapshot.snapshot_commit_sequence(), Some(1));
        assert!(pending.commit().is_err());
        assert!(db.begin().commit().is_err());
        let mut later = db.begin();
        later.put(Cf::Note, b"later".to_vec(), b"must-not-commit".to_vec());
        assert!(later.commit().is_err());
        let checkpoint_root = tempfile::tempdir().unwrap();
        assert!(db
            .checkpoint(&checkpoint_root.path().join("checkpoint"))
            .is_err());
        assert_eq!(old_snapshot.get(Cf::Note, b"uncertain").unwrap(), None);
        assert_eq!(
            db.begin().get(Cf::Note, b"uncertain").unwrap(),
            Some(b"durable".to_vec())
        );
        drop(old_snapshot);
        drop(db);

        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(2));
        assert_eq!(
            db.begin().get(Cf::Note, b"uncertain").unwrap(),
            Some(b"durable".to_vec())
        );
        assert_eq!(db.begin().get(Cf::Note, b"pending").unwrap(), None);
        assert_eq!(db.begin().get(Cf::Note, b"later").unwrap(), None);
        let mut resumed = db.begin();
        resumed.put(Cf::Note, b"resumed".to_vec(), b"normal".to_vec());
        assert_eq!(resumed.commit().unwrap(), 3);
    }

    fn retained_key_payload_bytes(st: &CommitState) -> usize {
        st.history
            .iter()
            .flat_map(|(_, keys)| keys)
            .map(|(_, key)| key.len())
            .sum::<usize>()
            + st.last_write
                .keys()
                .map(|(_, key)| key.len())
                .sum::<usize>()
    }

    #[test]
    fn history_byte_budget_evicts_large_keys_and_preserves_fresh_writer_progress() {
        let (dir, res, db) = open();
        db.committer.lock().byte_cap = 2048;
        let mut writer = db.begin();
        writer.put(Cf::Node, b"older-writer".to_vec(), b"old".to_vec());
        let mut reader = db.begin();
        let mut filler = db.begin();
        filler.put(Cf::Node, vec![b'x'; 4096], b"durable".to_vec());
        filler.commit().unwrap();
        {
            let st = db.committer.lock();
            assert!(retained_key_payload_bytes(&st) <= st.byte_cap);
            assert!(st.history_bytes <= st.byte_cap);
            assert!(
                st.history.is_empty(),
                "oversized commit must not retain key clones"
            );
            assert!(st.last_write.is_empty());
        }
        assert!(matches!(writer.commit(), Err(TxnError::Conflict)));
        assert_eq!(reader.get(Cf::Node, &vec![b'x'; 4096]).unwrap(), None);
        reader.put(Cf::Node, b"late-write".to_vec(), b"old".to_vec());
        assert!(matches!(reader.commit(), Err(TxnError::Conflict)));
        let mut fresh = db.begin();
        fresh.put(Cf::Node, b"fresh".to_vec(), b"yes".to_vec());
        fresh.commit().unwrap();
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(
            db.begin().get(Cf::Node, b"fresh").unwrap(),
            Some(b"yes".to_vec())
        );
        assert_eq!(
            db.begin().get(Cf::Node, &vec![b'x'; 4096]).unwrap(),
            Some(b"durable".to_vec())
        );
    }

    #[test]
    fn history_byte_budget_preserves_prefix_conflicts_after_eviction() {
        let (_dir, _res, db) = open();
        db.committer.lock().byte_cap = 2048;
        let mut older = db.begin();
        assert!(older
            .scan_prefix_for_update(Cf::Node, b"prefix:")
            .unwrap()
            .is_empty());
        let mut filler = db.begin();
        let mut key = b"prefix:".to_vec();
        key.extend_from_slice(&[b'x'; 4096]);
        filler.put(Cf::Node, key, vec![1]);
        filler.commit().unwrap();
        assert!(db.committer.lock().history.is_empty());
        assert!(matches!(older.commit(), Err(TxnError::Conflict)));
    }

    #[test]
    fn zero_history_byte_budget_keeps_commits_durable_and_new_writers_usable() {
        let (_dir, _res, db) = open();
        db.committer.lock().byte_cap = 0;
        let mut old = db.begin();
        old.put(Cf::Node, b"old".to_vec(), vec![1]);
        for i in 0..3 {
            let mut writer = db.begin();
            writer.put(Cf::Node, vec![i], vec![i]);
            writer.commit().unwrap();
            let st = db.committer.lock();
            assert!(st.history.is_empty());
            assert!(st.last_write.is_empty());
            assert_eq!(st.history_bytes, 0);
            assert_eq!(st.history_keys, 0);
        }
        assert!(matches!(old.commit(), Err(TxnError::Conflict)));
        assert_eq!(db.begin().get(Cf::Node, &[2]).unwrap(), Some(vec![2]));
    }

    #[test]
    fn history_byte_accounting_tracks_overwrites_and_releases_all_backing() {
        let (_dir, _res, db) = open();
        db.committer.lock().byte_cap = 2048;
        let mut old = db.begin();
        old.put(Cf::Node, b"old-writer".to_vec(), vec![1]);
        let key = vec![b'k'; 128];
        for value in 0..12 {
            let mut writer = db.begin();
            writer.put(Cf::Node, key.clone(), vec![value]);
            let seq = writer.commit().unwrap();
            let st = db.committer.lock();
            let expected = st
                .history
                .iter()
                .flat_map(|(_, keys)| keys)
                .map(CommitState::key_bytes)
                .sum::<usize>();
            assert_eq!(st.history_bytes, expected);
            assert!(st.retained_bytes() <= st.byte_cap);
            assert_eq!(st.last_write.get(&(Cf::Node, key.clone())), Some(&seq));
        }
        // A pruned earlier overwrite must not remove the latest conflict entry.
        let mut first = db.begin();
        first.get_for_update(Cf::Node, &key).unwrap();
        let mut second = db.begin();
        second.put(Cf::Node, key, vec![99]);
        second.commit().unwrap();
        assert!(matches!(first.commit(), Err(TxnError::Conflict)));
        assert!(matches!(old.commit(), Err(TxnError::Conflict)));
        let st = db.committer.lock();
        assert_eq!(st.history_keys, 0);
        assert_eq!(st.history_bytes, 0);
        assert_eq!(st.history.capacity(), 0);
        assert!(st.last_write.is_empty());
    }

    #[test]
    fn history_growth_near_the_byte_limit_preserves_a_fitting_commit() {
        let writes = BTreeMap::from([((Cf::Node, b"small".to_vec()), Some(vec![1]))]);
        let marker = (Cf::Meta, COMMIT_SEQUENCE_KEY.to_vec());
        let bytes = writes.keys().map(CommitState::key_bytes).sum::<usize>()
            + CommitState::key_bytes(&marker);
        let mut st = CommitState {
            byte_cap: bytes + std::mem::size_of::<(u64, Vec<Key>)>(),
            cap: 1_000_000,
            ..CommitState::default()
        };
        st.record_history(1, &writes);
        assert_eq!(st.history.len(), 1);
        assert_eq!(st.history.capacity(), 1);
        assert_eq!(st.retained_bytes(), st.byte_cap);
        assert_eq!(st.pruned_through, 0);
    }

    fn history_growth_workload(commits: usize) -> (Vec<std::time::Duration>, usize, usize) {
        let mut st = CommitState {
            byte_cap: MAX_CONFLICT_HISTORY_BYTES,
            cap: 1_000_000,
            ..CommitState::default()
        };
        st.active.insert(0, 1);
        st.writers.insert(0, 1);
        let mut capacity_changes = 0;
        let mut previous_capacity = 0;
        let mut timings = Vec::with_capacity(commits);
        for seq in 1..=commits as u64 {
            let writes = BTreeMap::from([((Cf::Node, seq.to_be_bytes().to_vec()), Some(vec![1]))]);
            st.seq = seq;
            let start = std::time::Instant::now();
            st.record_history(seq, &writes);
            timings.push(start.elapsed());
            let capacity = st.history.capacity();
            capacity_changes += usize::from(capacity != previous_capacity);
            previous_capacity = capacity;
            assert!(st.retained_bytes() <= st.byte_cap);
        }
        assert_eq!(st.pruned_through, 0);
        assert_eq!(st.history.len(), commits);
        (timings, capacity_changes, st.retained_bytes())
    }

    #[test]
    fn small_commit_history_grows_amortized_while_an_old_writer_is_active() {
        let (_, capacity_changes, _) = history_growth_workload(4096);
        assert!(
            capacity_changes <= 16,
            "capacity changed {capacity_changes} times"
        );
    }

    #[test]
    #[ignore = "opt-in isolated mechanism diagnostic; not an end-to-end benchmark"]
    fn conflict_history_growth_diagnostic() {
        for round in 0..7 {
            let (mut timings, capacity_changes, bytes) = history_growth_workload(16_384);
            let total: std::time::Duration = timings.iter().sum();
            timings.sort_unstable();
            println!("round={round} commits={} total_ns={} p50_ns={} p99_ns={} capacity_changes={capacity_changes} retained_bytes={bytes}",
                timings.len(), total.as_nanos(), timings[timings.len()/2].as_nanos(), timings[(timings.len()-1)*99/100].as_nanos());
        }
    }

    #[test]
    fn failed_commit_does_not_invalidate_retained_conflict_history() {
        let (_dir, _res, db) = open();
        db.committer.lock().byte_cap = 2048;
        let old = db.begin();
        let mut seed = db.begin();
        seed.put(Cf::Node, b"seed".to_vec(), vec![1]);
        seed.commit().unwrap();
        let before = {
            let st = db.committer.lock();
            (st.seq, st.pruned_through, st.history_bytes, st.history_keys)
        };
        let mut failed = db.begin();
        failed.put(Cf::Node, vec![0; 4096], vec![1]);
        failed.put(Cf::Meta, COMMIT_SEQUENCE_KEY.to_vec(), vec![0]);
        assert!(failed.commit().is_err());
        let st = db.committer.lock();
        assert_eq!(
            (st.seq, st.pruned_through, st.history_bytes, st.history_keys),
            before
        );
        drop(st);
        drop(old);
    }

    #[test]
    fn memory_estimate_tracks_replacement_tombstones_and_unique_dependencies() {
        let (_dir, _res, db) = open();
        let mut tx = db.begin();
        assert_eq!(tx.estimated_memory_bytes(), 0);
        tx.put(Cf::Node, b"key".to_vec(), vec![0; 100]);
        let initial = tx.estimated_memory_bytes();
        tx.put(Cf::Node, b"key".to_vec(), vec![0; 20]);
        assert_eq!(tx.estimated_memory_bytes(), initial - 80);
        tx.delete(Cf::Node, b"key".to_vec());
        assert_eq!(tx.estimated_memory_bytes(), initial - 100);
        tx.get_for_update(Cf::Node, b"key").unwrap();
        let dependent = tx.estimated_memory_bytes();
        tx.get_for_update(Cf::Node, b"key").unwrap();
        assert_eq!(tx.estimated_memory_bytes(), dependent);
        tx.visit_prefix_for_update::<StoreError>(Cf::Out, b"x", |_, _| Ok(()))
            .unwrap();
        let range = tx.estimated_memory_bytes();
        tx.scan_prefix_for_update(Cf::Out, b"x").unwrap();
        assert_eq!(tx.estimated_memory_bytes(), range);
        assert!(range > dependent);
    }

    #[test]
    fn range_visitor_matches_eager_scan_with_overlay_and_stops_on_error() {
        let (_dir, _res, db) = open();
        let mut seed = db.begin();
        for key in [b"a", b"b", b"d", b"z"] {
            seed.put(Cf::Node, key.to_vec(), vec![1; 1024]);
        }
        seed.commit().unwrap();
        let mut tx = db.begin();
        tx.delete(Cf::Node, b"b".to_vec());
        tx.put(Cf::Node, b"c".to_vec(), b"new".to_vec());
        tx.put(Cf::Node, b"d".to_vec(), b"replacement".to_vec());
        tx.put(Cf::Pk, b"c".to_vec(), b"other-cf".to_vec());
        let mut external = db.begin();
        external.put(Cf::Node, b"e".to_vec(), b"invisible".to_vec());
        external.commit().unwrap();
        for (lo, hi) in [
            (b"b".as_slice(), b"z".as_slice()),
            (b"b", b"b"),
            (b"z", b"a"),
        ] {
            let mut found = Vec::new();
            tx.visit_range::<StoreError>(Cf::Node, lo, hi, |k, v| {
                found.push((k.to_vec(), v.to_vec()));
                Ok(())
            })
            .unwrap();
            assert_eq!(found, tx.scan_range(Cf::Node, lo, hi).unwrap());
        }
        let mut visits = 0;
        assert!(tx
            .visit_range::<StoreError>(Cf::Node, b"a", b"z", |_, _| {
                visits += 1;
                Err(StoreError::Corrupt("stop".into()))
            })
            .is_err());
        assert_eq!(visits, 1);
    }

    #[test]
    fn reads_its_own_writes() {
        let (_d, _r, db) = open();
        let mut t = db.begin();
        t.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        assert_eq!(t.get(Cf::Node, b"a").unwrap(), Some(b"1".to_vec()));
    }

    #[test]
    fn reads_come_from_the_snapshot() {
        let (_d, _r, db) = open();
        let reader = db.begin();
        let mut writer = db.begin();
        writer.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        writer.commit().unwrap();
        assert_eq!(reader.get(Cf::Node, b"a").unwrap(), None);
        assert_eq!(db.begin().get(Cf::Node, b"a").unwrap(), Some(b"1".to_vec()));
    }

    #[test]
    fn borrowed_point_read_merges_snapshot_overlay_and_tombstones() {
        let (_d, _r, db) = open();
        let mut seed = db.begin();
        seed.put(Cf::Node, b"stored".to_vec(), b"snapshot".to_vec());
        seed.commit().unwrap();

        let mut reader = db.begin();
        let mut writer = db.begin();
        writer.put(Cf::Node, b"stored".to_vec(), b"later".to_vec());
        writer.put(Cf::Node, b"new".to_vec(), b"overlay".to_vec());
        writer.commit().unwrap();

        let stored =
            reader
                .with_get::<StoreError, _>(Cf::Node, b"stored", |value| {
                    Ok(value.map(ToOwned::to_owned))
                })
                .unwrap();
        assert_eq!(stored, Some(b"snapshot".to_vec()));
        reader.put(Cf::Node, b"stored".to_vec(), b"replacement".to_vec());
        reader.delete(Cf::Node, b"new".to_vec());
        assert_eq!(
            reader
                .with_get::<StoreError, _>(Cf::Node, b"stored", |value| {
                    Ok(value.map(ToOwned::to_owned))
                })
                .unwrap(),
            Some(b"replacement".to_vec())
        );
        assert_eq!(
            reader
                .with_get::<StoreError, _>(Cf::Node, b"new", |value| {
                    Ok(value.map(ToOwned::to_owned))
                })
                .unwrap(),
            None
        );
        reader.delete(Cf::Node, b"stored".to_vec());
        assert_eq!(
            reader
                .with_get::<StoreError, _>(Cf::Node, b"stored", |value| {
                    Ok(value.map(ToOwned::to_owned))
                })
                .unwrap(),
            None
        );
        assert_eq!(
            reader
                .with_get::<StoreError, _>(Cf::Node, b"missing", |value| {
                    Ok(value.map(ToOwned::to_owned))
                })
                .unwrap(),
            None
        );
    }

    #[test]
    fn first_committer_wins_on_a_dependency() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        assert_eq!(t1.get_for_update(Cf::Pk, b"user:7").unwrap(), None);
        assert_eq!(t2.get_for_update(Cf::Pk, b"user:7").unwrap(), None);
        t1.put(Cf::Pk, b"user:7".to_vec(), b"id1".to_vec());
        t2.put(Cf::Pk, b"user:7".to_vec(), b"id2".to_vec());
        t1.commit().unwrap();
        assert!(matches!(t2.commit(), Err(TxnError::Conflict)));
        assert_eq!(
            db.begin().get(Cf::Pk, b"user:7").unwrap(),
            Some(b"id1".to_vec())
        );
    }

    #[test]
    fn disjoint_writes_both_commit() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        t1.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        t2.put(Cf::Node, b"b".to_vec(), b"2".to_vec());
        t1.commit().unwrap();
        t2.commit().unwrap();
    }

    #[test]
    fn scan_merges_the_overlay_and_applies_deletes() {
        let (_d, _r, db) = open();
        let mut seed = db.begin();
        seed.put(Cf::Out, b"p:1".to_vec(), b"x".to_vec());
        seed.put(Cf::Out, b"p:2".to_vec(), b"y".to_vec());
        seed.put(Cf::Out, b"q:1".to_vec(), b"z".to_vec());
        seed.commit().unwrap();
        let mut t = db.begin();
        t.delete(Cf::Out, b"p:1".to_vec());
        t.put(Cf::Out, b"p:3".to_vec(), b"w".to_vec());
        let got = t.scan_prefix(Cf::Out, b"p:").unwrap();
        assert_eq!(
            got,
            vec![
                (b"p:2".to_vec(), b"y".to_vec()),
                (b"p:3".to_vec(), b"w".to_vec())
            ]
        );
    }

    #[test]
    fn visitor_merges_updates_deletes_insertions_and_respects_snapshot_and_prefix() {
        let (_d, _r, db) = open();
        let mut seed = db.begin();
        for key in [b"p:1", b"p:3", b"p:5", b"q:1"] {
            seed.put(Cf::Out, key.to_vec(), b"old".to_vec());
        }
        seed.commit().unwrap();
        let mut tx = db.begin();
        let mut external = db.begin();
        external.put(Cf::Out, b"p:4".to_vec(), b"invisible".to_vec());
        external.commit().unwrap();
        tx.delete(Cf::Out, b"p:1".to_vec());
        tx.put(Cf::Out, b"p:0".to_vec(), b"first".to_vec());
        tx.put(Cf::Out, b"p:3".to_vec(), b"replacement".to_vec());
        tx.put(Cf::Out, b"p:9".to_vec(), b"last".to_vec());
        tx.put(Cf::In, b"p:2".to_vec(), b"other-cf".to_vec());
        for prefix in [b"p:".as_slice(), b"", b"missing"] {
            let mut visited = vec![];
            tx.visit_prefix::<StoreError>(Cf::Out, prefix, |k, v| {
                visited.push((k.to_vec(), v.to_vec()));
                Ok(())
            })
            .unwrap();
            assert_eq!(visited, tx.scan_prefix(Cf::Out, prefix).unwrap());
        }
        let mut visits = 0;
        assert!(tx
            .visit_prefix::<StoreError>(Cf::Out, b"", |_, _| {
                visits += 1;
                Err(StoreError::Corrupt("stop".into()))
            })
            .is_err());
        assert_eq!(visits, 1);
    }

    #[test]
    fn scan_range_merges_snapshot_and_overlay_with_exclusive_upper_bound() {
        let (_d, _r, db) = open();
        let mut seed = db.begin();
        for (key, value) in [
            (b"a".as_slice(), b"before".as_slice()),
            (b"b", b"old"),
            (b"c", b"removed"),
            (b"e", b"upper"),
            (b"f", b"after"),
        ] {
            seed.put(Cf::Node, key.to_vec(), value.to_vec());
        }
        seed.put(Cf::Pk, b"b".to_vec(), b"other-cf".to_vec());
        seed.commit().unwrap();

        let mut txn = db.begin();
        txn.put(Cf::Node, b"b".to_vec(), b"new".to_vec());
        txn.delete(Cf::Node, b"c".to_vec());
        txn.put(Cf::Node, b"d".to_vec(), b"inserted".to_vec());
        txn.put(Cf::Node, b"e".to_vec(), b"outside".to_vec());
        txn.put(Cf::Pk, b"d".to_vec(), b"other-cf".to_vec());

        assert_eq!(
            txn.scan_range(Cf::Node, b"b", b"e").unwrap(),
            vec![
                (b"b".to_vec(), b"new".to_vec()),
                (b"d".to_vec(), b"inserted".to_vec()),
            ]
        );
        assert!(txn.scan_range(Cf::Node, b"e", b"e").unwrap().is_empty());
        assert!(txn.scan_range(Cf::Node, b"f", b"b").unwrap().is_empty());
    }

    #[test]
    fn scan_range_uses_the_transaction_snapshot() {
        let (_d, _r, db) = open();
        let mut seed = db.begin();
        seed.put(Cf::Node, b"b".to_vec(), b"initial".to_vec());
        seed.commit().unwrap();

        let mut reader = db.begin();
        let mut writer = db.begin();
        writer.put(Cf::Node, b"b".to_vec(), b"later".to_vec());
        writer.put(Cf::Node, b"c".to_vec(), b"later".to_vec());
        writer.commit().unwrap();

        assert_eq!(
            reader.scan_range(Cf::Node, b"b", b"d").unwrap(),
            vec![(b"b".to_vec(), b"initial".to_vec())]
        );
        reader.put(Cf::Node, b"c".to_vec(), b"own".to_vec());
        assert_eq!(
            reader.scan_range(Cf::Node, b"b", b"d").unwrap(),
            vec![
                (b"b".to_vec(), b"initial".to_vec()),
                (b"c".to_vec(), b"own".to_vec()),
            ]
        );
    }

    #[test]
    fn a_dropped_transaction_leaves_no_trace() {
        let (_d, _r, db) = open();
        let mut t = db.begin();
        t.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        drop(t);
        assert_eq!(db.begin().get(Cf::Node, b"a").unwrap(), None);
        let mut again = db.begin();
        again.put(Cf::Node, b"a".to_vec(), b"2".to_vec());
        again.commit().unwrap();
    }

    // Additional tests beyond the brief: the plan's carried-over review rule
    // requires every public function and every error variant to be exercised
    // by at least one test. None of the six tests above call `Txn::database`,
    // inspect what `commit`'s returned sequence actually means, or ever reach
    // `TxnError::Store` (as opposed to `TxnError::Conflict`), so they are
    // added here.

    #[test]
    fn database_returns_the_originating_database() {
        let (_d, _r, db) = open();
        let t = db.begin();
        assert!(std::ptr::eq(t.database(), &db));
    }

    #[test]
    fn commit_sequence_increases_on_writes_and_a_read_only_commit_is_a_no_op() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        t1.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        let seq1 = t1.commit().unwrap();

        // A transaction that writes nothing has nothing to order against
        // later commits, so it must not advance the shared sequence.
        let read_only = db.begin();
        let seq_noop = read_only.commit().unwrap();
        assert_eq!(seq_noop, seq1);

        let mut t2 = db.begin();
        t2.put(Cf::Node, b"b".to_vec(), b"2".to_vec());
        let seq2 = t2.commit().unwrap();
        assert!(seq2 > seq1);
    }

    #[test]
    fn a_native_write_refusal_quarantines_until_reopen_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        // Create every column family, then close the read-write handle so a
        // second, read-only handle can attach to the same path.
        let writable = Database::open(dir.path(), &res).unwrap();
        let mut seed = writable.begin();
        seed.put(Cf::Node, b"seed".to_vec(), b"committed".to_vec());
        assert_eq!(seed.commit().unwrap(), 1);
        drop(writable);

        let opts = Database::read_only_options();
        let cfs = crate::db::COLUMN_FAMILIES
            .iter()
            .map(|name| rocksdb::ColumnFamilyDescriptor::new(*name, rocksdb::Options::default()));
        let ro = rocksdb::DB::open_cf_descriptors_read_only(&opts, dir.path(), cfs, false).unwrap();
        let db = Database::for_test(ro, 1_000_000);
        assert_eq!(db.commit_sequence(), Some(1));
        assert_eq!(db.begin().snapshot_commit_sequence(), Some(1));

        let mut t = db.begin();
        t.put(Cf::Node, b"a".to_vec(), b"1".to_vec());
        match t.commit() {
            Err(TxnError::Store(StoreError::Rocks(_))) => {}
            other => {
                panic!("expected TxnError::Store for a write against a read-only db, got {other:?}")
            }
        }
        // Native write errors share a conservative outcome-unknown policy,
        // even when this test's read-only handle proves nothing was applied.
        assert_eq!(db.commit_sequence(), None);
        assert_eq!(db.begin().snapshot_commit_sequence(), None);
        assert_eq!(db.begin().get(Cf::Node, b"a").unwrap(), None);
        let mut blocked = db.begin();
        blocked.put(Cf::Node, b"blocked".to_vec(), b"1".to_vec());
        assert!(matches!(
            blocked.commit(),
            Err(TxnError::Store(StoreError::Corrupt(_)))
        ));
        drop(db);
        let reopened = Database::open(dir.path(), &res).unwrap();
        assert_eq!(reopened.commit_sequence(), Some(1));
        assert_eq!(reopened.begin().get(Cf::Node, b"a").unwrap(), None);
        assert_eq!(reopened.begin().get(Cf::Node, b"blocked").unwrap(), None);
        let mut resumed = reopened.begin();
        resumed.put(Cf::Node, b"resumed".to_vec(), b"2".to_vec());
        assert_eq!(resumed.commit().unwrap(), 2);
    }

    // Fix round 1 (review of the tests above found the dependency check
    // unproven): `first_committer_wins_on_a_dependency` has both
    // transactions `put` the same key, so the write-write overlap alone
    // explains the conflict — deleting `get_for_update`'s dependency
    // tracking entirely leaves it (and every other test above) green. These
    // three isolate `get_for_update` from any write-write overlap.

    #[test]
    fn get_for_update_conflicts_even_when_the_writes_are_disjoint() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        assert_eq!(t1.get_for_update(Cf::Pk, b"pk:1").unwrap(), None);
        // t1 writes a different key than the one it depends on.
        t1.put(Cf::Node, b"other".to_vec(), b"1".to_vec());
        t2.put(Cf::Pk, b"pk:1".to_vec(), b"id".to_vec());
        t2.commit().unwrap();
        assert!(matches!(t1.commit(), Err(TxnError::Conflict)));
    }

    #[test]
    fn a_read_only_get_for_update_dependency_also_conflicts() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        assert_eq!(t1.get_for_update(Cf::Pk, b"pk:1").unwrap(), None);
        // t1 writes nothing at all; the dependency alone must still conflict.
        t2.put(Cf::Pk, b"pk:1".to_vec(), b"id".to_vec());
        t2.commit().unwrap();
        assert!(matches!(t1.commit(), Err(TxnError::Conflict)));
    }

    #[test]
    fn plain_get_creates_no_dependency_and_the_commit_succeeds() {
        let (_d, _r, db) = open();
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        assert_eq!(t1.get(Cf::Pk, b"pk:1").unwrap(), None);
        t2.put(Cf::Pk, b"pk:1".to_vec(), b"id".to_vec());
        t2.commit().unwrap();
        t1.put(Cf::Node, b"other".to_vec(), b"1".to_vec());
        t1.commit().unwrap();
    }

    // Fix round 1 (review found the committer's history unbounded: it grows
    // for as long as any transaction stays open, and rescanning it under the
    // global lock cost 8.3 ms at 5M entries). `StoreConfig::conflict_history_keys`
    // caps it; this proves the cap is actually enforced and that eviction
    // beyond the safe horizon is reported as a conflict instead of silently
    // skipped.
    #[test]
    fn a_long_reader_does_not_make_disjoint_writers_conflict() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig {
            conflict_history_keys: 4,
            ..StoreConfig::for_tests()
        });
        let db = Database::open(dir.path(), &res).unwrap();
        // A read-only snapshot held open across many commits.
        let reader = db.begin();
        reader.get(Cf::Node, b"anything").unwrap();
        let mut writer = db.begin();
        writer.put(Cf::Node, b"writer".to_vec(), b"w".to_vec());
        // Twelve disjoint commits (two history keys each with the sequence
        // marker): six times the cap, under the hard cap of eight times.
        for i in 0..12u8 {
            let mut filler = db.begin();
            filler.put(Cf::Node, vec![b'f', i], b"x".to_vec());
            filler.commit().unwrap();
        }
        writer.commit().unwrap();
        // A real write-write overlap still conflicts after the history grew.
        let mut first = db.begin();
        let mut second = db.begin();
        first.put(Cf::Node, b"same".to_vec(), b"1".to_vec());
        second.put(Cf::Node, b"same".to_vec(), b"2".to_vec());
        first.commit().unwrap();
        assert!(matches!(second.commit(), Err(TxnError::Conflict)));
        drop(reader);
    }

    #[test]
    fn a_transaction_older_than_the_pruned_history_conflicts_on_any_touch() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = StoreConfig {
            conflict_history_keys: 2,
            ..StoreConfig::for_tests()
        };
        let res = Resources::new(cfg);
        let db = Database::open(dir.path(), &res).unwrap();

        // Stays open across every filler commit below, so it predates all of them.
        let mut older = db.begin();

        // Three single-key commits exceed the cap of 2, forcing an eviction
        // that `older` (still active, started before all of them) could have
        // depended on.
        let mut filler1 = db.begin();
        filler1.put(Cf::Node, b"f1".to_vec(), b"1".to_vec());
        filler1.commit().unwrap();
        let mut filler2 = db.begin();
        filler2.put(Cf::Node, b"f2".to_vec(), b"2".to_vec());
        filler2.commit().unwrap();
        let mut filler3 = db.begin();
        filler3.put(Cf::Node, b"f3".to_vec(), b"3".to_vec());
        filler3.commit().unwrap();

        older.put(Cf::Node, b"own-key".to_vec(), b"x".to_vec());
        assert!(matches!(older.commit(), Err(TxnError::Conflict)));

        // A transaction that began after the pruning is unaffected and commits normally.
        let mut fresh = db.begin();
        fresh.put(Cf::Node, b"fresh".to_vec(), b"y".to_vec());
        fresh.commit().unwrap();
    }

    // Fix round 1, finding 3 (not one of the ruling's verbatim test asks, but
    // the carried-over rule requires every guarantee this fix adds to be
    // exercised): `begin`/`commit` used to `.expect()` the committer lock, so
    // a panic on any thread holding it would poison it and then panic every
    // later transaction too. Poisons the raw `Mutex` directly (bypassing the
    // `Committer::lock` helper under test) from a scoped thread, then proves
    // neither `begin` nor `commit` panics afterward, and that recovery is
    // conservative: `old` began before the poisoning and touched nothing that
    // actually overlaps with what was committed in the meantime, yet still
    // has to retry, because the recovery cannot tell "poisoned cleanly" apart
    // from "poisoned mid-update".
    #[test]
    fn a_poisoned_committer_recovers_and_forces_older_transactions_to_retry() {
        let (_d, _r, db) = open();

        // Begins before anything commits, so it predates the commit below.
        let mut old = db.begin();

        let mut seed = db.begin();
        seed.put(Cf::Node, b"seed".to_vec(), b"1".to_vec());
        seed.commit().unwrap();

        // Poison the committer's lock from another thread. `old` is still
        // active, so this commit's history entry survives to be poisoned
        // instead of being pruned away.
        let panicked = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _guard = db.committer.state.lock().unwrap();
                    panic!("simulated panic while holding the committer lock");
                })
                .join()
                .is_err()
        });
        assert!(panicked, "expected the spawned thread to panic");

        // Neither begin() nor commit() panics on the now-poisoned lock, and
        // `old` — old enough to have missed the poisoned update — retries
        // even though its own write ("anything") never touched "seed".
        old.put(Cf::Node, b"anything".to_vec(), b"x".to_vec());
        assert!(matches!(old.commit(), Err(TxnError::Conflict)));

        // A transaction that began after the poisoning is unaffected.
        let mut fresh = db.begin();
        fresh.put(Cf::Node, b"fresh-after-poison".to_vec(), b"y".to_vec());
        fresh.commit().unwrap();
    }

    // Follow-up (re-review of fix round 1, finding 1): `PoisonError::into_inner`
    // recovers the guard but leaves the `Mutex` marked poisoned, so without
    // `clear_poison()` the recovery above — including its `pruned_through`
    // bump against whatever `seq` is by then — reran on every later `begin`,
    // `commit` and `drop`. After one real poisoning, any transaction that
    // touched anything would get `Conflict` if another commit landed while it
    // was open, even with fully disjoint keys.
    #[test]
    fn poison_recovers_only_once_so_later_disjoint_transactions_still_both_commit() {
        let (_d, _r, db) = open();

        let panicked = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _guard = db.committer.state.lock().unwrap();
                    panic!("simulated panic while holding the committer lock");
                })
                .join()
                .is_err()
        });
        assert!(panicked, "expected the spawned thread to panic");

        // t1's begin() is the call that recovers from the poisoning above.
        let mut t1 = db.begin();
        let mut t2 = db.begin();
        t1.put(Cf::Node, b"disjoint-a".to_vec(), b"1".to_vec());
        t2.put(Cf::Node, b"disjoint-b".to_vec(), b"2".to_vec());
        // t1's commit is a second lock() call, and it writes (advancing the
        // shared sequence) while t2 is still open. If the poison flag were
        // still set, this commit would re-run the recovery and re-raise
        // pruned_through past t2's start, conflicting t2 below even though
        // t2 never touched "disjoint-a".
        t1.commit().unwrap();
        t2.commit().unwrap();
    }

    // Task 9 fix round 1 (reviewer Critical: a concurrent merge_edge that
    // commits before a detach_delete which never saw the new edge leaves a
    // dangling edge, because `scan_prefix` records no dependency on the
    // range it read). `scan_prefix_for_update` is the new public function
    // that closes this; it needs its own direct tests, independent of
    // graph.rs's higher-level detach_delete/merge_edge behavior.

    #[test]
    fn scan_prefix_for_update_conflicts_on_a_write_under_the_prefix_that_lands_after_start() {
        let (_d, _r, db) = open();
        let mut reader = db.begin();
        let mut writer = db.begin();
        // The prefix is empty of writes at this point; the scan alone must
        // still record the dependency (a phantom-read guard).
        assert!(reader
            .scan_prefix_for_update(Cf::Out, b"p:")
            .unwrap()
            .is_empty());
        writer.put(Cf::Out, b"p:1".to_vec(), b"x".to_vec());
        writer.commit().unwrap();
        // reader itself writes nothing; the range dependency alone must conflict.
        assert!(matches!(reader.commit(), Err(TxnError::Conflict)));
    }

    #[test]
    fn scan_prefix_for_update_does_not_conflict_on_a_write_outside_the_prefix_or_cf() {
        let (_d, _r, db) = open();
        let mut reader = db.begin();
        let mut writer = db.begin();
        assert!(reader
            .scan_prefix_for_update(Cf::Out, b"p:")
            .unwrap()
            .is_empty());
        // Same cf, a key that does not start with "p:".
        writer.put(Cf::Out, b"q:1".to_vec(), b"x".to_vec());
        // Same key bytes, a different cf.
        writer.put(Cf::In, b"p:1".to_vec(), b"y".to_vec());
        writer.commit().unwrap();
        reader.put(Cf::Node, b"unrelated".to_vec(), b"1".to_vec());
        reader.commit().unwrap();
    }
}

#[cfg(test)]
mod group_commit_tests {
    use super::*;
    use crate::db::{Database, Resources, StoreConfig};
    use std::time::Duration;

    fn open() -> (tempfile::TempDir, Resources, Database) {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        (dir, res, db)
    }

    fn until(db: &Database, done: impl Fn(&CommitState) -> bool) {
        // A deadline, not a count of sleeps: on a loaded machine a sleep can
        // take far longer than asked, and spawned threads can wait for a core.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while std::time::Instant::now() < deadline {
            if done(&db.committer.lock()) {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("committer never reached the expected state");
    }

    #[test]
    fn concurrent_commits_are_durable_and_their_sequences_gap_free() {
        let (dir, res, db) = open();
        // Hold the first group after its write until every other thread's
        // commit is waiting, so at least one group holds several commits.
        let (release, gate) = std::sync::mpsc::channel();
        db.committer.lock().after_write = Some(gate);
        let mut sequences: Vec<u64> = std::thread::scope(|scope| {
            let db_ref = &db;
            scope.spawn(move || {
                until(db_ref, |st| {
                    st.writing && st.queue.len() + st.largest_group == 8
                });
                release.send(()).unwrap();
            });
            let workers: Vec<_> = (0..8u8)
                .map(|thread| {
                    let db = &db;
                    scope.spawn(move || {
                        (0..25u8)
                            .map(|i| {
                                let mut txn = db.begin();
                                txn.put(Cf::Note, vec![thread, i], vec![i]);
                                txn.commit().unwrap()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|worker| {
                    let own = worker.join().unwrap();
                    assert!(own.windows(2).all(|pair| pair[0] < pair[1]));
                    own
                })
                .collect()
        });
        sequences.sort_unstable();
        assert_eq!(sequences, (1..=200).collect::<Vec<_>>());
        assert_eq!(db.commit_sequence(), Some(200));
        {
            let st = db.committer.lock();
            assert!(st.largest_group >= 4, "largest group {}", st.largest_group);
            assert!(st.groups < 200);
            assert_eq!(st.synced_through, 200);
        }
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(200));
        let txn = db.begin();
        for thread in 0..8u8 {
            for i in 0..25u8 {
                assert_eq!(txn.get(Cf::Note, &[thread, i]).unwrap(), Some(vec![i]));
            }
        }
    }

    #[test]
    fn a_conflicting_commit_fails_while_the_rest_of_its_group_commits() {
        let (dir, res, db) = open();
        let (release, gate) = std::sync::mpsc::channel();
        db.committer.lock().after_write = Some(gate);
        std::thread::scope(|scope| {
            let db = &db;
            let mut zero = db.begin();
            zero.put(Cf::Note, b"zero".to_vec(), b"0".to_vec());
            let zero = scope.spawn(move || zero.commit());
            // The leader has written its group and holds it before publishing. `writing`
            // is set just before the write lands: on a loaded machine, wait for it to land.
            until(db, |st| st.writing);
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            let during = loop {
                let during = db.begin();
                if during.snapshot_commit_sequence().is_some()
                    || std::time::Instant::now() > deadline
                {
                    break during;
                }
                drop(during);
                std::thread::sleep(Duration::from_millis(5));
            };
            assert_eq!(during.snapshot_commit_sequence(), Some(1));
            assert_eq!(during.get(Cf::Note, b"zero").unwrap(), Some(b"0".to_vec()));
            assert_eq!(db.commit_sequence(), None);

            let mut first = db.begin();
            let mut loser = db.begin();
            let mut third = db.begin();
            first.put(Cf::Note, b"shared".to_vec(), b"first".to_vec());
            loser.put(Cf::Note, b"shared".to_vec(), b"loser".to_vec());
            third.put(Cf::Note, b"third".to_vec(), b"3".to_vec());
            // Seeing a written but unpublished group is not a conflict.
            let mut after = db.begin();
            after.put(Cf::Note, b"zero".to_vec(), b"after".to_vec());
            let first = scope.spawn(move || first.commit());
            until(db, |st| st.queue.len() == 1);
            assert!(matches!(loser.commit(), Err(TxnError::Conflict)));
            let third = scope.spawn(move || third.commit());
            let after = scope.spawn(move || after.commit());
            until(db, |st| st.queue.len() == 3);
            release.send(()).unwrap();
            assert_eq!(zero.join().unwrap().unwrap(), 1);
            assert_eq!(first.join().unwrap().unwrap(), 2);
            let mut rest = [
                third.join().unwrap().unwrap(),
                after.join().unwrap().unwrap(),
            ];
            rest.sort_unstable();
            assert_eq!(rest, [3, 4]);
            assert_eq!(db.committer.lock().groups, 2);
        });
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(4));
        let txn = db.begin();
        assert_eq!(
            txn.get(Cf::Note, b"shared").unwrap(),
            Some(b"first".to_vec())
        );
        assert_eq!(txn.get(Cf::Note, b"third").unwrap(), Some(b"3".to_vec()));
        assert_eq!(txn.get(Cf::Note, b"zero").unwrap(), Some(b"after".to_vec()));
    }

    #[test]
    fn a_full_disk_refuses_the_commit_and_writes_resume_when_space_is_back() {
        let (_dir, _res, mut db) = open();
        let reserve = std::mem::replace(&mut db.disk_reserve, u64::MAX);
        let mut tx = db.begin();
        tx.put(Cf::Meta, b"full".to_vec(), vec![1]);
        assert!(matches!(
            tx.commit(),
            Err(TxnError::Store(StoreError::DiskFull { .. }))
        ));
        assert!(db.low_disk().is_some());
        // Reads and empty commits need no space.
        let tx = db.begin();
        assert_eq!(tx.get(Cf::Meta, b"full").unwrap(), None);
        tx.commit().unwrap();

        db.disk_reserve = reserve;
        assert!(db.low_disk().is_none());
        for key in [b"a", b"b"] {
            let mut tx = db.begin();
            tx.put(Cf::Meta, key.to_vec(), vec![2]);
            tx.commit().unwrap();
        }
        // Between half the reserve and all of it only what removes more than it adds goes in.
        let (free, _) = crate::db::volume_bytes(db.directory()).unwrap();
        db.disk_reserve = free / 2 * 3;
        let mut tx = db.begin();
        tx.put(Cf::Meta, b"full".to_vec(), vec![1]);
        tx.delete(Cf::Meta, b"a".to_vec());
        assert!(matches!(
            tx.commit(),
            Err(TxnError::Store(StoreError::DiskFull { .. }))
        ));
        let mut tx = db.begin();
        tx.delete(Cf::Meta, b"a".to_vec());
        tx.commit().unwrap();
        db.disk_reserve = reserve;
        let mut tx = db.begin();
        tx.put(Cf::Meta, b"full".to_vec(), vec![2]);
        tx.commit().unwrap();
        let tx = db.begin();
        assert_eq!(tx.get(Cf::Meta, b"full").unwrap(), Some(vec![2]));
    }

    #[test]
    fn memtables_are_a_quarter_of_a_small_budget() {
        let (dir, _res, _db) = open();
        let options = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.to_string_lossy().contains("OPTIONS-"))
            .max()
            .unwrap();
        let options = std::fs::read_to_string(options).unwrap();
        // 16 MiB budget in `StoreConfig::for_tests`.
        assert!(options.contains("  write_buffer_size=4194304"), "{options}");
    }

    #[test]
    fn a_failed_group_write_fails_every_commit_queued_behind_it() {
        let (dir, res, db) = open();
        let (release, gate) = std::sync::mpsc::channel();
        {
            let mut st = db.committer.lock();
            st.after_write = Some(gate);
            let invalid = dir.path().join("not-a-database");
            std::fs::write(&invalid, b"file").unwrap();
            let native = rocksdb::DB::open_default(&invalid).err().unwrap();
            st.fail_after_write = Some(StoreError::Rocks(native));
        }
        std::thread::scope(|scope| {
            let db = &db;
            let mut leader = db.begin();
            leader.put(Cf::Note, b"leader".to_vec(), vec![1]);
            let leader = scope.spawn(move || leader.commit());
            until(db, |st| st.writing);
            let mut queued = db.begin();
            queued.put(Cf::Note, b"queued".to_vec(), vec![2]);
            let queued = scope.spawn(move || queued.commit());
            until(db, |st| st.queue.len() == 1);
            release.send(()).unwrap();
            // Written, then reported failed: the outcome is unknown.
            assert!(matches!(
                leader.join().unwrap(),
                Err(TxnError::Store(StoreError::Rocks(_)))
            ));
            // Never written: rolled back.
            assert!(matches!(
                queued.join().unwrap(),
                Err(TxnError::Store(StoreError::Corrupt(_)))
            ));
        });
        assert_eq!(db.commit_sequence(), None);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(1));
        assert_eq!(db.begin().get(Cf::Note, b"queued").unwrap(), None);
    }

    #[test]
    fn every_member_of_a_failed_group_gets_the_error_and_none_is_written() {
        let (dir, res, db) = open();
        let (release, gate) = std::sync::mpsc::channel();
        db.committer.lock().after_write = Some(gate);
        std::thread::scope(|scope| {
            let db = &db;
            let mut leader = db.begin();
            leader.put(Cf::Note, b"leader".to_vec(), vec![1]);
            let leader = scope.spawn(move || leader.commit());
            until(db, |st| st.writing);
            {
                let invalid = dir.path().join("not-a-database");
                std::fs::write(&invalid, b"file").unwrap();
                let native = rocksdb::DB::open_default(&invalid).err().unwrap();
                db.committer.lock().fail_group_write = Some(StoreError::Rocks(native));
            }
            let members: Vec<_> = [b"first", b"other"]
                .into_iter()
                .enumerate()
                .map(|(queued, key)| {
                    let mut txn = db.begin();
                    txn.put(Cf::Note, key.to_vec(), vec![2]);
                    let member = scope.spawn(move || txn.commit());
                    until(db, |st| st.queue.len() == queued + 1);
                    member
                })
                .collect();
            release.send(()).unwrap();
            assert_eq!(leader.join().unwrap().unwrap(), 1);
            for member in members {
                assert!(matches!(
                    member.join().unwrap(),
                    Err(TxnError::Store(StoreError::Rocks(_)))
                ));
            }
            let st = db.committer.lock();
            assert_eq!((st.groups, st.largest_group), (2, 2));
        });
        assert_eq!(db.commit_sequence(), None);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(1));
        let txn = db.begin();
        assert_eq!(txn.get(Cf::Note, b"leader").unwrap(), Some(vec![1]));
        assert_eq!(txn.get(Cf::Note, b"first").unwrap(), None);
        assert_eq!(txn.get(Cf::Note, b"other").unwrap(), None);
    }

    /// Waits at most ten seconds for a commit running on another thread.
    /// A blocked commit would also block the test's thread scope forever, so
    /// a timeout aborts the test binary instead of hanging it.
    fn result_within<T>(receiver: &std::sync::mpsc::Receiver<T>) -> T {
        receiver
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| {
                eprintln!("a commit blocked instead of failing");
                std::process::abort()
            })
    }

    #[test]
    fn a_leader_that_panics_after_its_write_fails_its_group_without_blocking_anyone() {
        let (dir, res, db) = open();
        let (release, gate) = std::sync::mpsc::channel();
        db.committer.lock().after_write = Some(gate);
        std::thread::scope(|scope| {
            let db = &db;
            let mut zero = db.begin();
            zero.put(Cf::Note, b"zero".to_vec(), vec![0]);
            let zero = scope.spawn(move || zero.commit());
            until(db, |st| st.writing);
            // The next group (two members) has a leader that panics after writing.
            db.committer.lock().panic_after_group_write = true;
            let (sender, results) = std::sync::mpsc::channel();
            let members: Vec<_> = [b"first", b"other"]
                .into_iter()
                .enumerate()
                .map(|(queued, key)| {
                    let mut txn = db.begin();
                    txn.put(Cf::Note, key.to_vec(), vec![1]);
                    let sender = sender.clone();
                    let member = scope.spawn(move || {
                        let result = txn.commit();
                        let _ = sender.send(result.map_err(|error| error.to_string()));
                    });
                    until(db, |st| st.queue.len() == queued + 1);
                    member
                })
                .collect();
            release.send(()).unwrap();
            assert_eq!(zero.join().unwrap().unwrap(), 1);
            // One member led and panicked; the other learns its outcome is unknown.
            let outcome = result_within(&results);
            assert!(outcome.unwrap_err().contains("outcome unknown"));
            let panicked = members
                .into_iter()
                .map(|member| member.join().is_err())
                .filter(|panicked| *panicked)
                .count();
            assert_eq!(panicked, 1);
            // Later work fails cleanly instead of waiting for the lost leader.
            let (sender, later) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let mut txn = db.begin();
                txn.put(Cf::Note, b"later".to_vec(), vec![2]);
                let _ = sender.send(txn.commit().is_err());
            });
            assert!(result_within(&later));
            let checkpoint = dir.path().join("checkpoint");
            assert!(db.checkpoint(&checkpoint).is_err());
        });
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        // The group was written: no gap, and the next commit continues after it.
        assert_eq!(db.commit_sequence(), Some(3));
        let mut next = db.begin();
        next.put(Cf::Note, b"next".to_vec(), vec![3]);
        assert_eq!(next.commit().unwrap(), 4);
    }

    #[test]
    fn a_panic_while_joining_the_queue_leaves_no_sequence_gap() {
        let (dir, res, db) = open();
        db.committer.lock().panic_on_enqueue = true;
        std::thread::scope(|scope| {
            let db = &db;
            let mut lost = db.begin();
            lost.put(Cf::Note, b"lost".to_vec(), vec![0]);
            assert!(scope.spawn(move || lost.commit()).join().is_err());
        });
        let mut next = db.begin();
        next.put(Cf::Note, b"next".to_vec(), vec![1]);
        assert_eq!(next.commit().unwrap(), 1);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(1));
        assert_eq!(db.begin().get(Cf::Note, b"lost").unwrap(), None);
    }

    #[test]
    fn every_acknowledged_commit_follows_a_synced_write() {
        let (_dir, _res, db) = open();
        assert!(db.statistics.is_some());
        std::thread::scope(|scope| {
            for thread in 0..4u8 {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..20u8 {
                        let mut txn = db.begin();
                        txn.put(Cf::Note, vec![thread, i], vec![i]);
                        // `commit` itself asserts the sync before acknowledging.
                        txn.commit().unwrap();
                    }
                });
            }
        });
        let syncs = db.wal_syncs().unwrap();
        let st = db.committer.lock();
        assert_eq!(st.synced_through, 80);
        assert!(syncs >= st.groups as u64);
    }

    #[test]
    fn an_external_publish_waits_for_the_group_in_flight_and_fails_older_writers_closed() {
        let (dir, res, db) = open();
        let (release, gate) = std::sync::mpsc::channel();
        db.committer.lock().after_write = Some(gate);
        std::thread::scope(|scope| {
            let db = &db;
            let mut older = db.begin();
            older.put(Cf::Note, b"older".to_vec(), vec![1]);
            let mut zero = db.begin();
            zero.put(Cf::Note, b"zero".to_vec(), vec![0]);
            let zero = scope.spawn(move || zero.commit());
            until(db, |st| st.writing);
            let publish = scope.spawn(move || {
                db.committer
                    .publish_external(db, &Default::default(), |batch| {
                        batch.put_cf(&db.cf("note")?, b"external", [9]);
                        Ok(())
                    })
            });
            until(db, |st| st.draining == 1);
            release.send(()).unwrap();
            assert_eq!(zero.join().unwrap().unwrap(), 1);
            assert_eq!(publish.join().unwrap().unwrap(), 2);
            assert!(matches!(older.commit(), Err(TxnError::Conflict)));
        });
        let mut fresh = db.begin();
        fresh.put(Cf::Note, b"fresh".to_vec(), vec![3]);
        assert_eq!(fresh.commit().unwrap(), 3);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.commit_sequence(), Some(3));
        let txn = db.begin();
        assert_eq!(txn.get(Cf::Note, b"external").unwrap(), Some(vec![9]));
        assert_eq!(txn.get(Cf::Note, b"older").unwrap(), None);
    }

    #[test]
    fn an_external_publish_counts_only_syncs_of_its_own_marker_write() {
        let (_dir, _res, db) = open();
        let note = db.cf("note").unwrap();
        // The publish closure itself syncs the WAL, as a blocking flush might.
        let seq = db
            .committer
            .publish_external(&db, &Default::default(), |batch| {
                let mut sync = rocksdb::WriteOptions::default();
                sync.set_sync(true);
                db.db.put_cf_opt(&note, b"early", [1], &sync)?;
                batch.put_cf(&note, b"external", [9]);
                Ok(())
            })
            .unwrap();
        // The marker write must have been synced after the closure's sync.
        assert_eq!(db.committer.lock().synced_through, seq);
    }

    #[test]
    fn concatenated_batches_keep_every_record_in_order() {
        let (_dir, _res, db) = open();
        let note = db.cf("note").unwrap();
        let batches: Vec<_> = (0..3u8)
            .map(|i| {
                let mut batch = rocksdb::WriteBatch::default();
                batch.put_cf(&note, [i], [i]);
                batch.put_cf(&note, b"last", [i]);
                batch
            })
            .collect();
        let batch = concat(batches).unwrap();
        assert_eq!(batch.len(), 6);
        db.db.write(batch).unwrap();
        let txn = db.begin();
        for i in 0..3u8 {
            assert_eq!(txn.get(Cf::Note, &[i]).unwrap(), Some(vec![i]));
        }
        assert_eq!(txn.get(Cf::Note, b"last").unwrap(), Some(vec![2]));
    }
}

/// Pending writes, and whether each leaves its key in place.
type StagedKeys<'t> = Box<dyn Iterator<Item = (&'t Vec<u8>, bool)> + 't>;

/// See [`Txn::walk_keys`].
pub struct KeyWalk<'t> {
    disk: rocksdb::DBRawIteratorWithThreadMode<'t, rocksdb::DB>,
    staged: std::iter::Peekable<StagedKeys<'t>>,
    back: bool,
}

impl KeyWalk<'_> {
    pub fn next_key(&mut self) -> Result<Option<Vec<u8>>, StoreError> {
        loop {
            self.disk.status()?;
            let order = match (self.disk.key(), self.staged.peek()) {
                (None, None) => return Ok(None),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(disk), Some((staged, _))) if self.back => staged.as_slice().cmp(disk),
                (Some(disk), Some((staged, _))) => disk.cmp(staged.as_slice()),
            };
            let mut found = None;
            if order.is_le() {
                found = self.disk.key().map(<[u8]>::to_vec);
                if self.back {
                    self.disk.prev();
                } else {
                    self.disk.next();
                }
            }
            if order.is_ge() {
                found = self
                    .staged
                    .next()
                    .and_then(|(key, kept)| kept.then(|| key.clone()));
            }
            if found.is_some() {
                return Ok(found);
            }
        }
    }
}

/// See [`Txn::sorted_reader`].
pub struct SortedReader<'t, 'db> {
    _place: Option<ReadaheadPlace>,
    txn: &'t Txn<'db>,
    cf: Cf,
    disk: rocksdb::DBRawIteratorWithThreadMode<'t, rocksdb::DB>,
    /// The key asked last; `None` before the first.
    last: Option<Vec<u8>>,
}

/// Forward steps tried before a reader seeks instead.
const SORTED_STEPS: usize = 16;

impl SortedReader<'_, '_> {
    /// `visit` gets the value of `key`, as [`Txn::with_get`] would. Keys are expected in
    /// ascending order; a key below the previous one still answers correctly, by a seek.
    pub fn with_get<E: From<StoreError>, R>(
        &mut self,
        key: &[u8],
        visit: impl FnOnce(Option<&[u8]>) -> Result<R, E>,
    ) -> Result<R, E> {
        if !self.txn.writes.is_empty() {
            if let Some(value) = self.txn.writes.get(&(self.cf, key.to_vec())) {
                return visit(value.as_deref());
            }
        }
        let behind = self.last.as_deref().is_none_or(|last| key < last);
        let last = self.last.get_or_insert_with(Vec::new);
        last.clear();
        last.extend_from_slice(key);
        let mut steps = 0;
        if !behind {
            while self.disk.key().is_some_and(|at| at < key) && steps < SORTED_STEPS {
                self.disk.next();
                steps += 1;
            }
        }
        if behind || self.disk.key().is_some_and(|at| at < key) {
            self.disk.seek(key);
        }
        self.disk.status().map_err(StoreError::from)?;
        match self.disk.key() {
            Some(at) if at == key => visit(self.disk.value()),
            _ => visit(None),
        }
    }
}
