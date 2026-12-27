//! Sync WAL-backed consensus metadata.
//!
//! The graphs of a voter are durable state already, so a Raft snapshot is only a marker: "all of
//! this is applied here", and the log before it can go. Its data is made when a voter needs it: a
//! checkpoint of the graphs and of this store, taken while nothing is applied.
// OpenRaft storage traits require their unboxed upstream StorageError (224 bytes).
#![allow(clippy::result_large_err)]
use crate::{snapshot, Application, Command, Reply, TypeConfig};
use openraft::storage::{LogFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{
    BasicNode, Entry, EntryPayload, LogId, LogState, OptionalSend, RaftLogReader,
    RaftSnapshotBuilder, Snapshot, SnapshotMeta, StorageError, StorageIOError, StoredMembership,
    Vote,
};
use rocksdb::{IteratorMode, Options, WriteBatch, WriteOptions, DB};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    fmt::Debug,
    ops::{Bound, RangeBounds},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

type Error = StorageError<u64>;
const VOTE: &[u8] = b"Mvote";
const COMMITTED: &[u8] = b"Mcommitted";
const APPLIED: &[u8] = b"Mapplied";
const MEMBERSHIP: &[u8] = b"Mmembership";
const BYTES: &[u8] = b"Mbytes";
const REGISTRY_INITIALIZED: &[u8] = b"Mregistry_initialized";
/// The last log entry that was removed. Absent: the log goes back to entry zero.
const PURGED: &[u8] = b"Mpurged";
/// The outcome of a request is kept until this many log entries follow it, then forgotten on
/// every voter at the same entry. Voters must agree on it: a change needs a new log format.
pub const REQUEST_WINDOW: u64 = 1_000_000;
/// A snapshot being received, beside the consensus store. It holds [`GRAPHS`] and [`CONSENSUS`].
pub const INCOMING: &str = ".brainwire-incoming";
/// A whole snapshot that takes the place of this voter's state, now or at the next start.
pub const INSTALLING: &str = ".brainwire-installing";
pub const GRAPHS: &str = "graphs";
pub const CONSENSUS: &str = "consensus";
// Current cached replies encode a 32-byte digest and a small fixed-shape enum.
// Keep recovery validation bounded per record without materializing the ledger.
const MAX_CACHED_BYTES: usize = 1024;
fn error(message: impl ToString) -> Error {
    StorageIOError::write(&std::io::Error::other(message.to_string())).into()
}
fn key(index: u64) -> [u8; 9] {
    let mut k = [b'L'; 9];
    k[1..].copy_from_slice(&index.to_be_bytes());
    k
}
/// Which request entry `index` decided, for forgetting it later.
fn decided_key(index: u64) -> [u8; 9] {
    let mut k = key(index);
    k[0] = b'I';
    k
}
fn sync_dir(path: &Path) -> Result<(), Error> {
    std::fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(error)
}
fn dedupe_key(id: &str) -> Vec<u8> {
    let mut k = vec![b'D'];
    k.extend_from_slice(id.as_bytes());
    k
}
#[derive(Serialize, Deserialize)]
struct Cached {
    digest: [u8; 32],
    reply: Reply,
    /// The log entry that decided it. Absent only in a store of an earlier release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index: Option<u64>,
}
struct Inner {
    // Declared before `application`: the consensus log closes before the graph
    // stores are released, which `serve`'s shutdown relies on.
    db: DB,
    io: Mutex<()>,
    sm: Mutex<Option<String>>,
    application: Arc<dyn Application>,
    max_log_bytes: u64,
    window: u64,
    /// The voter's data directory, which holds the consensus store.
    root: PathBuf,
}
#[derive(Clone)]
pub struct Storage(Arc<Inner>);
#[derive(Clone)]
pub struct LogStore(Storage);
#[derive(Clone)]
pub struct StateMachine(Storage);
impl Storage {
    pub fn open(
        path: impl AsRef<Path>,
        max_log_bytes: u64,
        application: Arc<dyn Application>,
    ) -> Result<Self, Error> {
        Self::open_with_window(path, max_log_bytes, application, REQUEST_WINDOW)
    }
    /// For tests: the window is part of what voters agree on.
    #[doc(hidden)]
    pub fn open_with_window(
        path: impl AsRef<Path>,
        max_log_bytes: u64,
        application: Arc<dyn Application>,
        window: u64,
    ) -> Result<Self, Error> {
        let root = path.as_ref().parent().unwrap_or(Path::new("")).to_owned();
        if max_log_bytes == 0 {
            return Err(error("retained log cap must be positive"));
        }
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_paranoid_checks(true);
        let db = DB::open(&opts, path).map_err(error)?;
        let result = Self(Arc::new(Inner {
            db,
            io: Mutex::new(()),
            sm: Mutex::new(None),
            application,
            max_log_bytes,
            window: window.max(1),
            root,
        }));
        // A snapshot was being installed. The graphs are in place: the server moved them before
        // it opened them.
        let installing = result.0.root.join(INSTALLING);
        if installing.is_dir() {
            result.import(&installing)?;
        }
        // Reject unreadable consensus metadata before a voter starts serving.
        let _: Option<Vote<u64>> = result.read(VOTE)?;
        result.registry_initialized()?;
        let applied = result.last_applied()?;
        let purged = result.purged()?;
        let mut applied_membership = None;
        let mut without_index = false;
        let mut bytes = 0u64;
        let mut previous: Option<u64> = purged.map(|id| id.index);
        // OpenRaft's configured leader ordering includes node ID within a term.
        let mut previous_leader = purged.map(|id| id.leader_id);
        for item in result.0.db.iterator(IteratorMode::Start) {
            let (k, v) = item.map_err(error)?;
            if k.first() == Some(&b'D') {
                let id = std::str::from_utf8(&k[1..]).map_err(error)?;
                crate::types::validate_request_id(id).map_err(error)?;
                if v.len() > MAX_CACHED_BYTES {
                    return Err(error("cached request outcome exceeds recovery bound"));
                }
                let cached: Cached = serde_json::from_slice(&v).map_err(error)?;
                without_index |= cached.index.is_none();
                continue;
            }
            if k.first() != Some(&b'L') {
                continue;
            }
            if k.len() != 9 {
                return Err(error("invalid log key"));
            }
            if v.len() > crate::types::MAX_ENTRY_BYTES {
                return Err(error("retained entry exceeds transport bound"));
            }
            let e: Entry<TypeConfig> = serde_json::from_slice(&v).map_err(error)?;
            if k.as_ref() != key(e.log_id.index)
                || previous.map_or(Some(0), |p| p.checked_add(1)) != Some(e.log_id.index)
            {
                return Err(error("nonconsecutive or corrupt retained log"));
            }
            if previous_leader.is_some_and(|leader| e.log_id.leader_id < leader) {
                return Err(error("retained log leader regressed"));
            }
            if let EntryPayload::Normal(command) = &e.payload {
                command.validate().map_err(error)?;
                if without_index && applied.is_some_and(|last| e.log_id.index <= last.index) {
                    result.index_request(command.request_id(), e.log_id.index, applied)?;
                }
            }
            previous_leader = Some(e.log_id.leader_id);
            previous = Some(e.log_id.index);
            bytes = bytes
                .checked_add(v.len() as u64)
                .ok_or_else(|| error("log bytes overflow"))?;
            if applied.is_some_and(|last| e.log_id.index <= last.index) {
                if let EntryPayload::Membership(membership) = e.payload {
                    applied_membership = Some(StoredMembership::new(Some(e.log_id), membership));
                }
            }
        }
        if result.read::<u64>(BYTES)?.unwrap_or(0) != bytes {
            return Err(error("retained log accounting mismatch"));
        }
        if applied < purged {
            return Err(error("the log was removed past the applied state"));
        }
        if let Some(applied) = applied {
            if result.log_id(applied.index)? != Some(applied) {
                return Err(error("applied marker has no matching retained log"));
            }
        }
        // The applied membership must agree with retained history; never restore a missing,
        // stale or altered marker. Only a removed entry may have set one the log does not show.
        let membership = result.membership()?;
        if !match applied_membership {
            Some(retained) => membership == retained,
            None if membership.log_id().is_some() => *membership.log_id() <= purged,
            None => purged.is_none() && membership == StoredMembership::default(),
        } {
            return Err(error("applied membership does not match retained log"));
        }
        if let Some(committed) = result.committed()? {
            if result.log_id(committed.index)? != Some(committed) {
                return Err(error("committed marker has no matching retained log"));
            }
        }
        Ok(result)
    }
    pub fn log_store(&self) -> LogStore {
        LogStore(self.clone())
    }
    pub fn state_machine(&self) -> StateMachine {
        StateMachine(self.clone())
    }
    fn read<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>, Error> {
        self.0
            .db
            .get(key)
            .map_err(error)?
            .map(|v| serde_json::from_slice(&v).map_err(error))
            .transpose()
    }
    fn write(&self, batch: WriteBatch) -> Result<(), Error> {
        let mut opts = WriteOptions::default();
        opts.set_sync(true);
        self.0.db.write_opt(batch, &opts).map_err(error)
    }
    fn put<T: Serialize>(batch: &mut WriteBatch, key: &[u8], value: &T) -> Result<(), Error> {
        batch.put(key, serde_json::to_vec(value).map_err(error)?);
        Ok(())
    }
    pub fn lookup(&self, request_id: &str) -> Result<Option<Reply>, Error> {
        Ok(self
            .read::<Cached>(&dedupe_key(request_id))?
            .map(|c| c.reply))
    }
    /// No entry that this voter proposed is of a later term.
    pub fn vote(&self) -> Result<Option<Vote<u64>>, Error> {
        self.read(VOTE)
    }
    pub fn last_applied(&self) -> Result<Option<LogId<u64>>, Error> {
        self.read(APPLIED)
    }
    pub fn committed(&self) -> Result<Option<LogId<u64>>, Error> {
        Ok(self.read::<Option<LogId<u64>>>(COMMITTED)?.flatten())
    }
    pub fn membership(&self) -> Result<StoredMembership<u64, BasicNode>, Error> {
        Ok(self.read(MEMBERSHIP)?.unwrap_or_default())
    }
    /// Durable proof that a newly applied registry command initialized graph metadata.
    pub fn registry_initialized(&self) -> Result<bool, Error> {
        Ok(self.read(REGISTRY_INITIALIZED)?.unwrap_or(false))
    }
    fn purged(&self) -> Result<Option<LogId<u64>>, Error> {
        self.read(PURGED)
    }
    /// The entry at `index`, also when it is the last one that was removed.
    fn log_id(&self, index: u64) -> Result<Option<LogId<u64>>, Error> {
        if let Some(purged) = self.purged()?.filter(|purged| purged.index == index) {
            return Ok(Some(purged));
        }
        Ok(self
            .read::<Entry<TypeConfig>>(&key(index))?
            .map(|entry| entry.log_id))
    }
    /// A request that an earlier release decided at entry `index` gets the place that says when
    /// to forget it.
    fn index_request(
        &self,
        id: &str,
        index: u64,
        applied: Option<LogId<u64>>,
    ) -> Result<(), Error> {
        let k = dedupe_key(id);
        let Some(mut cached) = self.read::<Cached>(&k)?.filter(|c| c.index.is_none()) else {
            return Ok(());
        };
        let mut batch = WriteBatch::default();
        if applied.is_some_and(|last| index.saturating_add(self.0.window) <= last.index) {
            batch.delete(&k);
        } else {
            cached.index = Some(index);
            Self::put(&mut batch, &k, &cached)?;
            batch.put(decided_key(index), id);
        }
        self.0.db.write(batch).map_err(error)
    }
    /// The last entry to remove from the log so that about `keep` bytes stay. Never one that is
    /// not applied, nor one after `floor`.
    pub fn removable(&self, keep: u64, floor: u64) -> Result<Option<u64>, Error> {
        let mut bytes = self.log_bytes()?;
        let Some(applied) = self.last_applied()? else {
            return Ok(None);
        };
        let floor = floor.min(applied.index);
        let mut last = None;
        for item in self
            .0
            .db
            .iterator(IteratorMode::From(&key(0), rocksdb::Direction::Forward))
        {
            let (k, v) = item.map_err(error)?;
            if bytes <= keep || k.first() != Some(&b'L') || *k > key(floor)[..] {
                break;
            }
            bytes = bytes.saturating_sub(v.len() as u64);
            last = Some(u64::from_be_bytes(k[1..].try_into().map_err(error)?));
        }
        Ok(last)
    }
    /// Copies this voter's applied state, its log and its vote to `to`, on the same file system.
    /// Nothing is applied meanwhile, so the graphs and the markers belong together.
    pub fn checkpoint(&self, to: &Path) -> Result<(), Error> {
        std::fs::create_dir(to).map_err(error)?;
        let fatal = self.0.sm.lock().map_err(error)?;
        if let Some(reason) = fatal.as_ref() {
            return Err(error(reason));
        }
        self.0
            .application
            .checkpoint(&to.join(GRAPHS))
            .map_err(error)?;
        rocksdb::checkpoint::Checkpoint::new(&self.0.db)
            .and_then(|made| made.create_checkpoint(to.join(CONSENSUS)))
            .map_err(error)
    }
    /// The voter's data directory.
    pub fn root(&self) -> &Path {
        &self.0.root
    }
    /// [`Application::accepts`].
    pub fn accepts(&self, command: &Command) -> Result<(), String> {
        self.0.application.accepts(command)
    }
    /// What the snapshot received in [`INCOMING`] holds.
    pub fn incoming(&self) -> Result<SnapshotMeta<u64, BasicNode>, Error> {
        let copy = open_copy(&self.0.root.join(INCOMING).join(CONSENSUS))?;
        let applied: LogId<u64> = read_from(&copy, APPLIED)?
            .ok_or_else(|| error("the snapshot holds no applied state"))?;
        Ok(SnapshotMeta {
            last_log_id: Some(applied),
            last_membership: read_from(&copy, MEMBERSHIP)?.unwrap_or_default(),
            snapshot_id: applied.to_string(),
        })
    }
    fn install(&self, meta: &SnapshotMeta<u64, BasicNode>) -> Result<(), Error> {
        let mut fatal = self.0.sm.lock().map_err(error)?;
        if let Some(reason) = fatal.as_ref() {
            return Err(error(reason));
        }
        let result = (|| {
            if self.incoming()?.last_log_id != meta.last_log_id {
                return Err(error("another snapshot was received"));
            }
            let installing = self.0.root.join(INSTALLING);
            // From this rename on the snapshot wins: a stop in between ends at the next start.
            std::fs::rename(self.0.root.join(INCOMING), &installing).map_err(error)?;
            sync_dir(&self.0.root)?;
            self.0
                .application
                .install(&installing.join(GRAPHS))
                .map_err(error)?;
            self.import(&installing)
        })();
        if let Err(e) = &result {
            *fatal = Some(e.to_string());
        }
        result
    }
    /// Takes the request outcomes and the applied markers of the snapshot in `from`, keeps this
    /// voter's own vote, and ends the installation. Can be repeated from the start.
    fn import(&self, from: &Path) -> Result<(), Error> {
        let consensus = from.join(CONSENSUS);
        let copy = open_copy(&consensus)?;
        let applied: LogId<u64> = read_from(&copy, APPLIED)?
            .ok_or_else(|| error("the snapshot holds no applied state"))?;
        let _guard = self.0.io.lock().map_err(error)?;
        if self.last_applied()?.is_none_or(|own| own < applied) {
            let mut batch = WriteBatch::default();
            // Outcomes and their places: the keys that begin with `D` and with `I`.
            batch.delete_range(b"D".as_slice(), b"E".as_slice());
            batch.delete_range(b"I".as_slice(), b"J".as_slice());
            for item in copy.iterator(IteratorMode::Start) {
                let (k, v) = item.map_err(error)?;
                if matches!(k.first(), Some(b'D' | b'I')) {
                    batch.put(k, v);
                }
                if batch.size_in_bytes() > 4 << 20 {
                    self.write(std::mem::take(&mut batch))?;
                }
            }
            let follows = self.log_id(applied.index)? == Some(applied);
            let mut bytes = 0;
            for item in self
                .0
                .db
                .iterator(IteratorMode::From(&key(0), rocksdb::Direction::Forward))
            {
                let (k, v) = item.map_err(error)?;
                if k.first() != Some(&b'L') {
                    break;
                }
                if follows && *k > key(applied.index)[..] {
                    bytes += v.len() as u64;
                } else {
                    batch.delete(k);
                }
            }
            Self::put(&mut batch, BYTES, &bytes)?;
            for marker in [MEMBERSHIP, REGISTRY_INITIALIZED] {
                match copy.get(marker).map_err(error)? {
                    Some(value) => batch.put(marker, value),
                    None => batch.delete(marker),
                }
            }
            if self.committed()?.is_none_or(|own| own < applied) {
                Self::put(&mut batch, COMMITTED, &Some(applied))?;
            }
            Self::put(&mut batch, PURGED, &applied)?;
            Self::put(&mut batch, APPLIED, &applied)?;
            self.write(batch)?;
        }
        drop(copy);
        // Under a name that no start takes for an installation: a removal can stop half-way.
        let done = self.0.root.join(format!("{}installed", snapshot::OUTGOING));
        if done.exists() {
            std::fs::remove_dir_all(&done).map_err(error)?;
        }
        std::fs::rename(from, &done).map_err(error)?;
        sync_dir(&self.0.root)?;
        std::fs::remove_dir_all(done).map_err(error)
    }
    /// Configured cap for retained encoded log entries, excluding RocksDB overhead.
    pub fn max_log_bytes(&self) -> u64 {
        self.0.max_log_bytes
    }
    pub fn log_bytes(&self) -> Result<u64, Error> {
        Ok(self.read(BYTES)?.unwrap_or(0))
    }
    fn logs(
        &self,
        start: Bound<u64>,
        end: Bound<u64>,
        limited: bool,
    ) -> Result<Vec<Entry<TypeConfig>>, Error> {
        let _guard = self.0.io.lock().map_err(error)?;
        if matches!(start, Bound::Excluded(u64::MAX)) {
            return Ok(Vec::new());
        }
        let begin = match start {
            Bound::Included(n) => n,
            Bound::Excluded(n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        for item in self
            .0
            .db
            .iterator(IteratorMode::From(&key(begin), rocksdb::Direction::Forward))
        {
            let (k, v) = item.map_err(error)?;
            if k.first() != Some(&b'L') {
                break;
            }
            if v.len() > crate::types::MAX_ENTRY_BYTES {
                return Err(error("retained entry exceeds transport bound"));
            }
            let index = u64::from_be_bytes(
                k.get(1..)
                    .and_then(|b| b.try_into().ok())
                    .ok_or_else(|| error("invalid log key"))?,
            );
            if match end {
                Bound::Included(n) => index > n,
                Bound::Excluded(n) => index >= n,
                Bound::Unbounded => false,
            } {
                break;
            }
            if limited && !entries.is_empty() && bytes + v.len() > crate::types::MAX_ENTRY_BYTES {
                break;
            }
            let e: Entry<TypeConfig> = serde_json::from_slice(&v).map_err(error)?;
            if e.log_id.index != index {
                return Err(error("log key/index mismatch"));
            }
            bytes += v.len();
            entries.push(e);
        }
        Ok(entries)
    }
    fn last_log(&self) -> Result<Option<LogId<u64>>, Error> {
        self.0
            .db
            .iterator(IteratorMode::From(
                b"L\xff\xff\xff\xff\xff\xff\xff\xff",
                rocksdb::Direction::Reverse,
            ))
            .next()
            .transpose()
            .map_err(error)?
            .filter(|(k, _)| k.first() == Some(&b'L'))
            .map(|(_, v)| serde_json::from_slice::<Entry<TypeConfig>>(&v).map_err(error))
            .transpose()?
            .map_or_else(|| self.purged(), |entry| Ok(Some(entry.log_id)))
    }
    fn append_entries(&self, entries: Vec<Entry<TypeConfig>>) -> Result<(), Error> {
        let _guard = self.0.io.lock().map_err(error)?;
        let mut bytes = self.log_bytes()?;
        let mut batch = WriteBatch::default();
        let last = self.last_log()?;
        if let Some(first) = entries.first() {
            match last.as_ref() {
                None if first.log_id.index != 0 => {
                    return Err(error("retained log must start at index zero"));
                }
                Some(last) if first.log_id.index > last.index.saturating_add(1) => {
                    return Err(error("append would create log hole"));
                }
                _ => {}
            }
            if (self.purged()?).is_some_and(|purged| first.log_id.index <= purged.index) {
                return Err(error("append before the start of the retained log"));
            }
            if let Some(index) = first.log_id.index.checked_sub(1) {
                let previous = self.log_id(index)?;
                if previous.is_some_and(|id| id.leader_id > first.log_id.leader_id) {
                    return Err(error("append log leader regressed"));
                }
            }
        }
        for pair in entries.windows(2) {
            if pair[0].log_id.index.checked_add(1) != Some(pair[1].log_id.index) {
                return Err(error("append entries must be consecutive"));
            }
            if pair[0].log_id.leader_id > pair[1].log_id.leader_id {
                return Err(error("append log leader regressed"));
            }
        }
        for entry in entries {
            if let EntryPayload::Normal(command) = &entry.payload {
                command.validate().map_err(error)?;
            }
            let k = key(entry.log_id.index);
            let v = serde_json::to_vec(&entry).map_err(error)?;
            if v.len() > crate::types::MAX_ENTRY_BYTES {
                return Err(error("entry exceeds bounded transport size"));
            }
            if let Some(old) = self.0.db.get(k).map_err(error)? {
                if old.as_slice() != v.as_slice() {
                    return Err(error("conflicting entry requires truncate"));
                }
                bytes = bytes
                    .checked_sub(old.len() as u64)
                    .ok_or_else(|| error("log accounting underflow"))?;
            }
            bytes = bytes
                .checked_add(v.len() as u64)
                .ok_or_else(|| error("log accounting overflow"))?;
            batch.put(k, v);
        }
        Self::put(&mut batch, BYTES, &bytes)?;
        self.write(batch)
    }
    fn apply_entries(&self, entries: Vec<Entry<TypeConfig>>) -> Result<Vec<Reply>, Error> {
        let mut fatal = self.0.sm.lock().map_err(error)?;
        if let Some(reason) = fatal.as_ref() {
            return Err(error(reason));
        }
        let result = (|| {
            // Reject malformed batches before any application effects; later I/O failures
            // still require the application's durable request ledger for replay.
            let mut previous = self.last_applied()?;
            for entry in &entries {
                if let Some(last) = previous {
                    if last.index.checked_add(1) != Some(entry.log_id.index) {
                        return Err(error("state machine apply must advance"));
                    }
                    if entry.log_id.leader_id < last.leader_id {
                        return Err(error("state machine apply leader regressed"));
                    }
                } else if entry.log_id.index != 0 {
                    return Err(error("state machine apply must start at index zero"));
                }
                if let EntryPayload::Normal(command) = &entry.payload {
                    command.validate().map_err(error)?;
                }
                previous = Some(entry.log_id);
            }
            let mut replies = Vec::with_capacity(entries.len());
            for entry in entries {
                let mut batch = WriteBatch::default();
                let reply = match entry.payload {
                    EntryPayload::Blank => Reply::Initialized,
                    EntryPayload::Membership(m) => {
                        Self::put(
                            &mut batch,
                            MEMBERSHIP,
                            &StoredMembership::new(Some(entry.log_id), m),
                        )?;
                        Reply::Initialized
                    }
                    EntryPayload::Normal(command) => {
                        let index = entry.log_id.index;
                        let digest = command.digest().map_err(error)?;
                        let k = dedupe_key(command.request_id());
                        match self.read::<Cached>(&k)? {
                            Some(cached) if cached.digest == digest => cached.reply,
                            Some(_) => Reply::Conflict,
                            None => {
                                let reply = self.0.application.apply(&command).map_err(error)?;
                                if matches!(
                                    command,
                                    Command::Bootstrap { .. } | Command::CreateGraph { .. }
                                ) && reply == Reply::Initialized
                                {
                                    Self::put(&mut batch, REGISTRY_INITIALIZED, &true)?;
                                }
                                Self::put(
                                    &mut batch,
                                    &k,
                                    &Cached {
                                        digest,
                                        reply: reply.clone(),
                                        index: Some(index),
                                    },
                                )?;
                                batch.put(decided_key(index), command.request_id());
                                reply
                            }
                        }
                    }
                };
                self.forget_request(&mut batch, entry.log_id.index)?;
                Self::put(&mut batch, APPLIED, &entry.log_id)?;
                {
                    let _guard = self.0.io.lock().map_err(error)?;
                    self.write(batch)?;
                }
                replies.push(reply);
            }
            Ok(replies)
        })();
        if let Err(e) = &result {
            *fatal = Some(e.to_string());
        }
        result
    }
}
impl Storage {
    /// Entry `index` is applied: the request decided a whole window before it is forgotten. This
    /// happens once per entry, so every voter forgets the same one at the same entry.
    fn forget_request(&self, batch: &mut WriteBatch, index: u64) -> Result<(), Error> {
        let Some(old) = index.checked_sub(self.0.window) else {
            return Ok(());
        };
        if let Some(id) = self.0.db.get(decided_key(old)).map_err(error)? {
            let id = std::str::from_utf8(&id).map_err(error)?;
            batch.delete(decided_key(old));
            batch.delete(dedupe_key(id));
        }
        Ok(())
    }
    /// The snapshot of what is applied now. It carries no data: see [`Storage::checkpoint`].
    fn snapshot(&self) -> Result<Option<Snapshot<TypeConfig>>, Error> {
        let _guard = self.0.io.lock().map_err(error)?;
        let Some(applied) = self.last_applied()? else {
            return Ok(None);
        };
        Ok(Some(Snapshot {
            meta: SnapshotMeta {
                last_log_id: Some(applied),
                last_membership: self.membership()?,
                snapshot_id: applied.to_string(),
            },
            snapshot: Box::default(),
        }))
    }
}
fn open_copy(path: &Path) -> Result<DB, Error> {
    let mut opts = Options::default();
    opts.set_paranoid_checks(true);
    DB::open_for_read_only(&opts, path, false).map_err(error)
}
fn read_from<T: DeserializeOwned>(db: &DB, key: &[u8]) -> Result<Option<T>, Error> {
    let value = db.get(key).map_err(error)?;
    value
        .map(|v| serde_json::from_slice(&v).map_err(error))
        .transpose()
}
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> Result<T, Error> {
    tokio::task::spawn_blocking(f).await.map_err(error)?
}
impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> Result<Vec<Entry<TypeConfig>>, Error> {
        let s = self.0.clone();
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        blocking(move || s.logs(start, end, false)).await
    }
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry<TypeConfig>>, Error> {
        let s = self.0.clone();
        blocking(move || s.logs(Bound::Included(start), Bound::Excluded(end), true)).await
    }
}
impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, Error> {
        let s = self.0.clone();
        blocking(move || {
            Ok(LogState {
                last_purged_log_id: s.purged()?,
                last_log_id: s.last_log()?,
            })
        })
        .await
    }
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), Error> {
        let s = self.0.clone();
        let vote = *vote;
        blocking(move || {
            let _guard = s.0.io.lock().map_err(error)?;
            if s.read::<Vote<u64>>(VOTE)?.is_some_and(|previous| {
                !matches!(
                    vote.partial_cmp(&previous),
                    Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Greater)
                )
            }) {
                return Err(error("persisted vote cannot regress"));
            }
            let mut b = WriteBatch::default();
            Storage::put(&mut b, VOTE, &vote)?;
            s.write(b)
        })
        .await
    }
    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, Error> {
        let s = self.0.clone();
        blocking(move || s.vote()).await
    }
    async fn save_committed(&mut self, committed: Option<LogId<u64>>) -> Result<(), Error> {
        let s = self.0.clone();
        blocking(move || {
            let _guard = s.0.io.lock().map_err(error)?;
            if s.committed()?
                .is_some_and(|previous| committed.is_none_or(|next| next.index < previous.index))
            {
                return Err(error("committed marker cannot regress"));
            }
            if let Some(committed) = committed {
                if s.log_id(committed.index)? != Some(committed) {
                    return Err(error("committed marker has no matching retained log"));
                }
            }
            let mut b = WriteBatch::default();
            Storage::put(&mut b, COMMITTED, &committed)?;
            s.write(b)
        })
        .await
    }
    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, Error> {
        let s = self.0.clone();
        blocking(move || s.committed()).await
    }
    async fn append<I>(&mut self, entries: I, callback: LogFlushed<TypeConfig>) -> Result<(), Error>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries = entries.into_iter().collect();
        let s = self.0.clone();
        let result = blocking(move || s.append_entries(entries)).await;
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|e| std::io::Error::other(e.to_string())),
        );
        result
    }
    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), Error> {
        let s = self.0.clone();
        blocking(move || {
            let _guard = s.0.io.lock().map_err(error)?;
            if s.last_applied()?.is_some_and(|a| a.index >= log_id.index)
                || s.committed()?.is_some_and(|a| a.index >= log_id.index)
            {
                return Err(error("cannot truncate applied or committed log"));
            }
            let mut b = WriteBatch::default();
            let mut bytes = s.log_bytes()?;
            for item in s.0.db.iterator(IteratorMode::From(
                &key(log_id.index),
                rocksdb::Direction::Forward,
            )) {
                let (k, v) = item.map_err(error)?;
                if k.first() != Some(&b'L') {
                    break;
                }
                bytes = bytes
                    .checked_sub(v.len() as u64)
                    .ok_or_else(|| error("log accounting underflow"))?;
                b.delete(k);
            }
            Storage::put(&mut b, BYTES, &bytes)?;
            s.write(b)
        })
        .await
    }
    async fn purge(&mut self, upto: LogId<u64>) -> Result<(), Error> {
        let s = self.0.clone();
        blocking(move || {
            // Raft asks this right after it asks for an installation, without waiting for it.
            // The installation removes the same entries together with taking the new state, so a
            // stop in between never leaves a voter without both.
            loop {
                if let Some(reason) = s.0.sm.lock().map_err(error)?.as_ref() {
                    return Err(error(reason));
                }
                if s.last_applied()? >= Some(upto) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            let _guard = s.0.io.lock().map_err(error)?;
            if s.purged()? >= Some(upto) {
                return Ok(());
            }
            let mut b = WriteBatch::default();
            let mut bytes = s.log_bytes()?;
            for item in
                s.0.db
                    .iterator(IteratorMode::From(&key(0), rocksdb::Direction::Forward))
            {
                let (k, v) = item.map_err(error)?;
                if k.first() != Some(&b'L') || *k > key(upto.index)[..] {
                    break;
                }
                bytes = bytes
                    .checked_sub(v.len() as u64)
                    .ok_or_else(|| error("log accounting underflow"))?;
                b.delete(k);
            }
            Storage::put(&mut b, BYTES, &bytes)?;
            Storage::put(&mut b, PURGED, &upto)?;
            s.write(b)
        })
        .await
    }
}
impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotBuilder = Self;
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), Error> {
        let s = self.0.clone();
        blocking(move || {
            let _guard = s.0.io.lock().map_err(error)?;
            Ok((s.last_applied()?, s.membership()?))
        })
        .await
    }
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Reply>, Error>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let s = self.0.clone();
        let entries = entries.into_iter().collect();
        blocking(move || s.apply_entries(entries)).await
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    /// Not used: a voter fetches a snapshot itself ([`crate::snapshot::fetch`]).
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<std::io::Cursor<Vec<u8>>>, Error> {
        Ok(Box::default())
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        _: Box<std::io::Cursor<Vec<u8>>>,
    ) -> Result<(), Error> {
        let (s, meta) = (self.0.clone(), meta.clone());
        blocking(move || s.install(&meta)).await
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>, Error> {
        let s = self.0.clone();
        blocking(move || s.snapshot()).await
    }
}
impl RaftSnapshotBuilder<TypeConfig> for StateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, Error> {
        let s = self.0.clone();
        blocking(move || s.snapshot()?.ok_or_else(|| error("nothing is applied yet"))).await
    }
}

#[cfg(test)]
mod tests {
    use super::{Cached, Reply, MAX_CACHED_BYTES};

    #[test]
    fn every_cached_reply_fits_recovery_bound_at_maximal_numeric_widths() {
        for reply in [
            Reply::Initialized,
            Reply::Conflict,
            Reply::Applied { revision: u64::MAX },
        ] {
            let encoded = serde_json::to_vec(&Cached {
                digest: [255; 32],
                reply,
                index: Some(u64::MAX),
            })
            .unwrap();
            assert!(encoded.len() <= MAX_CACHED_BYTES);
        }
    }
}
