//! Asynchronous physical standby, store level (experimental, docs/standby.md): the primary's
//! side copies a graph and reads its write-ahead log, the follower's side applies the log's raw
//! records to that copy.
//!
//! One rule keeps it small: what the log cannot carry, the follower copies again. SST ingestion
//! and families created or dropped are not in the log, so [`forget`] removes the graph's identity
//! before each of them, and a follower of another identity is told to copy the graph again.
//!
//! A sequence alone is no position: a primary that lost the end of its log, or was put back from
//! a copy, uses the lost numbers again for other commits. So each opening of the store starts a
//! new identity at the sequence it found, and one that started below what a follower holds has
//! another history than the follower.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use rocksdb::{ColumnFamilyDescriptor, Options, WriteBatch, DB};
use sha2::{Digest, Sha256};

use crate::db::{db_options, family_options, open_error, Database, Resources, StoreError};

/// The openings of a primary's store, oldest first: the identity each made and the sequence it
/// started at. Absent: nobody follows what is here now, and the next one to ask gets the first
/// identity. No checkpoint holds it, so a restored graph has another.
const IDENTITY: &str = "standby.identity";
/// Openings kept. A follower older than all of them copies the graph again.
const OPENINGS: usize = 64;
/// The identity a copy follows. Absent: this directory is no follower's.
const FOLLOWING: &str = "standby.following";
/// The copy was found to differ from the primary.
const DIFFERS: &str = "standby.differs";
/// Bytes before the operations of a serialized batch: its sequence, then their count.
const HEADER: usize = 12;

#[derive(Debug, thiserror::Error)]
pub enum StandbyError {
    /// The follower's copy cannot be continued. Nothing was written to it.
    #[error("the graph must be copied again: {0}")]
    SeedAgain(&'static str),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl From<rocksdb::Error> for StandbyError {
    fn from(e: rocksdb::Error) -> Self {
        StoreError::from(e).into()
    }
}

fn io(path: &Path) -> impl Fn(std::io::Error) -> StoreError + '_ {
    move |e| StoreError::Catalog(format!("standby: {}: {e}", path.display()))
}

fn sync(path: &Path) -> Result<(), StoreError> {
    let file = std::fs::File::open(path).map_err(io(path))?;
    file.sync_all().map_err(io(path))
}

fn remove(dir: &Path, names: &[&str]) -> Result<(), StoreError> {
    let mut removed = false;
    for name in names {
        let file = dir.join(name);
        match std::fs::remove_file(&file) {
            Ok(()) => removed = true,
            // `dir` may also be a plain file, which RocksDB refuses in its own words.
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
            Err(e) => return Err(io(&file)(e)),
        }
    }
    if removed {
        sync(dir)?;
    }
    Ok(())
}

/// Refuses a copy whose content is known to be wrong. The operator who has nothing better can
/// delete the file.
pub(crate) fn check_trusted(dir: &Path) -> Result<(), StoreError> {
    if !dir.join(DIFFERS).exists() {
        return Ok(());
    }
    Err(StoreError::Corrupt(format!(
        "this copy was found to differ from its primary. Restore a checkpoint, or delete {} to \
         use the copy as it is",
        dir.join(DIFFERS).display()
    )))
}

/// Call before any change the log does not carry, and before writing it: durable on return, so a
/// crash in between only costs a copy. Nothing to do for a graph that nobody follows.
pub(crate) fn forget(dir: &Path) -> Result<(), StoreError> {
    remove(dir, &[IDENTITY, FOLLOWING])
}

pub(crate) type Openings = Vec<(String, u64)>;

/// Empty also when a line is damaged: whoever followed copies again.
pub(crate) fn read_openings(dir: &Path) -> Result<Openings, StoreError> {
    let path = dir.join(IDENTITY);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Openings::new()),
        Err(e) => return Err(io(&path)(e)),
    };
    let line = |line: &str| {
        let (identity, start) = line.split_once(' ')?;
        Some((identity.to_owned(), start.parse().ok()?))
    };
    Ok(text
        .lines()
        .map(line)
        .collect::<Option<_>>()
        .unwrap_or_default())
}

fn add_opening(dir: &Path, openings: &mut Openings, sequence: u64) -> Result<(), StoreError> {
    let mut all = openings.clone();
    all.push((uuid::Uuid::new_v4().to_string(), sequence));
    all.drain(..all.len().saturating_sub(OPENINGS));
    let line = |(identity, start): &(String, u64)| format!("{identity} {start}\n");
    write(dir, IDENTITY, &all.iter().map(line).collect::<String>())?;
    *openings = all;
    Ok(())
}

/// The store in `dir` was opened as an ordinary database and holds `sequence`. Durable before its
/// first commit; nothing to do for a graph that nobody follows.
pub(crate) fn opened(dir: &Path, sequence: u64) -> Result<(), StoreError> {
    meanwhile();
    // A copy goes its own way from here: it can never follow again.
    remove(dir, &[FOLLOWING])?;
    let mut openings = read_openings(dir)?;
    if !openings.is_empty() {
        add_opening(dir, &mut openings, sequence)?;
    }
    Ok(())
}

/// Held by whoever opens a follower's copy or puts another in its place, in this process or
/// another: RocksDB's own lock goes with the files and cannot be held over a rename.
pub(crate) struct Claim(#[allow(dead_code)] std::fs::File);

/// The claim on the copy in `dir`, or `None` if it is no follower's.
pub(crate) fn claim(dir: &Path) -> Result<Option<Claim>, StoreError> {
    if !dir.join(FOLLOWING).exists() {
        return Ok(None);
    }
    let used = || StoreError::Catalog(format!("standby: {} is in use", dir.display()));
    let file = std::fs::File::open(dir).map_err(io(dir))?;
    // A program that another thread starts holds a copy of the lock for an instant.
    let mut tries = 0..200;
    while file.try_lock().is_err() {
        tries.next().ok_or_else(used)?;
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let inode = |meta: std::io::Result<std::fs::Metadata>| meta.map(|m| m.ino());
        // Another copy may have taken the name before the lock.
        if inode(file.metadata()).map_err(io(dir))? != inode(dir.metadata()).map_err(io(dir))? {
            return Err(used());
        }
    }
    // Promoted before the lock.
    Ok(dir.join(FOLLOWING).exists().then_some(Claim(file)))
}

/// Writes `name` whole or not at all; durable on return.
fn write(dir: &Path, name: &str, text: &str) -> Result<(), StoreError> {
    let (path, partial) = (dir.join(name), dir.join(format!("{name}.tmp")));
    let put = || {
        let mut file = std::fs::File::create(&partial)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&partial, &path)
    };
    put().map_err(io(&path))?;
    sync(dir)
}

/// The ids by which the log names the families. The crate does not tell them, a batch does.
fn family_ids<'a>(
    db: &DB,
    names: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<u32, String>, StoreError> {
    let mut ids = BTreeMap::new();
    for name in names {
        if let Some(cf) = db.cf_handle(name) {
            let mut batch = WriteBatch::default();
            batch.delete_cf(&cf, b"");
            let id = batch.data().get(HEADER + 1..).and_then(varint);
            let (id, _) = id.ok_or_else(|| StoreError::Corrupt("family id".into()))?;
            ids.insert(id, name.to_owned());
        }
    }
    Ok(ids)
}

/// RocksDB's variable-length `u32`, and what follows it.
fn varint(bytes: &[u8]) -> Option<(u32, &[u8])> {
    let mut value = 0u64;
    for (i, byte) in bytes.iter().enumerate().take(5) {
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Some((u32::try_from(value).ok()?, &bytes[i + 1..]));
        }
    }
    None
}

/// The first sequence and the operations of a log record, if every operation is one Brainwire
/// writes and names a family in `families`. RocksDB would refuse an unknown family only after
/// it has stopped the store, and would write to the wrong one without a word.
fn check_record(
    record: &[u8],
    families: &BTreeMap<u32, String>,
) -> Result<(u64, u64), &'static str> {
    const DAMAGED: &str = "a log record is damaged";
    let (header, mut rest) = record.split_at_checked(HEADER).ok_or(DAMAGED)?;
    let (first, count) = header.split_at(8);
    let first = u64::from_le_bytes(first.try_into().expect("eight bytes"));
    let count = u64::from(u32::from_le_bytes(count.try_into().expect("four bytes")));
    let mut operations = 0;
    while let Some((kind, body)) = rest.split_first() {
        // `ValueType` in RocksDB's `db/dbformat.h`: a family, then this many strings.
        let strings = match kind {
            0x4 => 1,       // delete
            0x5 | 0xe => 2, // put, range delete
            _ => return Err("a log record holds an operation this version does not know"),
        };
        let (family, body) = varint(body).ok_or(DAMAGED)?;
        if !families.contains_key(&family) {
            return Err("a log record names a column family the copy does not have");
        }
        rest = body;
        for _ in 0..strings {
            let (len, body) = varint(rest).ok_or(DAMAGED)?;
            rest = body.get(len as usize..).ok_or(DAMAGED)?;
        }
        operations += 1;
    }
    if operations != count {
        return Err(DAMAGED);
    }
    Ok((first, count))
}

/// One answer to "I hold everything up to N": what follows it.
#[derive(Debug, Clone)]
pub struct LogPage {
    /// The identity the follower asked with.
    pub follows: String,
    /// The one to ask with from now on: a new one after each restart of the primary.
    pub identity: String,
    /// The primary's column families by the id the records use.
    pub families: BTreeMap<u32, String>,
    /// The primary's last sequence when it answered, for the follower's lag.
    pub latest: u64,
    /// Serialized RocksDB batches exactly as logged, each with its own first sequence. Empty
    /// when there is nothing new.
    pub records: Vec<Vec<u8>>,
}

/// Where a check of the content goes on: a family and a key in it.
pub type Place = (String, Vec<u8>);

/// What the primary holds in one stretch of its rows at one sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked {
    pub sequence: u64,
    /// The first row after the stretch; `None` at the end of the graph.
    pub next: Option<Place>,
    pub rows: u64,
    pub bytes: u64,
    pub hash: String,
}

/// The rows from `from` up to `until`, or for about `max_bytes`; they are not left in the cache.
fn check_rows(
    db: &DB,
    snapshot: &rocksdb::Snapshot<'_>,
    mut names: Vec<&str>,
    from: &Place,
    until: Option<&Place>,
    max_bytes: usize,
) -> Result<Checked, StoreError> {
    names.sort_unstable();
    let (mut rows, mut bytes, mut hash, mut next) = (0, 0u64, Sha256::new(), None);
    'families: for name in names.into_iter().filter(|name| **name >= *from.0) {
        let Some(cf) = db.cf_handle(name) else {
            continue;
        };
        let mut options = rocksdb::ReadOptions::default();
        options.fill_cache(false);
        options.set_snapshot(snapshot);
        if name == from.0 {
            options.set_iterate_lower_bound(from.1.clone());
        }
        for row in db.iterator_cf_opt(&cf, options, rocksdb::IteratorMode::Start) {
            let (key, value) = row?;
            let here = (name, &*key);
            if until.is_some_and(|(family, key)| here >= (family, key)) {
                break 'families;
            }
            if bytes >= max_bytes as u64 {
                next = Some((name.to_owned(), key.into_vec()));
                break 'families;
            }
            for part in [name.as_bytes(), &key, &value] {
                hash.update((part.len() as u64).to_le_bytes());
                hash.update(part);
            }
            rows += 1;
            bytes += (key.len() + value.len()) as u64;
        }
    }
    Ok(Checked {
        sequence: 0,
        next,
        rows,
        bytes,
        hash: format!("{:x}", hash.finalize()),
    })
}

impl Database {
    fn openings(&self) -> std::sync::MutexGuard<'_, Openings> {
        self.openings.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The identity a follower's copy and position belong to; made when nobody asked before.
    pub fn standby_identity(&self) -> Result<String, StoreError> {
        if let Some((identity, _)) = self.openings().last() {
            return Ok(identity.clone());
        }
        // Not between a `forget_followers` and the change it announces, nor twice.
        self.committer.exclusive(|| {
            let mut openings = self.openings();
            if openings.is_empty() {
                add_opening(self.directory(), &mut openings, self.latest_sequence())?;
            }
            Ok(openings.last().expect("just made").0.clone())
        })
    }

    /// See [`forget`].
    pub(crate) fn forget_followers(&self) -> Result<(), StoreError> {
        let mut openings = self.openings();
        forget(self.directory())?;
        openings.clear();
        Ok(())
    }

    /// Copy the graph for a new follower with an online checkpoint at `destination`; returns
    /// the identity the copy belongs to. See [`digests`] and [`Follower::install`].
    pub fn seed(&self, destination: &Path) -> Result<String, StandbyError> {
        let identity = self.standby_identity()?;
        self.checkpoint(destination)?;
        if self.standby_identity()? != identity {
            std::fs::remove_dir_all(destination).map_err(io(destination))?;
            return Err(StandbyError::SeedAgain(
                "the graph changed its storage format during the copy",
            ));
        }
        Ok(identity)
    }

    /// The log records after sequence `after`, about `max_bytes` of them and at least one if
    /// there is any. Only synced, published commits are read.
    /// ponytail: finds the position in the log file again on each call; keep one iterator per
    /// follower if polling a long log costs too much.
    pub fn read_log(
        &self,
        identity: &str,
        after: u64,
        max_bytes: usize,
    ) -> Result<LogPage, StandbyError> {
        let latest = self.latest_sequence();
        let mut records = Vec::new();
        let mut read = Ok(());
        if after < latest {
            read = self.read_records(after, max_bytes, &mut records);
        }
        let families = family_ids(&self.db, self.all_family_names())?;
        // Last: a change the log does not carry gives up the identity before it begins, so an
        // identity that still holds means these records follow each other with nothing missing.
        let openings = self.openings();
        let Some(known) = openings.iter().position(|(known, _)| known == identity) else {
            return Err(StandbyError::SeedAgain(
                "the graph has another identity since a bulk load, a new storage format or a \
                 restore",
            ));
        };
        if openings[known + 1..]
            .iter()
            .any(|(_, start)| *start < after)
        {
            return Err(StandbyError::SeedAgain(
                "the graph went back to an earlier state than the copy holds",
            ));
        }
        let current = openings.last().expect("one is known").0.clone();
        drop(openings);
        if after > latest {
            return Err(StandbyError::SeedAgain("the copy is ahead of the graph"));
        }
        if records.is_empty() && after < latest {
            use rocksdb::ErrorKind::{Corruption, NotFound, TryAgain};
            return Err(match read {
                // The disk's trouble, or a kept log just deleted for room: the follower asks
                // again. RocksDB tells a gap in the other ways.
                Err(e) if !matches!(e.kind(), Corruption | NotFound | TryAgain) => e.into(),
                _ => StandbyError::SeedAgain("the log no longer holds what follows the copy"),
            });
        }
        Ok(LogPage {
            follows: identity.to_owned(),
            identity: current,
            families,
            latest,
            records,
        })
    }

    /// Stops at the first record that does not follow the one before it: RocksDB may step over
    /// a deleted file without an error.
    /// What this graph holds from `from` on, about `max_bytes` of it, for
    /// [`Follower::agrees`]. Commits wait only while the sequence is read.
    pub fn check_rows(&self, from: &Place, max_bytes: usize) -> Result<Checked, StoreError> {
        let (snapshot, sequence) = self
            .committer
            .exclusive(|| (self.db.snapshot(), self.latest_sequence()));
        let names = self.all_family_names().collect();
        let checked = check_rows(&self.db, &snapshot, names, from, None, max_bytes)?;
        Ok(Checked {
            sequence,
            ..checked
        })
    }

    fn read_records(
        &self,
        after: u64,
        max_bytes: usize,
        records: &mut Vec<Vec<u8>>,
    ) -> Result<(), rocksdb::Error> {
        let mut log = self.db.get_updates_since(after)?;
        let (mut next, mut bytes) = (after + 1, 0);
        while bytes < max_bytes.max(1) {
            let Some(record) = log.next() else {
                // The crate ends without telling why.
                return log.status();
            };
            let (first, batch) = record?;
            if first != next {
                break;
            }
            next += batch.len() as u64;
            bytes += batch.size_in_bytes();
            records.push(batch.data().to_vec());
        }
        Ok(())
    }
}

/// Size and SHA-256 of every file of a copy, by name.
pub fn digests(dir: &Path) -> Result<BTreeMap<String, (u64, String)>, StoreError> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(dir).map_err(io(dir))? {
        let path = entry.map_err(io(dir))?.path();
        let mut file = std::fs::File::open(&path).map_err(io(&path))?;
        let mut hash = Sha256::new();
        let bytes = std::io::copy(&mut file, &mut hash).map_err(io(&path))?;
        let name = path.file_name().expect("listed").to_string_lossy();
        files.insert(name.into_owned(), (bytes, format!("{:x}", hash.finalize())));
    }
    Ok(files)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn rename_dir(from: &Path, to: &Path, exchange: bool) -> std::io::Result<()> {
    use rustix::fs::{renameat_with, RenameFlags, CWD};
    let flags = match exchange {
        true => RenameFlags::EXCHANGE,
        false => RenameFlags::NOREPLACE,
    };
    Ok(renameat_with(CWD, from, CWD, to, flags)?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rename_dir(_from: &Path, _to: &Path, _exchange: bool) -> std::io::Result<()> {
    Err(std::io::Error::other("a standby requires Linux or macOS"))
}

/// A copy that follows a primary. It is plain RocksDB, not a [`Database`], which would keep
/// counts, statistics and ids in memory and write on its own. To promote it, drop this and open
/// the directory with [`Database::open`].
pub struct Follower {
    path: PathBuf,
    db: DB,
    identity: String,
    families: BTreeMap<u32, String>,
    // Last: given back once the store is closed.
    _claim: Claim,
}

impl Follower {
    /// Whether `path` is a copy that follows a graph.
    pub fn is_at(path: &Path) -> bool {
        path.join(FOLLOWING).is_file()
    }

    /// The content was found to differ from the primary's. Durable: from here on this copy is
    /// neither followed nor opened as a [`Database`], also after a promotion; only a new copy
    /// takes its place.
    pub fn distrust(&self) -> Result<(), StandbyError> {
        Ok(write(&self.path, DIFFERS, "")?)
    }

    /// Marks a copy that was found not to be a follower's any more, as [`Self::distrust`] does:
    /// a server that promotes the standby keeps it closed. Only a new copy takes its place.
    pub fn close(path: &Path) -> Result<(), StandbyError> {
        Ok(write(path, DIFFERS, "")?)
    }

    /// The primary dropped the graph: take the copy in `path` away, first by one rename to
    /// `gone`. `held` is that copy, if it is open. Nothing but a follower's copy is removed.
    pub fn remove(path: &Path, held: Option<Follower>, gone: &Path) -> Result<(), StandbyError> {
        drop(held);
        let _claim = claim(path)?.ok_or_else(|| {
            StoreError::Checkpoint(format!("{} follows no graph; not removed", path.display()))
        })?;
        match std::fs::remove_dir_all(gone) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(io(gone)(e).into()),
            _ => {}
        }
        std::fs::rename(path, gone).map_err(io(path))?;
        if let Some(parent) = path.parent() {
            sync(parent)?;
        }
        Ok(std::fs::remove_dir_all(gone).map_err(io(gone))?)
    }

    /// Check the copy received in `seed` against the primary's [`digests`] and give it its final
    /// name `path`, on the same file system. A copy already there is replaced in one step and
    /// only if it is a follower's; pass its handle as `replaced` so that it is closed first.
    pub fn install(
        seed: &Path,
        identity: &str,
        files: &BTreeMap<String, (u64, String)>,
        path: &Path,
        replaced: Option<Follower>,
    ) -> Result<(), StandbyError> {
        if digests(seed)? != *files {
            return Err(StandbyError::SeedAgain(
                "a file of the copy is missing, damaged or not part of it",
            ));
        }
        for name in files.keys() {
            sync(&seed.join(name))?;
        }
        write(seed, FOLLOWING, identity)?;
        drop(replaced);
        meanwhile();
        let exists = path.symlink_metadata().is_ok();
        // Held until the old copy is gone: nobody opens it, or commits to it, from here on.
        let old = if exists { claim(path)? } else { None };
        if exists && old.is_none() {
            let found = format!("{} follows no graph; not replaced", path.display());
            return Err(StoreError::Checkpoint(found).into());
        }
        rename_dir(seed, path, exists).map_err(io(path))?;
        for name in [path, seed] {
            let parent = name.parent().filter(|p| !p.as_os_str().is_empty());
            sync(parent.unwrap_or(Path::new(".")))?;
        }
        if exists {
            // Installed whatever happens to the old copy, which now has the seed's name.
            let _ = std::fs::remove_dir_all(seed);
        }
        Ok(())
    }

    /// Open an installed copy, where it stopped. Takes RocksDB's exclusive lock.
    pub fn open(path: &Path, res: &Resources) -> Result<Follower, StandbyError> {
        const NOT_FOLLOWING: StandbyError =
            StandbyError::SeedAgain("this directory follows no graph");
        meanwhile();
        let claim = claim(path)?.ok_or(NOT_FOLLOWING)?;
        if path.join(DIFFERS).exists() {
            return Err(StandbyError::SeedAgain(
                "its content differs from the primary's",
            ));
        }
        let open = || {
            crate::wal_check::check(path)?;
            let names = DB::list_cf(&Options::default(), path).map_err(open_error)?;
            let families = names
                .iter()
                .map(|name| ColumnFamilyDescriptor::new(name, family_options(res, name)));
            let db = DB::open_cf_descriptors(&db_options(res, false), path, families);
            Ok((db.map_err(open_error)?, names))
        };
        let (db, names) = open().map_err(|e| match e {
            StoreError::Corrupt(_) => StandbyError::SeedAgain("a file of the copy is damaged"),
            e => e.into(),
        })?;
        let families = family_ids(&db, names.iter().map(String::as_str))?;
        // Under RocksDB's lock too: a release without `claim` may have promoted it meanwhile.
        let identity = match std::fs::read_to_string(path.join(FOLLOWING)) {
            Ok(identity) => identity,
            Err(e) if e.kind() == ErrorKind::NotFound => return Err(NOT_FOLLOWING),
            Err(e) => return Err(io(path)(e).into()),
        };
        Ok(Follower {
            path: path.to_owned(),
            db,
            identity,
            families,
            _claim: claim,
        })
    }

    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// The last sequence this copy holds, durably: RocksDB's own number, so there is no
    /// separate position to disagree with the data.
    pub fn sequence(&self) -> u64 {
        self.db.latest_sequence_number()
    }

    /// Append a page read after [`Self::sequence`]. The whole page is checked before anything is
    /// written, then written as one synced batch; returns the new sequence.
    pub fn apply(&mut self, page: &LogPage) -> Result<u64, StandbyError> {
        if page.follows != self.identity {
            return Err(StandbyError::SeedAgain("the page is of another identity"));
        }
        if page.families != self.families {
            return Err(StandbyError::SeedAgain(
                "the column families differ from the graph's",
            ));
        }
        let mut last = self.sequence();
        for record in &page.records {
            let (first, count) =
                check_record(record, &self.families).map_err(StandbyError::SeedAgain)?;
            if first != last + 1 {
                return Err(StandbyError::SeedAgain("log records are missing"));
            }
            last += count;
        }
        if page.identity != self.identity {
            // Before its records: what is held here is part of the new identity's history too.
            write(&self.path, FOLLOWING, &page.identity)?;
            self.identity.clone_from(&page.identity);
        }
        if last == self.sequence() {
            return Ok(last);
        }
        // One batch, not one sync at the end of several: a flush may record a sequence whose
        // log a power loss still takes away.
        let records = page.records.iter().map(|r| WriteBatch::from_data(r));
        let mut synced = rocksdb::WriteOptions::default();
        synced.set_sync(true);
        self.db
            .write_opt(crate::txn::concat(records.collect())?, &synced)?;
        if self.sequence() != last {
            return Err(StandbyError::SeedAgain("the copy counted other operations"));
        }
        Ok(last)
    }

    /// Whether this copy holds from `from` on what the primary `checked`. Asked at the same
    /// sequence (see [`LogPage::up_to`]); a difference is damage, or a defect, on either side.
    pub fn agrees(&self, from: &Place, checked: &Checked) -> Result<bool, StandbyError> {
        if self.sequence() != checked.sequence {
            return Err(StoreError::Checkpoint("check at another sequence".into()).into());
        }
        let names = self.families.values().map(String::as_str).collect();
        let until = checked.next.as_ref();
        let snapshot = self.db.snapshot();
        let own = check_rows(&self.db, &snapshot, names, from, until, usize::MAX)?;
        Ok((own.rows, own.hash) == (checked.rows, checked.hash.clone()))
    }
}

#[cfg(test)]
thread_local! {
    /// What another process does between two steps of an install or an open.
    static MEANWHILE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}

fn meanwhile() {
    #[cfg(test)]
    if let Some(other) = MEANWHILE.take() {
        other();
    }
}

/// Keeps flushed log files for a standby ([`Resources::with_log_retention`]).
pub(crate) struct LogRetention {
    /// The standby was promoted: a commit here would be lost.
    pub(crate) fenced: AtomicBool,
    pub(crate) seconds: u64,
    /// Free bytes of the volume below which the oldest files go first.
    pub(crate) floor: u64,
    /// The archives of every graph opened, and when one was last looked for files to delete.
    archives: Mutex<(BTreeSet<PathBuf>, Option<Instant>)>,
}

/// Where RocksDB moves a log file once it is flushed, when something keeps it.
pub(crate) const ARCHIVE: &str = "archive";

impl LogPage {
    /// Leave out what comes after `sequence`, which is one that the primary was at.
    pub fn up_to(&mut self, sequence: u64) {
        let begins = |record: &Vec<u8>| {
            record
                .first_chunk()
                .is_some_and(|first| u64::from_le_bytes(*first) <= sequence)
        };
        self.records.retain(begins);
    }
}

impl LogRetention {
    pub(crate) fn new(seconds: u64, floor: u64) -> Self {
        LogRetention {
            fenced: AtomicBool::new(false),
            seconds,
            floor,
            archives: Mutex::default(),
        }
    }

    pub(crate) fn watch(&self, graph: &Path) {
        let mut archives = self.archives.lock().unwrap_or_else(|p| p.into_inner());
        archives.0.insert(graph.join(ARCHIVE));
    }

    /// Delete the oldest kept log files, of any graph, until `volume` has `target` bytes free or
    /// none is left. A follower that needed them copies the graph again: better than refusing
    /// commits. Unless `refusing` a commit, once a second is enough.
    pub(crate) fn make_room(&self, volume: &Path, target: u64, refusing: bool) {
        let mut archives = match self.archives.try_lock() {
            Ok(archives) => archives,
            // Another commit is deleting: this one has the space it needs.
            Err(_) if !refusing => return,
            Err(_) => self.archives.lock().unwrap_or_else(|p| p.into_inner()),
        };
        let recent = |t: Instant| t.elapsed() < Duration::from_secs(1);
        if !refusing && archives.1.is_some_and(recent) {
            return;
        }
        archives.1 = Some(Instant::now());
        // Another commit may have made it meanwhile.
        let free = crate::db::volume_bytes(volume).map_or(u64::MAX, |(free, _)| free);
        delete_oldest(&archives.0, target.saturating_sub(free));
    }
}

fn delete_oldest(archives: &BTreeSet<PathBuf>, mut missing: u64) {
    if missing == 0 {
        return;
    }
    let mut files: Vec<(SystemTime, PathBuf, u64)> = archives
        .iter()
        .filter_map(|dir| std::fs::read_dir(dir).ok())
        .flatten()
        .flatten()
        .filter_map(|file| {
            let meta = file.metadata().ok()?;
            Some((meta.modified().ok()?, file.path(), meta.len()))
        })
        .collect();
    files.sort();
    for (_, path, bytes) in files {
        if missing == 0 {
            break;
        }
        if std::fs::remove_file(path).is_ok() {
            missing = missing.saturating_sub(bytes);
        }
    }
}

#[cfg(test)]
#[path = "standby_tests.rs"]
mod tests;
