//! Asynchronous physical standby, store level (experimental, docs/standby.md): the primary's
//! side copies a graph and reads its write-ahead log, the follower's side applies the log's raw
//! records to that copy.
//!
//! One rule keeps it small: what the log cannot carry, the follower copies again. SST ingestion
//! and families created or dropped are not in the log, so [`forget`] removes the graph's identity
//! before each of them, and a follower of another identity is told to copy the graph again.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use rocksdb::{ColumnFamilyDescriptor, Options, WriteBatch, DB};
use sha2::{Digest, Sha256};

use crate::db::{db_options, family_options, open_error, Database, Resources, StoreError};

/// Which history a primary's log belongs to. Absent: nobody follows what is here now, and the
/// next one to ask gets a new identity. No checkpoint holds it, so a restored graph has another.
const IDENTITY: &str = "standby.identity";
/// The identity a copy follows. Absent: this directory is no follower's.
const FOLLOWING: &str = "standby.following";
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

/// Call before any change the log does not carry, and before writing it: durable on return, so a
/// crash in between only costs a copy. Nothing to do for a graph that nobody follows.
pub(crate) fn forget(dir: &Path) -> Result<(), StoreError> {
    remove(dir, &[IDENTITY, FOLLOWING])
}

/// A copy opened as an ordinary database goes its own way: it can never follow again.
pub(crate) fn stop_following(dir: &Path) -> Result<(), StoreError> {
    remove(dir, &[FOLLOWING])
}

/// What tells this very file from a copy of it: a directory put back with ordinary tools holds
/// an older history under the same identity.
fn birth(file: &std::fs::File) -> std::io::Result<String> {
    let meta = file.metadata()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&meta);
    #[cfg(not(unix))]
    let inode = 0;
    let born = meta
        .created()
        .ok()
        .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok());
    Ok(format!("{inode} {}", born.map_or(0, |d| d.as_nanos())))
}

/// The identity in `dir`, if the file is whole and was made there.
fn read_identity(dir: &Path) -> Result<Option<String>, StoreError> {
    let path = dir.join(IDENTITY);
    let mut file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io(&path)(e)),
    };
    let mut text = String::new();
    file.read_to_string(&mut text).map_err(io(&path))?;
    let born = birth(&file).map_err(io(&path))?;
    Ok(text
        .split_once('\n')
        .filter(|(_, at)| *at == born)
        .map(|(identity, _)| identity.to_owned()))
}

/// Writes `name` whole or not at all; durable on return.
fn write(
    dir: &Path,
    name: &str,
    text: impl FnOnce(&std::fs::File) -> std::io::Result<String>,
) -> Result<(), StoreError> {
    let (path, partial) = (dir.join(name), dir.join(format!("{name}.tmp")));
    let put = || {
        let mut file = std::fs::File::create(&partial)?;
        let text = text(&file)?;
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
    pub identity: String,
    /// The primary's column families by the id the records use.
    pub families: BTreeMap<u32, String>,
    /// The primary's last sequence when it answered, for the follower's lag.
    pub latest: u64,
    /// Serialized RocksDB batches exactly as logged, each with its own first sequence. Empty
    /// when there is nothing new.
    pub records: Vec<Vec<u8>>,
}

impl Database {
    /// The identity a follower's copy and position belong to; made when nobody asked before.
    pub fn standby_identity(&self) -> Result<String, StoreError> {
        if let Some(identity) = read_identity(self.directory())? {
            return Ok(identity);
        }
        // Not between a `forget` and the change it announces, nor twice.
        self.committer.exclusive(|| {
            if let Some(identity) = read_identity(self.directory())? {
                return Ok(identity);
            }
            let identity = uuid::Uuid::new_v4().to_string();
            write(self.directory(), IDENTITY, |file| {
                Ok(format!("{identity}\n{}", birth(file)?))
            })?;
            Ok(identity)
        })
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
        let read = if after < latest {
            self.read_records(after, max_bytes, &mut records)
        } else {
            Ok(())
        };
        let families = family_ids(&self.db, self.all_family_names())?;
        // Last: a change the log does not carry gives up the identity before it begins, so an
        // identity that still holds means these records follow each other with nothing missing.
        let current = self.standby_identity()?;
        if current != identity {
            return Err(StandbyError::SeedAgain(
                "the graph has another identity since a bulk load, a new storage format or a \
                 restore",
            ));
        }
        if after > latest {
            return Err(StandbyError::SeedAgain("the copy is ahead of the graph"));
        }
        if records.is_empty() && after < latest {
            use rocksdb::ErrorKind::{Corruption, NotFound, TryAgain};
            return Err(match read {
                // The disk's trouble, which may pass. RocksDB tells a gap in the other ways.
                Err(e) if !matches!(e.kind(), Corruption | NotFound | TryAgain) => e.into(),
                _ => StandbyError::SeedAgain("the log no longer holds what follows the copy"),
            });
        }
        Ok(LogPage {
            identity: current,
            families,
            latest,
            records,
        })
    }

    /// Stops at the first record that does not follow the one before it: RocksDB may step over
    /// a deleted file without an error.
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
    db: DB,
    identity: String,
    families: BTreeMap<u32, String>,
}

impl Follower {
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
        drop(replaced);
        let exists = path.symlink_metadata().is_ok();
        if exists && !path.join(FOLLOWING).is_file() {
            let found = format!("{} follows no graph; not replaced", path.display());
            return Err(StoreError::Checkpoint(found).into());
        }
        if digests(seed)? != *files {
            return Err(StandbyError::SeedAgain(
                "a file of the copy is missing, damaged or not part of it",
            ));
        }
        for name in files.keys() {
            sync(&seed.join(name))?;
        }
        write(seed, FOLLOWING, |_| Ok(identity.to_owned()))?;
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
        let identity = match std::fs::read_to_string(path.join(FOLLOWING)) {
            Ok(identity) => identity,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Err(StandbyError::SeedAgain("this directory follows no graph"))
            }
            Err(e) => return Err(io(path)(e).into()),
        };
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
        Ok(Follower {
            db,
            identity,
            families,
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
        if page.identity != self.identity {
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
}

/// Keeps flushed log files for a standby ([`Resources::with_log_retention`]).
pub(crate) struct LogRetention {
    pub(crate) seconds: u64,
    /// Free bytes of the volume below which the oldest files go first.
    pub(crate) floor: u64,
    /// The archives of every graph opened, and when one was last looked for files to delete.
    archives: Mutex<(BTreeSet<PathBuf>, Option<Instant>)>,
}

/// Where RocksDB moves a log file once it is flushed, when something keeps it.
pub(crate) const ARCHIVE: &str = "archive";

impl LogRetention {
    pub(crate) fn new(seconds: u64, floor: u64) -> Self {
        LogRetention {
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
        let mut archives = self.archives.lock().unwrap_or_else(|p| p.into_inner());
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
