//! The disk side of the bulk loader (`crate::bulk`): sorted runs, their merge, and the
//! key index. Everything lives in the load's scratch directory and holds a bounded
//! amount of memory, whatever the number of rows.
//!
//! A buffer of rows is written as one sorted *run* (SST files) each time the load's
//! budget is reached. Runs that overlap are merged into files that do not, by RocksDB
//! itself: a scratch store takes each run as one level and its iterator is the k-way
//! merge. A key two runs share comes out once, so counting entries finds duplicates.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use brainwire_core::ids::NodeId;
use rocksdb::{BlockBasedOptions, Cache, DBCompressionType, IngestExternalFileOptions, Options};

use crate::bulk::{injected, BulkError};
use crate::db::StoreError;

/// Families the loader writes, in ingest order, then what stays in the scratch
/// directory: the two logs of repeated rows, and the identity of each keyed relationship.
pub(crate) const RUN_FAMILIES: [&str; 11] = [
    "node",
    "pk",
    "acl",
    "idx",
    "out",
    "in",
    crate::db::RELATIONSHIP_INDEX_FAMILY,
    crate::db::VECTOR_INDEX_FAMILY,
    "repeated-nodes",
    "repeated-edges",
    "merge-keys",
];
pub(crate) const NODE: usize = 0;
pub(crate) const PK: usize = 1;
pub(crate) const ACL: usize = 2;
pub(crate) const IDX: usize = 3;
pub(crate) const OUT: usize = 4;
pub(crate) const IN: usize = 5;
pub(crate) const RELATIONSHIP_IDX: usize = 6;
pub(crate) const VECTOR_IDX: usize = 7;
pub(crate) const REPEATED_NODES: usize = 8;
pub(crate) const REPEATED_EDGES: usize = 9;
pub(crate) const MERGE_KEYS: usize = 10;
/// Families of the store itself: the first of `RUN_FAMILIES`.
pub(crate) const INGESTED: usize = 8;

/// Largest arena chunk of a sorter: growth never copies what is already buffered.
pub(crate) const CHUNK: usize = 16 << 20;
/// Files one family may bring to the store. Files that overlap what the family already
/// holds land in L0, where 40 files slow writers down.
const MAX_FILES: usize = 32;
/// Smallest size a merge gives its files.
const MIN_FILE: u64 = if cfg!(test) { 16 << 10 } else { 128 << 20 };
/// Files a scratch store keeps open, and a merge reads at once.
const OPEN_FILES: usize = if cfg!(test) { 64 } else { 512 };
/// One key in this many is kept in memory, to cut a merge into parts of similar size.
const SAMPLE: u64 = if cfg!(test) { 32 } else { 1 << 16 };
/// Entries that make one more merge thread worth it.
const PART: u64 = if cfg!(test) { 256 } else { 500_000 };

/// The load's scratch directory: names its files and watches the volume's free space.
pub(crate) struct Scratch {
    pub(crate) dir: PathBuf,
    /// Free bytes the store wants left on the volume.
    pub(crate) reserve: u64,
    next: AtomicUsize,
}

impl Scratch {
    pub(crate) fn new(dir: PathBuf, reserve: u64) -> Self {
        Self {
            dir,
            reserve,
            next: AtomicUsize::new(0),
        }
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        self.dir.join(format!("{name}-{n:06}"))
    }

    /// Fails before writing `bytes` that would leave the store without its reserve.
    pub(crate) fn check_disk(&self, bytes: u64) -> Result<(), StoreError> {
        let needed = self.reserve.saturating_add(bytes);
        match crate::db::volume_bytes(&self.dir) {
            Some((free, _)) if free < needed => Err(StoreError::DiskFull { free, needed }),
            _ => Ok(()),
        }
    }
}

/// Entries per type: relationship type or label for the families where one key per row is
/// a promise of the caller, 0 for the others.
pub(crate) type Types = BTreeMap<u16, u64>;

fn type_of(family: usize, key: &[u8]) -> u16 {
    let at = |range: std::ops::Range<usize>| {
        key.get(range)
            .map_or(0, |b| u16::from_be_bytes(b.try_into().expect("two bytes")))
    };
    match family {
        OUT | IN | MERGE_KEYS => at(8..10),
        PK => at(key.len().saturating_sub(2)..key.len()),
        _ => 0,
    }
}

pub(crate) struct SstFile {
    pub(crate) path: PathBuf,
    first: Vec<u8>,
    last: Vec<u8>,
    bytes: u64,
    entries: u64,
    samples: Vec<Vec<u8>>,
}

/// Sorted files that do not overlap each other, and the entries they hold.
#[derive(Default)]
pub(crate) struct Run {
    pub(crate) files: Vec<SstFile>,
    pub(crate) types: Types,
    /// How many merges its entries went through.
    tier: u32,
}

impl Run {
    pub(crate) fn bytes(&self) -> u64 {
        self.files.iter().map(|f| f.bytes).sum()
    }

    fn entries(&self) -> u64 {
        self.files.iter().map(|f| f.entries).sum()
    }

    /// The same files under other names, for a reader that takes them away.
    pub(crate) fn linked(&self, scratch: &Scratch) -> std::io::Result<Run> {
        let mut run = Run::default();
        for file in &self.files {
            let path = scratch.path("link");
            std::fs::hard_link(&file.path, &path)?;
            run.files.push(SstFile {
                path,
                first: Vec::new(),
                last: Vec::new(),
                samples: Vec::new(),
                ..*file
            });
        }
        Ok(run)
    }
}

fn add_types(into: &mut Types, from: &Types) {
    for (ty, n) in from {
        *into.entry(*ty).or_default() += n;
    }
}

/// Same table options as the column families. Files ingested into the last level are
/// never compacted, so they get the bottommost compression (Zstd) here: `SstFileWriter`
/// writes one compression for the whole file.
fn sst_options(family: usize) -> Options {
    let name = RUN_FAMILIES[family];
    let mut opts = crate::db::table_options(None, name);
    if family != VECTOR_IDX {
        opts.set_compression_type(DBCompressionType::Zstd);
    }
    opts
}

/// Writes ascending entries to files of at most about `limit` bytes.
struct Sink<'a> {
    scratch: &'a Scratch,
    family: usize,
    opts: &'a Options,
    limit: u64,
    /// Count the entries, write nothing.
    count_only: bool,
    open: Option<(rocksdb::SstFileWriter<'a>, SstFile)>,
    run: Run,
}

impl<'a> Sink<'a> {
    fn new(scratch: &'a Scratch, family: usize, opts: &'a Options, limit: u64) -> Self {
        Self {
            scratch,
            family,
            opts,
            limit,
            count_only: false,
            open: None,
            run: Run::default(),
        }
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), BulkError> {
        *self.run.types.entry(type_of(self.family, key)).or_default() += 1;
        if self.count_only {
            return Ok(());
        }
        let full = self.open.as_ref().is_some_and(|(writer, file)| {
            (file.entries.is_multiple_of(1024) && writer.file_size() >= self.limit)
                // Rows of a label arrive in id order: files of one label each keep the
                // runs of these families apart, with nothing to merge.
                || (matches!(self.family, NODE | ACL) && node_type(&file.last) != node_type(key))
        });
        if full {
            self.close()?;
        }
        if self.open.is_none() {
            let path = self
                .scratch
                .path(RUN_FAMILIES[self.family])
                .with_extension("sst");
            let writer = rocksdb::SstFileWriter::create(self.opts);
            writer.open(&path)?;
            let file = SstFile {
                path,
                first: key.to_vec(),
                last: Vec::with_capacity(key.len() + 16),
                bytes: 0,
                entries: 0,
                samples: Vec::new(),
            };
            self.open = Some((writer, file));
        }
        let (writer, file) = self.open.as_mut().expect("opened above");
        writer.put(key, value)?;
        file.last.clear();
        file.last.extend_from_slice(key);
        file.entries += 1;
        if file.entries.is_multiple_of(SAMPLE) {
            file.samples.push(key.to_vec());
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), BulkError> {
        if let Some((mut writer, mut file)) = self.open.take() {
            writer.finish()?;
            file.bytes = writer.file_size();
            self.run.files.push(file);
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Run, BulkError> {
        self.close()?;
        Ok(self.run)
    }
}

fn node_type(key: &[u8]) -> Option<u16> {
    let id = key.get(..8)?.try_into().ok()?;
    Some(NodeId(u64::from_be_bytes(id)).type_id().0)
}

/// Builds the error for a key found twice in a family where that cannot be.
pub(crate) type DuplicateError<'a> = dyn Fn(&[u8]) -> BulkError + Sync + 'a;

/// One buffered pair: the key's first bytes, to sort without reading the arena, then
/// (chunk, offset, key length, value length).
type Entry = (u64, u32, u32, u32, u32);

/// Unsorted key/value pairs of one family, and the runs written from them so far.
#[derive(Default)]
pub(crate) struct Sorter {
    pub(crate) family: usize,
    chunk: usize,
    chunks: Vec<Vec<u8>>,
    chunk_bytes: usize,
    entries: Vec<Entry>,
    pub(crate) runs: Vec<Run>,
}

impl Sorter {
    pub(crate) fn new(family: usize, chunk: usize) -> Self {
        Self {
            family,
            chunk,
            ..Self::default()
        }
    }

    pub(crate) fn put(&mut self, key: &[u8], value: &[u8]) {
        let len = key.len() + value.len();
        if self
            .chunks
            .last()
            .is_none_or(|c| c.capacity() - c.len() < len)
        {
            let chunk = Vec::with_capacity(self.chunk.max(len));
            self.chunk_bytes += chunk.capacity();
            self.chunks.push(chunk);
        }
        let chunk = self.chunks.last_mut().expect("pushed");
        let at = chunk.len();
        chunk.extend_from_slice(key);
        chunk.extend_from_slice(value);
        let mut head = [0; 8];
        let n = key.len().min(8);
        head[..n].copy_from_slice(&key[..n]);
        self.entries.push((
            u64::from_be_bytes(head),
            (self.chunks.len() - 1) as u32,
            at as u32,
            key.len() as u32,
            value.len() as u32,
        ));
    }

    pub(crate) fn bytes(&self) -> usize {
        self.chunk_bytes + self.entries.capacity() * std::mem::size_of::<Entry>()
    }

    /// Sorts the buffer, hands it to `each` in key order and frees it. An equal key is the
    /// error `duplicate` builds.
    fn drain(
        &mut self,
        duplicate: &DuplicateError,
        mut each: impl FnMut(&[u8], &[u8]) -> Result<(), BulkError>,
    ) -> Result<(), BulkError> {
        let chunks = std::mem::take(&mut self.chunks);
        let mut entries = std::mem::take(&mut self.entries);
        self.chunk_bytes = 0;
        let key = |&(_, c, at, k, _): &Entry| &chunks[c as usize][at as usize..(at + k) as usize];
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| key(a).cmp(key(b))));
        if let Some(pair) = entries
            .windows(2)
            .find(|w| w[0].0 == w[1].0 && key(&w[0]) == key(&w[1]))
        {
            return Err(duplicate(key(&pair[0])));
        }
        for e in &entries {
            let (_, c, at, k, v) = *e;
            let start = (at + k) as usize;
            each(key(e), &chunks[c as usize][start..start + v as usize])?;
        }
        Ok(())
    }

    /// Writes the buffer as one run.
    pub(crate) fn spill(
        &mut self,
        scratch: &Scratch,
        duplicate: &DuplicateError,
    ) -> Result<(), BulkError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        scratch.check_disk(self.bytes() as u64)?;
        let opts = sst_options(self.family);
        let mut sink = Sink::new(scratch, self.family, &opts, u64::MAX);
        self.drain(duplicate, |key, value| sink.put(key, value))?;
        self.runs.push(sink.finish()?);
        Ok(())
    }

    /// Makes one run of the runs of a tier once there are `fan` of them, so the number of runs a
    /// merge reads at once, and with it its memory, stays bounded.
    pub(crate) fn compact(
        &mut self,
        scratch: &Scratch,
        (fan, room): (usize, usize),
        duplicate: &dyn Fn(u16) -> BulkError,
    ) -> Result<(), BulkError> {
        let mut tier = 0;
        while self.runs.iter().any(|r| r.tier >= tier) {
            if self.runs.iter().filter(|r| r.tier == tier).count() >= fan {
                let (due, kept) = std::mem::take(&mut self.runs)
                    .into_iter()
                    .partition(|r| r.tier == tier);
                self.runs = kept;
                let run = match overlap(&due) {
                    true => merge(scratch, self.family, due, room, true, duplicate)?,
                    false => join(due),
                };
                self.runs.push(run);
            }
            tier += 1;
        }
        Ok(())
    }

    /// The runs as one: files in key order that do not overlap, and not too many of them.
    pub(crate) fn settle(
        &mut self,
        scratch: &Scratch,
        room: usize,
        duplicate: &dyn Fn(u16) -> BulkError,
    ) -> Result<Run, BulkError> {
        let runs = std::mem::take(&mut self.runs);
        let files = runs.iter().map(|r| r.files.len()).sum::<usize>();
        let bytes = runs.iter().map(Run::bytes).sum::<u64>();
        // A label that held nothing has a part of `node` and `acl` to itself: its files go
        // straight to the last level, as many as it takes, but not small ones: the store
        // keeps every file open.
        let few = files <= MAX_FILES
            || (matches!(self.family, NODE | ACL) && bytes / files as u64 >= MIN_FILE / 2);
        if few && !overlap(&runs) {
            return Ok(join(runs));
        }
        merge(scratch, self.family, runs, room, true, duplicate)
    }

    /// Only looks for a key in two runs, and removes them.
    pub(crate) fn check(
        &mut self,
        scratch: &Scratch,
        room: usize,
        duplicate: &dyn Fn(u16) -> BulkError,
    ) -> Result<(), BulkError> {
        let runs = std::mem::take(&mut self.runs);
        if overlap(&runs) {
            merge(scratch, self.family, runs, room, false, duplicate)?;
            return Ok(());
        }
        for file in runs.iter().flat_map(|r| &r.files) {
            let _ = std::fs::remove_file(&file.path);
        }
        Ok(())
    }

    /// Hands every entry to `each` in key order, holding at most about `room` bytes.
    pub(crate) fn replay(
        &mut self,
        scratch: &Scratch,
        room: usize,
        mut each: impl FnMut(&[u8], &[u8]) -> Result<(), BulkError>,
    ) -> Result<(), BulkError> {
        let twice = |_: &[u8]| corrupt("a repeated row was logged twice");
        if self.runs.is_empty() && self.bytes() <= room {
            return self.drain(&twice, each);
        }
        self.spill(scratch, &twice)?;
        let runs = std::mem::take(&mut self.runs);
        let dir = scratch.path("replay");
        let readahead = readahead(room, runs.len());
        let db = open_runs(&dir, runs)?;
        let mut it = db.raw_iterator_opt(scan_options(readahead));
        it.seek_to_first();
        while let (Some(key), Some(value)) = (it.key(), it.value()) {
            each(key, value)?;
            it.next();
        }
        it.status()?;
        drop(it);
        close(db, &dir);
        Ok(())
    }
}

/// Whether files of different runs share a part of the key space.
fn overlap(runs: &[Run]) -> bool {
    let mut files: Vec<_> = runs.iter().flat_map(|r| &r.files).collect();
    files.sort_unstable_by(|a, b| a.first.cmp(&b.first));
    files.windows(2).any(|w| w[0].last >= w[1].first)
}

/// Runs that do not overlap are one run as they are.
fn join(runs: Vec<Run>) -> Run {
    let mut whole = Run::default();
    for run in runs {
        whole.tier = whole.tier.max(run.tier + 1);
        add_types(&mut whole.types, &run.types);
        whole.files.extend(run.files);
    }
    whole.files.sort_unstable_by(|a, b| a.first.cmp(&b.first));
    whole
}

/// Runs `jobs` on a thread each and waits for them all. A thread that cannot start, or that
/// panics, is an error: the caller took the rows its jobs work on.
pub(crate) fn side_by_side<T: Send>(
    jobs: impl Iterator<Item = impl FnOnce() -> Result<T, BulkError> + Send>,
) -> Result<Vec<T>, BulkError> {
    std::thread::scope(|s| {
        let start = |job| std::thread::Builder::new().spawn_scoped(s, job);
        let threads: Vec<_> = jobs.map(start).collect();
        let ended: Vec<_> = threads.into_iter().map(|t| t.map(|t| t.join())).collect();
        ended
            .into_iter()
            .map(|thread| match thread {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(corrupt("a thread of the bulk load panicked")),
                Err(e) => Err(corrupt(&format!("cannot start a thread: {e}"))),
            })
            .collect()
    })
}

fn corrupt(what: &str) -> BulkError {
    BulkError::Store(StoreError::Corrupt(what.into()))
}

fn scan_options(readahead: usize) -> rocksdb::ReadOptions {
    let mut options = rocksdb::ReadOptions::default();
    options.fill_cache(false);
    options.set_readahead_size(readahead);
    options
}

/// Read buffer of each source of a merge that may hold `room` bytes in all.
fn readahead(room: usize, sources: usize) -> usize {
    (room / (sources.max(1) * 4)).clamp(16 << 10, 2 << 20)
}

/// A scratch store with each run on a level of its own, the largest at the bottom: its
/// iterator merges them, reading one file of a run at a time. The files move into it.
pub(crate) fn open_runs(dir: &Path, mut runs: Vec<Run>) -> Result<rocksdb::DB, BulkError> {
    runs.sort_by_key(|r| std::cmp::Reverse(r.bytes()));
    let mut block = BlockBasedOptions::default();
    block.set_block_cache(&Cache::new_lru_cache(8 << 20));
    block.set_cache_index_and_filter_blocks(true);
    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block);
    opts.create_if_missing(true);
    opts.set_disable_auto_compactions(true);
    opts.set_level_compaction_dynamic_level_bytes(false);
    opts.set_num_levels(runs.len() as i32 + 2);
    opts.set_keep_log_file_num(1);
    opts.set_max_open_files(OPEN_FILES as i32);
    let db = rocksdb::DB::open(&opts, dir)?;
    let mut ingest = IngestExternalFileOptions::default();
    ingest.set_move_files(true);
    for run in runs {
        let paths: Vec<_> = run.files.into_iter().map(|f| f.path).collect();
        if !paths.is_empty() {
            db.ingest_external_file_opts(&ingest, paths)?;
        }
    }
    Ok(db)
}

fn close(db: rocksdb::DB, dir: &Path) {
    drop(db);
    let _ = std::fs::remove_dir_all(dir);
}

/// Merges `runs` into files that do not overlap, on several threads, and removes them. A
/// type with fewer entries after than before had a key twice: `duplicate` is its error. Without
/// `keep` it only counts, and the run it returns has no files.
fn merge(
    scratch: &Scratch,
    family: usize,
    runs: Vec<Run>,
    room: usize,
    keep: bool,
    duplicate: &dyn Fn(u16) -> BulkError,
) -> Result<Run, BulkError> {
    let (sources, tier) = (runs.len(), runs.iter().map(|r| r.tier).max().unwrap_or(0));
    let (bytes, entries) = runs
        .iter()
        .fold((0, 0), |(b, n), r| (b + r.bytes(), n + r.entries()));
    let mut expected = Types::new();
    runs.iter().for_each(|r| add_types(&mut expected, &r.types));
    let mut samples: Vec<Vec<u8>> = runs
        .iter()
        .flat_map(|r| &r.files)
        .flat_map(|f| f.samples.iter().cloned())
        .collect();
    samples.sort_unstable();
    samples.dedup();
    // A thread needs a buffer for each source, and the filter and index of the file it writes
    // (about two bytes per entry); half the cores are left to the server.
    let writing = (entries / (MAX_FILES - 8) as u64) as usize * 2;
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get().div_ceil(2));
    let threads = cores
        .min(8)
        .min(room / (sources * (128 << 10) + writing).max(1))
        .min((entries / PART) as usize)
        .min(OPEN_FILES / sources)
        .clamp(1, samples.len() + 1);
    let mut cuts: Vec<Option<&[u8]>> = vec![None];
    cuts.extend((1..threads).map(|i| Some(samples[i * samples.len() / threads].as_slice())));
    cuts.push(None);
    scratch.check_disk(if keep { bytes } else { 0 })?;
    let dir = scratch.path("merge");
    let db = open_runs(&dir, runs)?;
    injected(5)?;
    let limit = MIN_FILE.max(bytes / (MAX_FILES - 8) as u64);
    let part = |from: Option<&[u8]>, to: Option<&[u8]>| -> Result<Run, BulkError> {
        let mut options = scan_options(readahead(room, sources * threads));
        if let Some(from) = from {
            options.set_iterate_lower_bound(from);
        }
        if let Some(to) = to {
            options.set_iterate_upper_bound(to);
        }
        let opts = sst_options(family);
        let mut sink = Sink::new(scratch, family, &opts, limit);
        sink.count_only = !keep;
        let mut it = db.raw_iterator_opt(options);
        it.seek_to_first();
        while let (Some(key), Some(value)) = (it.key(), it.value()) {
            sink.put(key, value)?;
            it.next();
        }
        it.status()?;
        sink.finish()
    };
    let mut merged = Run {
        tier: tier + 1,
        ..Run::default()
    };
    let part = &part;
    for run in side_by_side(cuts.windows(2).map(|w| move || part(w[0], w[1])))? {
        add_types(&mut merged.types, &run.types);
        merged.files.extend(run.files);
    }
    injected(4)?;
    close(db, &dir);
    for (ty, n) in expected {
        if merged.types.get(&ty).copied().unwrap_or(0) != n {
            return Err(duplicate(ty));
        }
    }
    Ok(merged)
}

/// Key to id, on disk with a bounded cache: node keys of the load that its relationships
/// may name, and what the caller declared repeated. A RocksDB store of its own, without a
/// write-ahead log: it never outlives the load.
pub(crate) struct KeyIndex(rocksdb::DB);

/// An id and whether its first row was declared repeated.
type Found = (u64, bool);

impl KeyIndex {
    /// `memory` bounds its write buffers and its cache together.
    pub(crate) fn open(dir: &Path, memory: usize) -> Result<Self, BulkError> {
        let cache = Cache::new_lru_cache(memory * 2 / 5);
        // Read one key at a time all over: small blocks, and none to decompress.
        let mut block = BlockBasedOptions::default();
        block.set_block_cache(&cache);
        block.set_block_size(4 << 10);
        block.set_cache_index_and_filter_blocks(true);
        block.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block.set_partition_filters(true);
        block.set_bloom_filter(10.0, false);
        let mut opts = Options::default();
        opts.set_block_based_table_factory(&block);
        opts.set_compression_type(DBCompressionType::None);
        opts.create_if_missing(true);
        opts.set_write_buffer_size((memory / 5).max(64 << 10));
        opts.set_max_write_buffer_number(3);
        opts.set_max_background_jobs(4);
        opts.set_keep_log_file_num(1);
        opts.set_max_open_files(OPEN_FILES as i32);
        // Named, so that a batched read finds the family's handle.
        let family = rocksdb::ColumnFamilyDescriptor::new("default", opts.clone());
        Ok(Self(rocksdb::DB::open_cf_descriptors(
            &opts,
            dir,
            [family],
        )?))
    }

    fn decode(value: &[u8]) -> Result<Found, BulkError> {
        match value.split_last_chunk::<8>() {
            Some(([flag], id)) => Ok((u64::from_be_bytes(*id), *flag == 1)),
            _ => Err(corrupt("bulk key index value")),
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Found>, BulkError> {
        self.0
            .get_pinned(key)?
            .map(|v| Self::decode(&v))
            .transpose()
    }

    /// `keys` ascend: `pk_key` keeps the order of the keys it encodes.
    pub(crate) fn get_many(&self, keys: &[Vec<u8>]) -> Result<Vec<Option<Found>>, BulkError> {
        let cf = self
            .0
            .cf_handle("default")
            .ok_or(StoreError::MissingColumnFamily("default"))?;
        self.0
            .batched_multi_get_cf(&cf, keys, true)
            .into_iter()
            .map(|v| v?.map(|v| Self::decode(&v)).transpose())
            .collect()
    }

    pub(crate) fn put(&self, key: &[u8], id: u64, repeated: bool) -> Result<(), BulkError> {
        let mut value = [u8::from(repeated); 9];
        value[1..].copy_from_slice(&id.to_be_bytes());
        let mut opts = rocksdb::WriteOptions::default();
        opts.disable_wal(true);
        Ok(self.0.put_opt(key, value, &opts)?)
    }

    pub(crate) fn disk_bytes(&self) -> u64 {
        self.0
            .property_int_value("rocksdb.total-sst-files-size")
            .ok()
            .flatten()
            .unwrap_or(0)
    }
}

impl Drop for KeyIndex {
    fn drop(&mut self) {
        self.0.cancel_all_background_work(false);
    }
}

/// Ids found lately, in a table of fixed size: 16 bytes each, whatever the key. A key has one
/// bucket of four, a cache line, where a new entry pushes out the oldest. Entries are told
/// apart by a 64-bit hash with random keys, and the bucket is chosen by another, so nobody can
/// pick two node keys that meet, and chance does it less than once in 10^18 lookups.
pub(crate) struct IdCache {
    hashers: [RandomState; 2],
    shards: Vec<Mutex<Vec<[u64; 2 * WAYS]>>>,
    /// Buckets of one shard.
    buckets: u64,
}

const SHARDS: u64 = 64;
const WAYS: usize = 4;

impl IdCache {
    /// Takes `memory` bytes, page by page as they are first written.
    pub(crate) fn new(memory: usize) -> Self {
        let buckets = memory / (SHARDS as usize * WAYS * 16);
        Self {
            hashers: [RandomState::new(), RandomState::new()],
            shards: (0..SHARDS)
                .map(|_| Mutex::new(vec![[0; 2 * WAYS]; buckets]))
                .collect(),
            buckets: buckets as u64,
        }
    }

    /// Runs `work` on the bucket of a key, with the hash that names its entry.
    fn bucket<T>(
        &self,
        ty: u16,
        key: &str,
        work: impl FnOnce(&mut [u64; 2 * WAYS], u64) -> T,
    ) -> Option<T> {
        let [place, name] = [0, 1].map(|i| self.hashers[i].hash_one((ty, key)));
        let at = (place / SHARDS).checked_rem(self.buckets)? as usize;
        let mut shard = self.shards[(place % SHARDS) as usize]
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        // Zero names an empty entry.
        Some(work(shard.get_mut(at)?, name | 1))
    }

    /// Gives the memory back: nothing is found or kept from now on.
    pub(crate) fn clear(&self) {
        for shard in &self.shards {
            *shard.lock().unwrap_or_else(|p| p.into_inner()) = Vec::new();
        }
    }

    pub(crate) fn get(&self, ty: u16, key: &str) -> Option<NodeId> {
        self.bucket(ty, key, |bucket, name| {
            let entry = bucket.as_chunks::<2>().0.iter().find(|e| e[0] == name)?;
            Some(NodeId(entry[1]))
        })?
    }

    pub(crate) fn put(&self, ty: u16, key: &str, id: NodeId) {
        self.bucket(ty, key, |bucket, name| {
            if !bucket.as_chunks::<2>().0.iter().any(|e| e[0] == name) {
                bucket.rotate_right(2);
                bucket[..2].copy_from_slice(&[name, id.0]);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As many runs as a merge ever reads, all over each other.
    #[test]
    fn a_merge_reads_256_overlapping_runs() {
        let refused = |what: String| BulkError::Refused(what);
        for twice in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let scratch = Scratch::new(dir.path().into(), 0);
            let mut sorter = Sorter::new(PK, 64);
            for run in 0..256u32 {
                for i in 0..4 {
                    sorter.put(&(i * 256 + run).to_be_bytes(), &run.to_be_bytes());
                }
                if twice && run == 200 {
                    sorter.put(&7u32.to_be_bytes(), b"again");
                }
                sorter
                    .spill(&scratch, &|_| refused("in a run".into()))
                    .unwrap();
            }
            let run = sorter.settle(&scratch, 1 << 20, &|ty| refused(format!("type {ty}")));
            if twice {
                assert!(matches!(run, Err(BulkError::Refused(why)) if why == "type 7"));
                continue;
            }
            let run = run.unwrap();
            assert_eq!(run.entries(), 1024);
            assert!(run.files.windows(2).all(|w| w[0].last < w[1].first));
            let db = open_runs(&dir.path().join("read"), vec![run]).unwrap();
            for key in 0..1024u32 {
                let value = db.get(key.to_be_bytes()).unwrap().unwrap();
                assert_eq!(value, (key % 256).to_be_bytes());
            }
        }
    }

    #[test]
    fn the_id_cache_keeps_the_ids_of_the_label_asked_for() {
        let cache = IdCache::new(64 << 10);
        for i in 0..10_000u64 {
            cache.put(1, &i.to_string(), NodeId(i));
        }
        let hits = (0..10_000u64).filter(|i| {
            let hit = cache.get(1, &i.to_string());
            assert!(hit.is_none_or(|id| id == NodeId(*i)));
            hit.is_some()
        });
        assert!((2_000..=4_096).contains(&hits.count()));
        assert!(cache.get(2, "9999").is_none());
        cache.clear();
        cache.put(1, "9999", NodeId(1));
        assert!(cache.get(1, "9999").is_none());
        assert!(cache
            .shards
            .iter()
            .all(|s| s.lock().unwrap().capacity() == 0));
        let none = IdCache::new(0);
        none.put(1, "a", NodeId(1));
        assert!(none.get(1, "a").is_none());
    }
}
