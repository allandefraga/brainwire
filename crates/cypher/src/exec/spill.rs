//! Spill files for sorts, aggregations and DISTINCT that outgrow the query memory budget.
//! A sort writes ordered runs and merges them (`Sorter` and `Merge` in `run.rs`).
//!
//! A spilling accumulator writes its partial groups to one of [`PARTITIONS`] files chosen by
//! a hash of the group key, so every partial of one key lands in the same partition; each
//! partition is then merged on its own, inside the budget (a partition still too large is
//! split again with another hash seed). Files live in the directory set by
//! [`configure_spill`], are deleted when dropped (success, error or cancellation) and are
//! wiped when the directory is configured again at startup. Total spill bytes across all
//! queries are capped.
use super::val::{Key, PathVal, Val};
use super::{ExecError, Relationship};
use brainwire_core::ids::{EdgeId, EdgeTypeId, NodeId};
use std::collections::BTreeMap;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

pub(super) const PARTITIONS: usize = 32;
/// Deepest re-partitioning before a single partition is merged regardless of its size.
pub(super) const MAX_LEVEL: u32 = 4;
pub(super) const BUFFER: usize = 8 << 10;

struct Config {
    dir: PathBuf,
    cap: u64,
}

static CONFIG: RwLock<Option<Config>> = RwLock::new(None);
static USED: AtomicU64 = AtomicU64::new(0);
static NEXT: AtomicU64 = AtomicU64::new(0);

/// Enables spilling into `dir` (created if missing) with at most `cap` bytes on disk across
/// all queries. Files left by an earlier process are removed. Without this call,
/// aggregations that outgrow the query budget are refused, as before.
pub fn configure_spill(dir: PathBuf, cap: u64) -> std::io::Result<()> {
    std::fs::create_dir_all(&dir)?;
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("spill-"))
        {
            std::fs::remove_file(path)?;
        }
    }
    *CONFIG.write().expect("spill config") = Some(Config { dir, cap });
    Ok(())
}

pub(super) fn enabled() -> bool {
    CONFIG.read().expect("spill config").is_some()
}

/// Spill files created by this process so far.
pub fn spill_files_created() -> u64 {
    NEXT.load(Ordering::Relaxed)
}

/// Bytes currently held in spill files by every query of this process.
pub fn spill_bytes() -> u64 {
    USED.load(Ordering::Relaxed)
}

fn io(error: std::io::Error) -> ExecError {
    ExecError::Spill(format!("spill file: {error}"))
}

/// Partition of `key` at a re-partitioning `level`.
pub(super) fn partition(key: &Key, level: u32) -> usize {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    level.hash(&mut hasher);
    key.hash(&mut hasher);
    (hasher.finish() % PARTITIONS as u64) as usize
}

/// A finished spill file; deleted on drop.
pub(super) struct Run {
    path: PathBuf,
    bytes: u64,
}

impl Run {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn reader(&self) -> Result<Decoder, ExecError> {
        Ok(Decoder {
            input: BufReader::with_capacity(BUFFER, File::open(&self.path).map_err(io)?),
            left: self.bytes,
            next: None,
        })
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        USED.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// A spill file being written. Dropping it unfinished deletes it.
pub(super) struct Writer {
    out: BufWriter<File>,
    run: Run,
    cap: u64,
    buf: Vec<u8>,
}

impl Writer {
    pub fn create() -> Result<Self, ExecError> {
        let config = CONFIG.read().expect("spill config");
        let config = config
            .as_ref()
            .ok_or_else(|| ExecError::Spill("spilling is not configured".into()))?;
        let path = config.dir.join(format!(
            "spill-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let file = File::create(&path).map_err(io)?;
        Ok(Self {
            out: BufWriter::with_capacity(BUFFER, file),
            run: Run { path, bytes: 0 },
            cap: config.cap,
            buf: Vec::new(),
        })
    }

    /// Appends one record: written by `encode` into a length-prefixed frame.
    pub fn record(&mut self, encode: impl FnOnce(&mut Vec<u8>)) -> Result<(), ExecError> {
        self.buf.clear();
        encode(&mut self.buf);
        let bytes = self.buf.len() as u64 + 4;
        if USED.fetch_add(bytes, Ordering::Relaxed) + bytes > self.cap {
            USED.fetch_sub(bytes, Ordering::Relaxed);
            return Err(ExecError::Spill(format!(
                "query spill space exhausted ({} bytes cap)",
                self.cap
            )));
        }
        self.run.bytes += bytes;
        self.out
            .write_all(&(self.buf.len() as u32).to_le_bytes())
            .and_then(|()| self.out.write_all(&self.buf))
            .map_err(io)?;
        // Nobody accounts for it, and the next record may be small.
        if self.buf.capacity() > 8 * BUFFER {
            self.buf = Vec::new();
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Run, ExecError> {
        self.out.flush().map_err(io)?;
        Ok(self.run)
    }
}

/// Reads the records of a [`Run`] back.
pub(super) struct Decoder {
    input: BufReader<File>,
    left: u64,
    next: Option<usize>,
}

impl Decoder {
    /// How many bytes [`Self::next_record`] will allocate; 0 at the end.
    pub fn next_bytes(&mut self) -> Result<usize, ExecError> {
        if self.left == 0 {
            return Ok(0);
        }
        if let Some(next) = self.next {
            return Ok(next);
        }
        let mut len = [0u8; 4];
        self.input.read_exact(&mut len).map_err(io)?;
        Ok(*self.next.insert(u32::from_le_bytes(len) as usize))
    }
    pub fn next_record(&mut self) -> Result<Option<Vec<u8>>, ExecError> {
        if self.left == 0 {
            return Ok(None);
        }
        let mut record = vec![0u8; self.next_bytes()?];
        self.next = None;
        self.input.read_exact(&mut record).map_err(io)?;
        self.left -= record.len() as u64 + 4;
        Ok(Some(record))
    }
}

// -- value encoding ------------------------------------------------------------

pub(super) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(super) fn put_vals(out: &mut Vec<u8>, values: &[Val]) {
    put_u64(out, values.len() as u64);
    for value in values {
        put_val(out, value);
    }
}

fn put_rel(out: &mut Vec<u8>, rel: &Relationship) {
    put_u64(out, rel.source.0);
    out.extend_from_slice(&rel.edge_type.0.to_le_bytes());
    put_u64(out, rel.target.0);
    put_u64(out, rel.id.0);
}

pub(super) fn put_val(out: &mut Vec<u8>, value: &Val) {
    match value {
        Val::Null => out.push(0),
        Val::Bool(b) => out.extend_from_slice(&[1, u8::from(*b)]),
        Val::Int(i) => {
            out.push(2);
            out.extend_from_slice(&i.to_le_bytes());
        }
        Val::Float(f) => {
            out.push(3);
            out.extend_from_slice(&f.to_bits().to_le_bytes());
        }
        Val::Str(s) => {
            out.push(4);
            put_u64(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        Val::Bytes(bytes) => {
            out.push(11);
            put_u64(out, bytes.len() as u64);
            out.extend_from_slice(bytes);
        }
        Val::List(items) => {
            out.push(5);
            put_vals(out, items);
        }
        Val::Map(map) => {
            out.push(6);
            put_u64(out, map.len() as u64);
            for (k, v) in map {
                put_u64(out, k.len() as u64);
                out.extend_from_slice(k.as_bytes());
                put_val(out, v);
            }
        }
        Val::Node(id) => {
            out.push(7);
            put_u64(out, id.0);
        }
        Val::Rel(rel) => {
            out.push(8);
            put_rel(out, rel);
        }
        Val::Temporal(t) => {
            out.push(10);
            super::temporal::encode(t, out);
        }
        Val::Path(path) => {
            out.push(9);
            put_u64(out, path.nodes.len() as u64);
            for node in &path.nodes {
                put_u64(out, node.0);
            }
            put_u64(out, path.rels.len() as u64);
            for rel in &path.rels {
                put_rel(out, rel);
            }
        }
    }
}

/// A cursor over one encoded record. Records are written by this process, so a short or
/// malformed record is a bug or a corrupted file and reported as an error.
pub(super) struct Cursor<'a>(pub &'a [u8]);

impl Cursor<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], ExecError> {
        if self.0.len() < n {
            return Err(ExecError::Spill("truncated spill record".into()));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }
    pub fn u8(&mut self) -> Result<u8, ExecError> {
        Ok(self.take(1)?[0])
    }
    pub fn u64(&mut self) -> Result<u64, ExecError> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }
    fn len(&mut self) -> Result<usize, ExecError> {
        let n = self.u64()? as usize;
        if n > self.0.len() {
            return Err(ExecError::Spill("corrupt spill record length".into()));
        }
        Ok(n)
    }
    fn string(&mut self) -> Result<String, ExecError> {
        let n = self.len()?;
        String::from_utf8(self.take(n)?.to_vec())
            .map_err(|_| ExecError::Spill("corrupt spill string".into()))
    }
    fn rel(&mut self) -> Result<Relationship, ExecError> {
        Ok(Relationship {
            source: NodeId(self.u64()?),
            edge_type: EdgeTypeId(u16::from_le_bytes(
                self.take(2)?.try_into().expect("2 bytes"),
            )),
            target: NodeId(self.u64()?),
            id: EdgeId(self.u64()?),
        })
    }
    pub fn vals(&mut self) -> Result<Vec<Val>, ExecError> {
        let n = self.len()?;
        (0..n).map(|_| self.val()).collect()
    }
    pub fn val(&mut self) -> Result<Val, ExecError> {
        Ok(match self.u8()? {
            0 => Val::Null,
            1 => Val::Bool(self.u8()? != 0),
            2 => Val::Int(self.u64()? as i64),
            3 => Val::Float(f64::from_bits(self.u64()?)),
            4 => Val::Str(self.string()?),
            5 => Val::List(self.vals()?.into()),
            6 => {
                let n = self.len()?;
                let mut map = BTreeMap::new();
                for _ in 0..n {
                    let k = self.string()?;
                    map.insert(k, self.val()?);
                }
                Val::Map(map)
            }
            7 => Val::Node(NodeId(self.u64()?)),
            8 => Val::Rel(self.rel()?),
            9 => {
                let n = self.len()?;
                let nodes = (0..n)
                    .map(|_| self.u64().map(NodeId))
                    .collect::<Result<_, _>>()?;
                let n = self.len()?;
                let rels = (0..n).map(|_| self.rel()).collect::<Result<_, _>>()?;
                Val::Path(Box::new(PathVal { nodes, rels }))
            }
            10 => {
                let raw = self.take(super::temporal::ENCODED)?;
                Val::Temporal(
                    super::temporal::decode(raw)
                        .ok_or_else(|| ExecError::Spill("corrupt spill value".into()))?,
                )
            }
            11 => {
                let n = self.len()?;
                Val::Bytes(self.take(n)?.to_vec())
            }
            _ => return Err(ExecError::Spill("corrupt spill value".into())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_core::temporal::Temporal;

    #[test]
    fn values_round_trip() {
        let rel = Relationship {
            source: NodeId(1),
            edge_type: EdgeTypeId(7),
            target: NodeId(u64::MAX),
            id: EdgeId(42),
        };
        let values = vec![
            Val::Null,
            Val::Bool(true),
            Val::Int(-5),
            Val::Float(f64::NAN),
            Val::Str("é".into()),
            Val::List(
                vec![
                    Val::Int(1),
                    Val::Map(BTreeMap::from([("k".into(), Val::Null)])),
                ]
                .into(),
            ),
            Val::Node(NodeId(9)),
            Val::Bytes(vec![]),
            Val::Bytes(vec![0, 255, 1]),
            Val::Temporal(Temporal::Date(365_241_780_471)),
            Val::Temporal(Temporal::LocalTime(86_399_999_999_999)),
            Val::Temporal(Temporal::LocalDateTime {
                seconds: -5,
                nanos: 999_999_999,
            }),
            Val::Temporal(Temporal::DateTime {
                seconds: i64::MAX,
                nanos: 1,
                offset: -3600,
                zone: brainwire_core::temporal::Zone::read("Europe/Paris"),
            }),
            Val::Temporal(Temporal::Time {
                nanos: 5,
                offset: 3600,
            }),
            Val::Temporal(Temporal::Duration {
                months: -brainwire_core::temporal::LONGEST,
                days: brainwire_core::temporal::LONGEST,
                seconds: -1,
                nanos: 7,
            }),
            Val::Rel(rel),
            Val::Path(Box::new(PathVal {
                nodes: vec![NodeId(1), NodeId(u64::MAX)],
                rels: vec![rel],
            })),
        ];
        let mut out = vec![];
        put_vals(&mut out, &values);
        let back = Cursor(&out).vals().unwrap();
        assert!(Key(back) == Key(values));
    }
}
