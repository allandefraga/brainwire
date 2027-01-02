//! Tells a write-ahead log torn at its end (a crash in the middle of a write; the commit was
//! never acknowledged) from one damaged before commits that were acknowledged. RocksDB replays
//! up to the first damaged record in both cases and says nothing about what it left behind.
//!
//! Log format (`db/log_format.h`): blocks of 32 KiB holding fragments, each a masked CRC-32C of
//! what follows it (4 bytes), a length (2), a type (1) and the payload. Little endian.

use std::io::Read;
use std::path::{Path, PathBuf};

use crate::db::StoreError;

const BLOCK: usize = 32 << 10;
const HEADER: usize = 7;
/// Fragment types that start a commit: a whole record, or the first part of one.
const STARTS: [u8; 2] = [1, 2];

const CRC: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = if c & 1 == 1 {
                (c >> 1) ^ 0x82f6_3b78
            } else {
                c >> 1
            };
            bit += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

fn crc(bytes: &[u8]) -> u32 {
    let sum = bytes
        .iter()
        .fold(!0, |c: u32, &b| (c >> 8) ^ CRC[usize::from(c as u8 ^ b)]);
    // Stored masked, as RocksDB writes it.
    (!sum).rotate_right(15).wrapping_add(0xa282_ead8)
}

/// The offset of the first damaged fragment, if the start of an intact commit follows it.
fn damage_before_commits(log: &mut impl Read) -> std::io::Result<Option<u64>> {
    let (mut block, mut start, mut damaged) = (Vec::with_capacity(BLOCK), 0, None);
    loop {
        block.clear();
        log.by_ref().take(BLOCK as u64).read_to_end(&mut block)?;
        let mut rest = &block[..];
        while rest.len() >= HEADER {
            let len = HEADER + usize::from(u16::from_le_bytes([rest[4], rest[5]]));
            let at = start + (block.len() - rest.len()) as u64;
            let Some(fragment) = rest.get(..len) else {
                damaged.get_or_insert(at);
                break;
            };
            let stored = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]);
            if stored != crc(&fragment[6..]) {
                damaged.get_or_insert(at);
            } else if damaged.is_some() && STARTS.contains(&rest[6]) {
                return Ok(damaged);
            }
            rest = &rest[len..];
        }
        if block.len() < BLOCK {
            return Ok(None);
        }
        start += BLOCK as u64;
    }
}

/// Refuses a store whose logs would lose acknowledged commits without a word.
pub(crate) fn check(store: &Path) -> Result<(), StoreError> {
    let error = |e: std::io::Error| StoreError::Corrupt(format!("cannot read the log files: {e}"));
    let logs: Vec<PathBuf> = std::fs::read_dir(store)
        .map_err(error)?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| path.extension().is_some_and(|x| x == "log"))
        .collect();
    // Every open leaves a log behind, even an empty one. Only a creation cut short has none: it
    // still has the first MANIFEST, which the end of the first open replaces.
    let created = || std::fs::read(store.join("CURRENT")).is_ok_and(|x| x != b"MANIFEST-000001\n");
    if logs.is_empty() && created() {
        return Err(StoreError::Corrupt(format!(
            "no write-ahead log (*.log) in {}: something deleted it, and the latest commits may \
             have been only there. Nothing was changed. Restore a checkpoint, or create the empty \
             file {} to start without them",
            store.display(),
            store.join("000000.log").display()
        )));
    }
    for path in logs {
        let mut log = std::fs::File::open(&path).map_err(error)?;
        if let Some(at) = damage_before_commits(&mut log).map_err(error)? {
            return Err(StoreError::Corrupt(format!(
                "write-ahead log {} is damaged at byte {at} and later commits follow it. Nothing \
                 was changed. Restore a checkpoint, or copy the database directory and then cut \
                 the file with `truncate -s {at}` to start without the commits from there on",
                path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::db::{Database, Resources, StoreConfig};
    use crate::txn::Cf;
    use std::path::{Path, PathBuf};

    fn commits(db: &Database) -> usize {
        db.begin().scan_prefix(Cf::Note, &[]).unwrap().len()
    }

    /// A store closed with 20 commits only in its log, and that log.
    fn store(dir: &Path, res: &Resources) -> (PathBuf, u64) {
        let db = Database::open(dir, res).unwrap();
        for i in 0..20u8 {
            let mut txn = db.begin();
            txn.put(Cf::Note, vec![i], vec![i; 10_000]);
            txn.commit().unwrap();
        }
        drop(db);
        let logs = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
        let (len, log) = logs
            .filter(|p| p.extension().is_some_and(|x| x == "log"))
            .map(|p| (p.metadata().unwrap().len(), p))
            .max()
            .unwrap();
        (log, len)
    }

    #[test]
    fn a_torn_end_opens_and_damage_before_other_commits_is_refused_with_the_way_out() {
        let res = Resources::new(StoreConfig::for_tests());
        for torn in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let (log, len) = store(dir.path(), &res);
            assert!(len > 200_000, "{len}");
            let mut bytes = std::fs::read(&log).unwrap();
            if torn {
                // The last commit reached the disk in part, then garbage.
                bytes.truncate(bytes.len() - 5_000);
                bytes.extend([0xa5; 40_000]);
            } else {
                bytes[100_000] ^= 0xff;
            }
            std::fs::write(&log, &bytes).unwrap();
            if torn {
                assert_eq!(commits(&Database::open(dir.path(), &res).unwrap()), 19);
                continue;
            }
            let Err(error) = Database::open(dir.path(), &res) else {
                panic!("damaged before acknowledged commits")
            };
            let error = error.to_string();
            let cut = error.split("truncate -s ").nth(1).expect(&error);
            let cut = cut.split('`').next().unwrap().parse().unwrap();
            // Refused without a change, and the message's way out works.
            assert_eq!(std::fs::read(&log).unwrap(), bytes);
            bytes.truncate(cut);
            std::fs::write(&log, &bytes).unwrap();
            let left = commits(&Database::open(dir.path(), &res).unwrap());
            assert!((8..=10).contains(&left), "{left}");
        }
    }

    #[test]
    fn a_store_without_any_log_is_refused_with_the_way_out() {
        let res = Resources::new(StoreConfig::for_tests());
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = store(dir.path(), &res);
        std::fs::remove_file(log).unwrap();
        let Err(error) = Database::open(dir.path(), &res) else {
            panic!("the commits of the deleted log are gone")
        };
        let error = error.to_string();
        let way_out = error.split("empty file ").nth(1).expect(&error);
        std::fs::write(way_out.split(" to start").next().unwrap(), "").unwrap();
        assert_eq!(commits(&Database::open(dir.path(), &res).unwrap()), 0);
        // A creation cut short after CURRENT and before its log opens.
        let new = tempfile::tempdir().unwrap();
        drop(Database::open(new.path(), &res).unwrap());
        for file in std::fs::read_dir(new.path()).unwrap() {
            let file = file.unwrap().path();
            let name = file.file_name().unwrap().to_str().unwrap();
            if name.starts_with("MANIFEST") {
                std::fs::rename(&file, new.path().join("MANIFEST-000001")).unwrap();
            } else if name.ends_with(".log") {
                std::fs::remove_file(&file).unwrap();
            }
        }
        std::fs::write(new.path().join("CURRENT"), "MANIFEST-000001\n").unwrap();
        assert_eq!(commits(&Database::open(new.path(), &res).unwrap()), 0);
    }

    /// Without the log in the middle, the later ones hold relationships and index entries of
    /// commits whose other half is gone.
    #[test]
    fn a_missing_log_between_the_others_is_refused() {
        let res = Resources::new(StoreConfig::for_tests());
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &res).unwrap();
        let logs = || {
            let mut logs: Vec<PathBuf> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| p.extension().is_some_and(|x| x == "log"))
                .collect();
            logs.sort();
            logs
        };
        let mut n = 0u32;
        while logs().len() < 3 {
            let mut txn = db.begin();
            txn.put(Cf::Note, n.to_be_bytes().to_vec(), vec![1; 1 << 20]);
            txn.commit().unwrap();
            n += 1;
            assert!(n < 200, "the note family never flushed");
        }
        drop(db);
        let oldest = logs().remove(0);
        let kept = std::fs::read(&oldest).unwrap();
        std::fs::remove_file(&oldest).unwrap();
        let Err(error) = Database::open(dir.path(), &res) else {
            panic!("a log is missing")
        };
        assert!(error.to_string().contains("Missing WAL"), "{error}");
        // Putting the file back is enough.
        std::fs::write(&oldest, kept).unwrap();
        assert_eq!(
            commits(&Database::open(dir.path(), &res).unwrap()),
            n as usize
        );
    }
}
