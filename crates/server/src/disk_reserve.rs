//! Space set aside so that a server that died on a full volume can start again: opening a store
//! writes files, and with no byte free it cannot. The start gives the reserve back to the volume
//! and a later start, with room again, sets it aside anew.
use std::io::Write;
use std::path::Path;

const FILE: &str = ".disk-reserve";
const BYTES: u64 = 64 << 20;
/// A smaller volume, or a nearly full one, is left alone.
const ROOM: u64 = 1 << 30;

/// Before the stores open: frees the reserve when the volume has less than it `free`.
pub(crate) fn release(data_dir: &Path, free: Option<u64>) {
    let Some(free) = free.filter(|free| *free < BYTES) else {
        return;
    };
    if std::fs::remove_file(data_dir.join(FILE)).is_ok() {
        eprintln!(
            "warning: the data volume is full ({} MiB free); released a reserve of {} MiB to \
             start. Writes stay refused until there is space: free some or grow the volume",
            free >> 20,
            BYTES >> 20
        );
    }
}

/// After the stores opened: writes the reserve if it is missing or cut short.
pub(crate) fn keep(data_dir: &Path, free: Option<u64>) -> std::io::Result<()> {
    let path = data_dir.join(FILE);
    let whole = std::fs::metadata(&path).is_ok_and(|m| m.len() >= BYTES);
    if whole || free.is_none_or(|free| free < ROOM) {
        return Ok(());
    }
    // Written, not only sized: a sparse file holds no space.
    let mut file = std::fs::File::create(path)?;
    let block = vec![0u8; 1 << 20];
    for _ in 0..BYTES >> 20 {
        file.write_all(&block)?;
    }
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reserve_is_kept_with_room_and_released_on_a_full_volume() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FILE);
        keep(dir.path(), Some(ROOM - 1)).unwrap();
        assert!(!file.exists(), "a small volume is left alone");
        std::fs::write(&file, b"cut short").unwrap();
        keep(dir.path(), Some(ROOM)).unwrap();
        assert_eq!(std::fs::metadata(&file).unwrap().len(), BYTES);
        release(dir.path(), Some(BYTES));
        assert!(file.exists());
        release(dir.path(), Some(0));
        assert!(!file.exists());
        release(dir.path(), Some(0));
    }
}
