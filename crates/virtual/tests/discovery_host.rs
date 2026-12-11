#![cfg(feature = "duckdb-engine")]
//! The process-wide catalog host. One test, because the host and its location are process state.
use brainwire_virtual::discovery;
use std::sync::Arc;

#[test]
fn one_shared_host_wiped_at_first_open_and_retried_after_a_failure() {
    let root = tempfile::tempdir().unwrap();

    // A failed open is reported, not remembered: the next call retries.
    let blocker = root.path().join("file");
    std::fs::write(&blocker, b"x").unwrap();
    discovery::configure(blocker.join("host"));
    assert!(discovery::host().is_err());
    assert!(discovery::host().is_err());
    std::fs::remove_file(&blocker).unwrap();
    let first = discovery::host().expect("the failed open is retried");

    // Every caller (every virtual graph) gets the same host.
    assert!(Arc::ptr_eq(&first, &discovery::host().unwrap()));
    drop(first);

    // A stale directory from an earlier run is wiped when the host is opened, and is private.
    let dir = root.path().join(".vgraphs").join(".catalog-host");
    discovery::configure(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("stale"), b"old").unwrap();
    let host = discovery::host().unwrap();
    assert!(!dir.join("stale").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
    }
    drop(host);
}
