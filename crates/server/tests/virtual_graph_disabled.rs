//! Without the feature, `vgraph` says so instead of pretending to work.
#![cfg(not(feature = "virtual-duckdb-engine"))]
use std::process::Command;

#[test]
fn vgraph_without_the_feature_errors_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_brainwire"))
        .current_dir(dir.path())
        .args(["vgraph", "status"])
        .env("BRAINWIRE_SERVER_DATA_DIR", dir.path().join("data"))
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("without virtual graph support"));
}
