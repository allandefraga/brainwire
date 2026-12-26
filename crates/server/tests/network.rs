//! What the network may do to a running server, with logins on.
use std::{
    path::Path,
    process::{Command, Output},
};

mod support;
use support::*;

fn setup(dir: &Path) {
    let text = format!(
        r#"{{"principals":[{{"id":"admin","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"write"}},"instance_admin":true}}]}}"#
    );
    std::fs::write(dir.join("policy.json"), text).unwrap();
    let health = format!(r#"{{"principal":"admin","credentials":"{ADMIN}"}}"#);
    let path = dir.join("health.json");
    std::fs::write(&path, health).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn probe(dir: &Path, address: &str, mode: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_brainwire"))
        .args(["probe", "--address", address, "--mode", mode])
        .args(["--timeout-ms", "20000"])
        .env("BRAINWIRE_BOLT_AUTH_FILE", dir.join("health.json"))
        .output()
        .unwrap()
}

#[test]
fn every_probe_passes_on_a_full_server() {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let server = start(dir.path(), &[("BRAINWIRE_SERVER_MAX_CONNECTIONS", "2")]);
    let mut members: Vec<_> = (0..2)
        .map(|_| Bolt::connect(&server, "admin", ADMIN))
        .collect();
    let (_, answer) = Bolt::login(&server.1, "admin", ADMIN);
    let full = "Neo.TransientError.Request.NoThreadsAvailable";
    assert_eq!(outcome(&answer), full);
    for mode in ["handshake", "live", "ready"] {
        let output = probe(dir.path(), &server.1, mode);
        assert!(output.status.success(), "{mode}: {output:?}");
    }
    // Liveness is about the process, not about who may log on to it.
    std::fs::write(
        dir.path().join("health.json"),
        r#"{"principal":"admin","credentials":"old"}"#,
    )
    .unwrap();
    assert!(probe(dir.path(), &server.1, "handshake").status.success());
    assert!(!probe(dir.path(), &server.1, "live").status.success());
    for member in &mut members {
        assert_eq!(member.run("RETURN 1"), "ok");
    }
}
