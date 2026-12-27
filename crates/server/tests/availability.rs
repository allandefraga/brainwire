//! `availability.mode` from variables alone, as an operator uses it: three voters, a primary with
//! its standby, `brainwire status` for each, and no trace of any of it on a single server.
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::Value;

mod support;
use support::*;

const TOKEN: &str = "peer-secret-0123456789abcdef0123456789abcdef";

struct Member {
    dir: PathBuf,
    peer: String,
    set: Vec<(String, String)>,
}

impl Member {
    fn new(root: &Path, name: &str, mode: &str) -> Member {
        let dir = root.join(name);
        std::fs::create_dir(&dir).unwrap();
        let policy = format!(
            r#"{{"principals":[{{"id":"admin","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"write"}},"instance_admin":true}}]}}"#
        );
        std::fs::write(dir.join("policy.json"), policy).unwrap();
        let token = dir.join("token");
        std::fs::write(&token, TOKEN).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
        let peer = free_address();
        let mut member = Member {
            dir,
            peer: peer.clone(),
            set: Vec::new(),
        };
        member.set("AVAILABILITY_MODE", mode);
        member.set("AVAILABILITY_CLUSTER_ID", "graphs");
        member.set("AVAILABILITY_LISTEN", &peer);
        member.set("AVAILABILITY_TOKEN_FILE", token.to_str().unwrap());
        member
    }

    fn set(&mut self, name: &str, value: &str) {
        let name = format!("BRAINWIRE_{name}");
        self.set.retain(|(known, _)| *known != name);
        self.set.push((name, value.into()));
    }

    fn start(&self) -> Server {
        let set: Vec<_> = self.set.iter().map(|(k, v)| (&**k, &**v)).collect();
        start(&self.dir, &set)
    }

    /// Whether it went well, and everything it said. `at` is where the server takes clients.
    fn run(&self, command: &str, args: &[&str], at: Option<&Server>) -> (bool, String, String) {
        let mut command = command_of(&self.dir, command, args);
        command.envs(self.set.iter().cloned());
        if let Some(server) = at {
            command.env("BRAINWIRE_SERVER_LISTEN", &server.1);
        }
        let out = command.output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        let (said, errors) = (text(out.stdout), text(out.stderr));
        assert!(
            !said.contains(TOKEN) && !errors.contains(TOKEN),
            "{said}{errors}"
        );
        (out.status.success(), said, errors)
    }

    fn status(&self, at: Option<&Server>) -> (bool, Value) {
        let (well, said, errors) = self.run("status", &["--json"], at);
        let value = serde_json::from_str(&said).unwrap_or_else(|e| panic!("{e}: {said}{errors}"));
        (well, value)
    }

    fn until(&self, at: Option<&Server>, wanted: impl Fn(bool, &Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let (well, value) = self.status(at);
            if wanted(well, &value) {
                return value;
            }
            assert!(Instant::now() < deadline, "{value:#}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// A new ext4 volume is not quite empty.
fn new_volume(member: &Member) {
    std::fs::create_dir_all(member.dir.join("data/lost+found")).unwrap();
}

fn next(status: &Value) -> String {
    let problems = status["problems"].as_array().unwrap().iter();
    let steps = problems.map(|problem| problem["next"].as_str().unwrap());
    steps.collect::<Vec<_>>().join("\n")
}

fn write(server: &Server, name: &str) -> String {
    let mut bolt = Bolt::connect(server, "admin", ADMIN);
    bolt.run(&format!("CREATE (:Ticket {{entity_id: '{name}'}})"))
}

#[test]
fn three_voters_run_and_are_managed_with_variables_alone() {
    let root = tempfile::tempdir().unwrap();
    let mut voters: Vec<_> = (1..=3)
        .map(|id| Member::new(root.path(), &format!("voter-{id}"), "quorum"))
        .collect();
    let peers: Vec<_> = (1..)
        .zip(&voters)
        .map(|(id, voter)| format!("{id}={}", voter.peer))
        .collect();
    for (ordinal, voter) in voters.iter_mut().enumerate() {
        voter.set("QUORUM_PEERS", &peers.join(","));
        voter.set("QUORUM_NODE_ID", &format!("brainwire-{ordinal}"));
        voter.set("QUORUM_HEARTBEAT_MS", "150");
        voter.set("QUORUM_ELECTION_TIMEOUT_MS", "700");
        new_volume(voter);
        let (well, said, errors) = voter.run("cluster", &["provision"], None);
        assert!(well && said.contains("provisioned"), "{said}{errors}");
    }
    let (well, before) = voters[0].status(None);
    assert!(!well && before["health"] == "down", "{before:#}");
    assert!(next(&before).contains("start voter 1"), "{before:#}");

    let mut servers: Vec<_> = voters.iter().map(|voter| Some(voter.start())).collect();
    let fresh = voters[0].until(servers[0].as_ref(), |_, status| {
        next(status).contains("run `brainwire cluster init")
    });
    assert_eq!(fresh["voters"][2]["state"], "not initialized");
    let schemas = root.path().join("schemas.json");
    let schema = r#"{"tickets":{"version":"1","nodes":[{"label":"Ticket"},{"label":"Person"}]}}"#;
    std::fs::write(&schemas, schema).unwrap();
    let init = ["init", "--schemas", schemas.to_str().unwrap()];
    let (well, said, errors) = voters[1].run("cluster", &init, None);
    assert!(well, "{said}{errors}");

    let healthy = |well: bool, status: &Value| well && status["health"] == "healthy";
    let status = voters[0].until(servers[0].as_ref(), healthy);
    assert_eq!(status["mode"], "quorum");
    let states = status["voters"].as_array().unwrap().iter();
    let leader = states.clone().position(|v| v["state"] == "leader").unwrap();
    assert_eq!(states.filter(|v| v["state"] == "follower").count(), 2);
    assert_eq!(write(servers[leader].as_ref().unwrap(), "t1"), "ok");

    // The older commands take the same variables.
    let (well, said, _) = voters[leader].run("cluster", &["probe"], None);
    assert!(
        well && said.contains("quorum_read_barrier_passed"),
        "{said}"
    );
    assert!(voters[0].run("cluster", &["inspect"], None).0);
    let (well, said, _) = voters[0].run("config", &["show"], None);
    let row = "quorum.heartbeat_ms      = 150            (env BRAINWIRE_QUORUM_HEARTBEAT_MS)";
    assert!(well && said.contains(row), "{said}");

    // The leader goes, and comes back.
    servers[leader] = None;
    let other = (leader + 1) % 3;
    let status = voters[other].until(servers[other].as_ref(), |well, status| {
        !well && status["health"] == "degraded" && status["leader"].is_string()
    });
    let lost = format!("start voter {}", leader + 1);
    assert!(next(&status).contains(&lost), "{status:#}");
    servers[leader] = Some(voters[leader].start());
    voters[other].until(servers[other].as_ref(), healthy);

    // A voter whose disk is lost.
    let lost = other;
    servers[lost] = None;
    std::fs::remove_dir_all(voters[lost].dir.join("data")).unwrap();
    new_volume(&voters[lost]);
    let (_, status) = voters[lost].status(None);
    assert!(
        next(&status).contains("brainwire cluster replace"),
        "{status:#}"
    );
    voters[leader].until(servers[leader].as_ref(), |_, s| s["leader"].is_string());
    let (well, said, errors) = voters[lost].run("cluster", &["replace"], None);
    assert!(well && said.contains("replaced"), "{said}{errors}");
    servers[lost] = Some(voters[lost].start());
    voters[lost].until(servers[lost].as_ref(), healthy);

    // One alone cannot serve.
    servers[lost] = None;
    servers[leader] = None;
    let last = (0..3).find(|at| servers[*at].is_some()).unwrap();
    let (well, status) = voters[last].status(servers[last].as_ref());
    assert!(!well && status["health"] == "down", "{status:#}");
    assert!(next(&status).contains("start one more"), "{status:#}");

    // Back to one server: the graph's directory of a stopped voter, moved to a new one.
    drop(servers);
    let single = root.path().join("single");
    std::fs::create_dir_all(single.join("data")).unwrap();
    std::fs::copy(
        voters[0].dir.join("policy.json"),
        single.join("policy.json"),
    )
    .unwrap();
    let graph = voters[last].dir.join("data/tickets");
    std::fs::rename(graph, single.join("data/tickets")).unwrap();
    let server = start(&single, &[]);
    assert_eq!(write(&server, "t2"), "ok");
    let mut bolt = Bolt::connect(&server, "admin", ADMIN);
    let answers = bolt.run_with("MATCH (t:Ticket) RETURN count(t)", map(&[]), "tickets");
    assert!(format!("{answers:?}").contains("[Int(2)]"), "{answers:?}");
}

#[test]
fn a_pair_runs_and_changes_roles_with_variables_alone() {
    let root = tempfile::tempdir().unwrap();
    let mut a = Member::new(root.path(), "a", "standby");
    let mut b = Member::new(root.path(), "b", "standby");
    a.set("STANDBY_ROLE", "primary");
    b.set("STANDBY_ROLE", "standby");
    a.set("STANDBY_PEER", &b.peer);
    b.set("STANDBY_PEER", &a.peer);
    for side in [&mut a, &mut b] {
        side.set("STANDBY_MIN_FREE", "1MiB");
    }
    let first = a.start();
    let alone = a.until(Some(&first), |_, status| status["health"] == "degraded");
    assert!(next(&alone).contains("whether the standby"), "{alone:#}");
    let mut bolt = Bolt::connect(&first, "admin", ADMIN);
    assert_eq!(bolt.run("CALL db.createLabel('Ticket')"), "ok");
    assert_eq!(write(&first, "t1"), "ok");

    let second = b.start();
    let level = |well: bool, status: &Value| {
        let copies = status["copies"].as_array().cloned().unwrap_or_default();
        let level = |copy: &Value| copy["state"] == "following" && copy["behind"] == 0;
        well && copies.iter().any(|copy| copy["graph"] == "tickets") && copies.iter().all(level)
    };
    b.until(Some(&second), level);
    std::thread::sleep(Duration::from_secs(3));
    let status = b.until(Some(&second), level);
    assert_eq!(status["leader"], format!("the primary, {}", a.peer));
    let status = a.until(Some(&first), |well, _| well);
    assert_eq!(status["leader"], "this server");

    drop((bolt, first));
    let status = b.until(Some(&second), |well, _| !well);
    assert!(
        next(&status).contains("brainwire standby promote"),
        "{status:#}"
    );
    drop(second);
    // The role is the one setting that changes.
    let (well, said, errors) = b.run("standby", &["promote"], None);
    assert!(well && said.contains("Promoted"), "{said}{errors}");
    let (_, status) = b.status(None);
    assert!(
        next(&status).contains("BRAINWIRE_STANDBY_ROLE=primary"),
        "{status:#}"
    );
    b.set("STANDBY_ROLE", "primary");
    let second = b.start();
    let mut bolt = Bolt::connect(&second, "admin", ADMIN);
    let answers = bolt.run_with("MATCH (t:Ticket) RETURN t.entity_id", map(&[]), "tickets");
    assert!(format!("{answers:?}").contains("t1"), "{answers:?}");

    // The old primary does not serve again, and says why.
    let refused = command_of(&a.dir, "serve", &[])
        .envs(a.set.clone())
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let (_, status) = a.status(None);
    assert!(
        next(&status).contains("BRAINWIRE_STANDBY_ROLE=standby"),
        "{status:#}"
    );
}

#[test]
fn a_single_server_has_no_trace_of_the_other_modes() {
    let root = tempfile::tempdir().unwrap();
    let policy = format!(
        r#"{{"principals":[{{"id":"admin","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"write"}},"instance_admin":true}}]}}"#
    );
    std::fs::write(root.path().join("policy.json"), policy).unwrap();
    let status = |at: &str| {
        let mut command = command_of(root.path(), "status", &[]);
        let out = command.env("BRAINWIRE_SERVER_LISTEN", at).output().unwrap();
        (out.status.success(), String::from_utf8(out.stdout).unwrap())
    };
    let server = start(root.path(), &[]);
    let (well, said) = status(&server.1);
    assert!(well && said.contains("a single server"), "{said}");
    let at = server.1.clone();
    server.terminate();
    let (well, said) = status(&at);
    assert!(!well && said.contains("brainwire serve"), "{said}");
    // What a server without these settings has always left.
    let left = std::fs::read_dir(root.path().join("data")).unwrap();
    let mut left: Vec<_> = left
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, [".disk-reserve", ".spill", "tickets"]);
}

#[test]
fn no_secret_is_shown_and_a_wrong_setting_stops_the_start() {
    let root = tempfile::tempdir().unwrap();
    let mut voter = Member::new(root.path(), "voter", "quorum");
    voter.set("QUORUM_NODE_ID", "1");
    let peers = format!("1={},2=127.0.0.1:1,3=127.0.0.1:2", voter.peer);
    voter.set("QUORUM_PEERS", &peers);
    // The secret under a name that is no setting: named in a warning, never shown.
    voter.set("AVAILABILITY_TOKEN", TOKEN);
    let key = root.path().join("key.pem");
    std::fs::write(&key, TOKEN).unwrap();
    // `run` looks for the secret in all that is said.
    for (command, args) in [
        ("config", &["show"][..]),
        ("status", &[]),
        ("status", &["--json"]),
        ("cluster", &["inspect"]),
        ("cluster", &["provision"]),
        ("cluster", &["status"]),
    ] {
        let (_, _, errors) = voter.run(command, args, None);
        assert!(
            errors.contains("BRAINWIRE_AVAILABILITY_TOKEN is not a setting"),
            "{errors}"
        );
    }
    for file in ["CERT", "KEY", "CA"] {
        voter.set(
            &format!("AVAILABILITY_TLS_{file}_FILE"),
            key.to_str().unwrap(),
        );
    }
    let (well, _, errors) = voter.run("serve", &[], None);
    assert!(
        !well && errors.contains("transport configuration"),
        "{errors}"
    );
    voter.set("AVAILABILITY_MODE", "off");
    let (well, _, errors) = voter.run("serve", &[], None);
    assert!(!well && errors.contains("availability.mode = "), "{errors}");
    voter.set("AVAILABILITY_MODE", "quorum");
    let (well, _, errors) = voter.run("serve", &["--refuse-empty"], None);
    assert!(!well && errors.contains("--refuse-empty"), "{errors}");
}
