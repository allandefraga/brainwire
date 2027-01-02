//! `brainwire standby promote` as an operator uses it: the primary is killed, its standby takes
//! over, and every reader gets the answers it got before.
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

mod support;
use support::*;

const POLICY: &str = r#"{"principals":[
  {"id":"admin","token_sha256":"ADMIN","graphs":{"*":"write"},"instance_admin":true},
  {"id":"alice","token_sha256":"READER","graphs":{"tickets":"read"},"instance_admin":false,
   "node_visibility":{"principals":["user:s:alice"]}}]}"#;

/// One server of the pair: its files are in a directory of its own.
struct Side<'a> {
    dir: &'a Path,
    link: String,
}

impl Side<'_> {
    fn new(dir: &Path) -> Side<'_> {
        std::fs::create_dir(dir).unwrap();
        let policy = POLICY.replace("ADMIN", ADMIN_HASH);
        let policy = policy.replace("READER", READER_HASH);
        std::fs::write(dir.join("policy.json"), policy).unwrap();
        let token = dir.join("token");
        std::fs::write(&token, "0123456789abcdef0123456789abcdef").unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(token, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = free_address();
        Side { dir, link }
    }

    fn configure(&self, role: &str, other: &Side) {
        let listen = match role {
            "primary" => format!("listen = \"{}\"\n", self.link),
            _ => String::new(),
        };
        let text = format!(
            "role = \"{role}\"\ncluster_id = \"one\"\npeer = \"{}\"\ntoken_file = \"token\"\n\
             min_free = \"1MiB\"\ncheck_mib_per_sec = 256\n{listen}",
            other.link
        );
        std::fs::write(self.dir.join("pair.toml"), text).unwrap();
    }

    fn start(&self) -> Server {
        start_with(self.dir, &[], &["--standby-config", "pair.toml"])
    }

    fn standby(&self, args: &[&str]) -> Output {
        let mut command = command_of(self.dir, "standby", &[]);
        command.args(args).output().unwrap()
    }

    fn promote(&self, more: &[&str]) -> (bool, String) {
        let args = [&["promote", "--standby-config", "pair.toml"], more].concat();
        said(self.standby(&args))
    }

    fn status(&self) -> serde_json::Value {
        let out = self.standby(&["status", "--json"]).stdout;
        serde_json::from_slice(&out).unwrap_or_default()
    }

    /// Until every copy holds what the primary had when this was called.
    fn level(&self) {
        std::thread::sleep(Duration::from_secs(3));
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let status = self.status();
            let level =
                |g: &serde_json::Value| g["state"] == "following" && g["sequence"] == g["latest"];
            let graphs = status["graphs"].as_object();
            if status["connected"] == true && graphs.is_some_and(|all| all.values().all(level)) {
                return;
            }
            assert!(Instant::now() < deadline, "{status}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn marker(&self) -> serde_json::Value {
        let text = std::fs::read(self.dir.join("data/.brainwire-standby.json")).unwrap();
        serde_json::from_slice(&text).unwrap()
    }
}

fn said(out: Output) -> (bool, String) {
    let text = [out.stdout, out.stderr].concat();
    (out.status.success(), String::from_utf8(text).unwrap())
}

/// What the administrator and a reader with permissions are told.
fn answers(server: &Server) -> Vec<String> {
    let mut all = Vec::new();
    for (name, token) in [("admin", ADMIN), ("alice", READER)] {
        let mut bolt = Bolt::connect(server, name, token);
        for query in [
            "MATCH (t:Ticket) RETURN id(t), t.entity_id, t.code ORDER BY t.entity_id",
            "MATCH (t:Ticket) RETURN count(t)",
            "MATCH (a:Ticket)-[r:NEXT]->(b:Ticket) RETURN id(a), id(r), id(b), a.code, b.code \
             ORDER BY a.entity_id",
            "MATCH (a:Ticket)-[:NEXT*1..4]->(b:Ticket) RETURN a.entity_id, count(b) \
             ORDER BY a.entity_id",
            "MATCH (t:Ticket {code: 7}) RETURN t.entity_id ORDER BY t.entity_id",
            "MATCH (t:Ticket {entity_id: 't1'}) RETURN t.code",
            "MATCH (t:Ticket {entity_id: 't0'}) RETURN t.code",
            "MATCH (t:Ticket) RETURN sum(t.code), min(t.code), max(t.code)",
            "SHOW INDEXES YIELD name, state RETURN name, state ORDER BY name",
            "SHOW DATABASES YIELD name RETURN name ORDER BY name",
        ] {
            for graph in ["tickets", "other"] {
                let mut answer = bolt.run_with(query, map(&[]), graph);
                // Its bookmark counts the server's own commits, too.
                if outcome(answer.last().unwrap()) == "ok" {
                    answer.pop();
                }
                all.push(format!("{name} {graph} {query}: {answer:?}"));
            }
        }
    }
    all
}

fn fill(server: &Server) {
    let mut admin = Bolt::connect(server, "admin", ADMIN);
    assert_eq!(admin.run("CREATE DATABASE other"), "ok");
    for graph in ["tickets", "other"] {
        let mut run = |query: &str| {
            let answers = admin.run_with(query, map(&[]), graph);
            let last = answers.last().unwrap();
            assert_eq!(outcome(last), "ok", "{query}: {last:?}");
        };
        run("CALL db.createLabel('Ticket')");
        run("CALL db.createRelationshipType('NEXT', 'Ticket', 'Ticket')");
        run("CREATE INDEX FOR (t:Ticket) ON (t.code)");
        run("UNWIND range(0, 59) AS i CREATE (:Ticket {entity_id: 't' + toString(i), code: i % 20})");
        run("MATCH (a:Ticket), (b:Ticket) WHERE a.code + 1 = b.code CREATE (a)-[:NEXT]->(b)");
        for i in (0..60).step_by(3) {
            run(&format!(
                "CALL db.setNodeAcl({{label: 'Ticket', entityId: 't{}', allow: ['user:s:alice'], \
                 deny: [], connectorIds: []}}) YIELD updated RETURN updated",
                (i + 1) % 60
            ));
        }
        run(
            "CALL db.setNodeAcl({label: 'Ticket', entityId: 't0', allow: ['user:s:bob'], deny: \
             [], connectorIds: []}) YIELD updated RETURN updated",
        );
    }
}

#[test]
fn a_promoted_copy_gives_every_reader_the_same_answers() {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a, b) = (Side::new(&a), Side::new(&b));
    a.configure("primary", &b);
    b.configure("standby", &a);
    let first = a.start();
    fill(&first);
    let second = b.start();
    let before = answers(&first);
    b.level();
    // The comparison is worth something: the reader sees some, and not all.
    let counted: Vec<_> = before
        .iter()
        .filter(|a| a.contains("RETURN count(t)"))
        .collect();
    assert!(
        counted[0].contains("60") && !counted[2].contains("60"),
        "{counted:?}"
    );
    assert!(counted[3].contains(FORBIDDEN), "{counted:?}");

    let (ok, text) = b.promote(&["--force"]);
    assert!(!ok && text.contains("in use"), "{text}");
    second.terminate();
    let (ok, text) = b.promote(&[]);
    assert!(!ok, "{text}");
    for part in [
        "THE OLD PRIMARY HAS TO BE OFF",
        "still answers",
        "nothing was changed",
        "s ago",
        "are lost",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert_eq!(b.marker()["role"], "standby");
    drop(first);
    let (ok, text) = b.promote(&[]);
    assert!(ok, "{text}");
    let at = |what: &str| text.find(what).unwrap_or_else(|| panic!("{what}: {text}"));
    // Said before it acts, with the position of each graph.
    assert!(at("tickets") < at("HAS TO BE OFF") && at("HAS TO BE OFF") < at("Promoted:"));
    let (ok, text) = b.promote(&[]);
    assert!(ok && text.contains("already"), "{text}");
    // Not a standby again, and not without a role.
    let (ok, text) = said(
        command_of(b.dir, "serve", &["--standby-config", "pair.toml"])
            .output()
            .unwrap(),
    );
    assert!(
        !ok && text.contains("Only `brainwire standby promote`"),
        "{text}"
    );

    b.configure("primary", &a);
    let second = b.start();
    let after = answers(&second);
    for (before, after) in before.iter().zip(&after) {
        assert_eq!(before, after);
    }
    assert_eq!(before.len(), after.len());
    let mut admin = Bolt::connect(&second, "admin", ADMIN);
    assert_eq!(
        admin.run("CREATE (:Ticket {entity_id: 'new', code: 1})"),
        "ok"
    );

    // The old primary comes back with its disk: it says why it does not start, and stays down.
    for _ in 0..2 {
        let serve = command_of(a.dir, "serve", &["--standby-config", "pair.toml"]).output();
        let (ok, text) = said(serve.unwrap());
        assert!(!ok && text.contains("was promoted (epoch 2"), "{text}");
    }
    let (ok, text) = said(command_of(a.dir, "serve", &[]).output().unwrap());
    assert!(!ok && text.contains("was replaced"), "{text}");
    // With an empty directory it is the standby.
    std::fs::rename(a.dir.join("data"), a.dir.join("data.old")).unwrap();
    a.configure("standby", &b);
    let first = a.start();
    a.level();
    assert_eq!(a.marker()["epoch"], 2);
    let answered = answers(&second);
    drop(second);
    first.terminate();
    let (ok, text) = a.promote(&[]);
    assert!(ok, "{text}");
    a.configure("primary", &b);
    assert_eq!(answers(&a.start()), answered);
}

#[test]
fn killed_at_any_moment_a_promotion_is_whole_and_the_next_one_finishes_it() {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a, b) = (Side::new(&a), Side::new(&b));
    a.configure("primary", &b);
    b.configure("standby", &a);
    let first = a.start();
    fill(&first);
    let mut admin = Bolt::connect(&first, "admin", ADMIN);
    for i in 0..8 {
        assert_eq!(admin.run(&format!("CREATE DATABASE g{i}")), "ok");
    }
    let second = b.start();
    // The first reader with permissions makes the key of the ids it is shown: a commit.
    let before = answers(&first);
    b.level();
    second.terminate();
    drop(first);
    let data = b.dir.join("data");
    let kept = b.dir.join("kept");
    std::fs::rename(&data, &kept).unwrap();
    let copy = || {
        let _ = std::fs::remove_dir_all(&data);
        let done = std::process::Command::new("cp")
            .arg("-R")
            .args([&kept, &data])
            .status();
        assert!(done.unwrap().success());
    };
    copy();
    let started = Instant::now();
    assert!(b.promote(&[]).0);
    let whole = started.elapsed();
    b.configure("primary", &a);
    let graphs = || {
        let entries = std::fs::read_dir(&data).unwrap();
        let dirs = entries
            .map(|e| e.unwrap().path())
            .filter(|p| p.join("CURRENT").exists());
        dirs.collect::<Vec<_>>()
    };
    let mut random = 7u64;
    let mut pause = |most: Duration| {
        random = random
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        std::thread::sleep(most.mul_f64((random >> 40) as f64 / (1 << 24) as f64));
    };
    let (mut followers, mut promoted, mut mixed) = (0, 0, 0);
    // At least 14 rounds, and more, up to a bound, until a stop was seen at each of the moments.
    let mut round = 0;
    while round < 14 || ((followers == 0 || promoted == 0 || mixed == 0) && round < 60) {
        round += 1;
        copy();
        let mut child = command_of(
            b.dir,
            "standby",
            &["promote", "--standby-config", "pair.toml"],
        );
        let mut child = child.stderr(std::process::Stdio::null()).spawn().unwrap();
        if round % 2 == 1 {
            pause(whole);
        } else {
            // Around the one write that matters.
            std::thread::sleep(whole.mul_f64(0.8));
            pause(whole.mul_f64(0.3));
        }
        let _ = child.kill();
        child.wait().unwrap();
        // Every graph follows, whatever the marker says: only a server that starts changes it.
        assert_eq!(graphs().len(), 10);
        for graph in graphs() {
            assert!(graph.join("standby.following").exists(), "{graph:?}");
        }
        match b.marker()["role"].as_str().unwrap() {
            "standby" => followers += 1,
            _ => promoted += 1,
        }
        let (ok, text) = b.promote(&[]);
        assert!(ok, "{text}");
        assert_eq!(b.marker()["epoch"], 2);
        // The server is killed while it opens the graphs, too.
        let left = || {
            let all = graphs();
            let left = all.iter().filter(|g| g.join("standby.following").exists());
            left.count()
        };
        for attempt in 0..3 {
            let mut child = command_of(b.dir, "serve", &["--standby-config", "pair.toml"]);
            let mut child = child.stderr(std::process::Stdio::null()).spawn().unwrap();
            if round % 2 == 0 && attempt == 0 {
                // As the first graph is opened: how long that takes depends on the machine.
                let deadline = Instant::now() + Duration::from_secs(60);
                while left() == 10 && child.try_wait().unwrap().is_none() {
                    assert!(Instant::now() < deadline, "no graph was opened");
                }
            } else {
                pause(Duration::from_millis(600));
            }
            let _ = child.kill();
            child.wait().unwrap();
            mixed += usize::from((1..10).contains(&left()));
        }
        let server = b.start();
        assert_eq!(answers(&server), before);
        assert!(graphs()
            .iter()
            .all(|g| !g.join("standby.following").exists()));
    }
    eprintln!("killed as a follower {followers}, as a promoted server {promoted}; with some graphs opened {mixed}");
    assert!(followers > 0, "no stop before the rename in {round} rounds");
    assert!(promoted > 0, "no stop after the rename in {round} rounds");
    assert!(
        mixed > 0,
        "no stop with only some graphs opened in {round} rounds"
    );
}

#[test]
fn undoing_a_promotion_that_the_old_primary_never_saw_needs_force_and_wins() {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a, b) = (Side::new(&a), Side::new(&b));
    a.configure("primary", &b);
    b.configure("standby", &a);
    let first = a.start();
    fill(&first);
    let second = b.start();
    b.level();
    second.terminate();
    drop(first);
    let (ok, text) = b.promote(&[]);
    assert!(ok, "{text}");
    b.configure("primary", &a);
    // B is off and A never met it: A says plainly that it changed nothing, and why --force.
    let (ok, text) = a.promote(&[]);
    assert!(
        ok && text.contains("nothing was changed") && text.contains("--force"),
        "{text}"
    );
    assert_eq!(a.marker()["epoch"], 1);
    let (ok, text) = a.promote(&["--force"]);
    assert!(ok && text.contains("Promoted"), "{text}");
    let epoch = a.marker()["epoch"].as_u64().unwrap();
    assert!(epoch > 1_000_000_000, "{epoch}");
    let server = a.start();
    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    assert_eq!(
        admin.run("CREATE (:Ticket {entity_id: 'kept', code: 1})"),
        "ok"
    );
    // B's machine returns: B is the one that is fenced, and A keeps what it took.
    let (ok, text) = said(
        command_of(b.dir, "serve", &["--standby-config", "pair.toml"])
            .output()
            .unwrap(),
    );
    assert!(!ok && text.contains("was replaced"), "{text}");
    assert_eq!(b.marker()["fenced"].as_u64(), Some(epoch));
    assert!(a.marker().get("fenced").is_none_or(|f| f.is_null()));
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(
        admin.run("CREATE (:Ticket {entity_id: 'later', code: 2})"),
        "ok"
    );
    let mut count = Bolt::connect(&server, "admin", ADMIN);
    let rows = count.run_with(
        "MATCH (t:Ticket {entity_id: 'kept'}) RETURN count(t)",
        map(&[]),
        "tickets",
    );
    assert!(format!("{rows:?}").contains('1'), "{rows:?}");
}

#[test]
fn no_command_opens_a_graph_of_a_standby_directory() {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    let (a, b) = (Side::new(&a), Side::new(&b));
    a.configure("primary", &b);
    b.configure("standby", &a);
    let first = a.start();
    fill(&first);
    let second = b.start();
    b.level();
    second.terminate();
    drop(first);
    let graph = b.dir.join("data/other");
    let graph = graph.to_str().unwrap();
    let (ok, text) = said(
        command_of(
            b.dir,
            "cypher",
            &[
                "--database",
                graph,
                "--query",
                "MATCH (t:Ticket) RETURN count(t)",
            ],
        )
        .output()
        .unwrap(),
    );
    assert!(!ok && text.contains("belongs to a standby"), "{text}");
    assert!(b.dir.join("data/other/standby.following").exists());
    // The definitions here are the primary's.
    #[cfg(feature = "virtual-duckdb-engine")]
    for args in [
        &["create", "v", "--mapping", "none.json"][..],
        &["drop", "v"],
    ] {
        let (ok, text) = said(command_of(b.dir, "vgraph", args).output().unwrap());
        assert!(!ok && text.contains("belongs to a standby"), "{text}");
    }
}
