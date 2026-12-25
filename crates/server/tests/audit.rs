//! The audit log of a running server (docs/audit-log.md), over Bolt.
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use brainwire_bolt::{
    chunk::encode_message,
    handshake::MAGIC,
    packstream::{pack, unpack, PackValue},
};
use serde_json::Value;

struct Server(Child, String);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const ADMIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const ADMIN_HASH: &str = "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb";
const READER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const READER_HASH: &str = "a0fab1377f49a759b57f63318262ebe89fabfc990e8e93ceac2984561482b9d4";
const FORBIDDEN: &str = "Neo.ClientError.Security.Forbidden";

fn policy(dir: &Path, reader_grants: &str) {
    let text = format!(
        r#"{{"principals":[
          {{"id":"admin","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"write"}},"instance_admin":true}},
          {{"id":"alice","token_sha256":"{READER_HASH}","graphs":{reader_grants},"instance_admin":false,
            "node_visibility":{{"principals":["user:s:alice"]}}}}]}}"#
    );
    // Never half a policy for the server that watches it.
    std::fs::write(dir.join("next.json"), text).unwrap();
    std::fs::rename(dir.join("next.json"), dir.join("policy.json")).unwrap();
}

fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn command(dir: &Path, extra: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_brainwire"));
    c.current_dir(dir).arg("serve");
    for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("BRAINWIRE_")) {
        c.env_remove(key);
    }
    c.env("BRAINWIRE_SERVER_DATA_DIR", dir.join("data"))
        .env("BRAINWIRE_SERVER_DEFAULT_DATABASE", "tickets")
        .env("BRAINWIRE_SERVER_AUTH_FILE", dir.join("policy.json"))
        .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
        .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB")
        .env("BRAINWIRE_MEMORY_QUERY", "16MiB")
        // A debug build on a busy machine: the time limit is not what these tests are about.
        .env("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS", "300000")
        .envs(extra.iter().copied())
        .stdout(Stdio::null());
    c
}

fn start(dir: &Path, extra: &[(&str, &str)]) -> Server {
    let address = free_address();
    let child = command(dir, extra)
        .env("BRAINWIRE_SERVER_LISTEN", &address)
        .stderr(std::fs::File::create(dir.join("server.log")).unwrap())
        .spawn()
        .unwrap();
    let mut server = Server(child, address);
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(&server.1).is_err() {
        assert!(server.0.try_wait().unwrap().is_none(), "server exited");
        assert!(Instant::now() < deadline, "server not ready");
        std::thread::sleep(Duration::from_millis(30));
    }
    server
}

impl Server {
    fn terminate(mut self) {
        // SAFETY: a signal to a child that was not waited for yet.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
        assert!(self.0.wait().unwrap().success());
    }
}

fn map(pairs: &[(&str, &str)]) -> PackValue {
    let text = |(k, v): &(&str, &str)| (k.to_string(), PackValue::String(v.to_string()));
    PackValue::Map(pairs.iter().map(text).collect())
}

struct Bolt(TcpStream);
impl Bolt {
    /// The answer to LOGON too: a refused one is what some tests want.
    fn login(address: &str, principal: &str, token: &str) -> (Self, PackValue) {
        let mut stream = TcpStream::connect(address).unwrap();
        let timeout = Some(Duration::from_secs(60));
        stream.set_read_timeout(timeout).unwrap();
        let mut greeting = [0u8; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        stream.write_all(&greeting).unwrap();
        stream.read_exact(&mut [0u8; 4]).unwrap();
        let mut bolt = Self(stream);
        bolt.ask(0x01, vec![PackValue::Map(vec![])]);
        let auth = map(&[
            ("scheme", "basic"),
            ("principal", principal),
            ("credentials", token),
        ]);
        let answer = bolt.ask(0x6a, vec![auth]);
        (bolt, answer)
    }

    fn connect(server: &Server, principal: &str, token: &str) -> Self {
        let (bolt, answer) = Self::login(&server.1, principal, token);
        assert!(matches!(answer, PackValue::Struct { tag: 0x70, .. }));
        bolt
    }

    fn send(&mut self, tag: u8, fields: Vec<PackValue>) {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        self.0.write_all(&encode_message(&payload)).unwrap();
    }

    fn receive(&mut self) -> PackValue {
        let mut body = Vec::new();
        loop {
            let mut size = [0u8; 2];
            self.0.read_exact(&mut size).unwrap();
            let size = usize::from(u16::from_be_bytes(size));
            if size == 0 && !body.is_empty() {
                return unpack(&mut body.as_slice()).unwrap();
            }
            let start = body.len();
            body.resize(start + size, 0);
            self.0.read_exact(&mut body[start..]).unwrap();
        }
    }

    fn ask(&mut self, tag: u8, fields: Vec<PackValue>) -> PackValue {
        self.send(tag, fields);
        self.receive()
    }

    /// RUN and PULL, then RESET after a failure: every answer, without the times in it.
    fn run_with(&mut self, query: &str, params: PackValue, db: &str) -> Vec<PackValue> {
        let extra = if db.is_empty() {
            map(&[])
        } else {
            map(&[("db", db)])
        };
        let mut answers = vec![self.ask(0x10, vec![query_text(query), params, extra])];
        if matches!(answers[0], PackValue::Struct { tag: 0x70, .. }) {
            self.send(0x3f, vec![map(&[])]);
            loop {
                answers.push(self.receive());
                if !matches!(answers.last(), Some(PackValue::Struct { tag: 0x71, .. })) {
                    break;
                }
            }
        }
        if matches!(answers.last(), Some(PackValue::Struct { tag: 0x7f, .. })) {
            self.ask(0x0f, vec![]);
        }
        for answer in &mut answers {
            if let PackValue::Struct { fields, .. } = answer {
                if let Some(PackValue::Map(entries)) = fields.first_mut() {
                    entries.retain(|(name, _)| name != "t_first" && name != "t_last");
                }
            }
        }
        answers
    }

    /// The code of the failure, or `ok`.
    fn run(&mut self, query: &str) -> String {
        outcome(self.run_with(query, map(&[]), "").last().unwrap())
    }
}

fn query_text(query: &str) -> PackValue {
    PackValue::String(query.into())
}

fn outcome(answer: &PackValue) -> String {
    match answer {
        PackValue::Struct { tag: 0x70, .. } => "ok".into(),
        PackValue::Struct { tag: 0x7f, fields } => match fields[0].get("code") {
            Some(PackValue::String(code)) => code.clone(),
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

fn lines(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap();
    let parse = |line: &str| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}"));
    text.lines().map(parse).collect()
}

/// The lines of `path` once one of them is `wanted`.
fn wait_for(path: &Path, wanted: impl Fn(&Value) -> bool) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if path.exists() {
            let lines = lines(path);
            if lines.iter().any(&wanted) {
                return lines;
            }
        }
        assert!(Instant::now() < deadline, "no such line in {path:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn who_did_what_and_when_it_was_refused() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("audit.log");
    policy(dir.path(), r#"{"tickets":"read"}"#);
    let metrics = free_address();
    let server = start(
        dir.path(),
        &[
            ("BRAINWIRE_AUDIT_FILE", log.to_str().unwrap()),
            ("BRAINWIRE_AUDIT_SLOW_MS", "100"),
            ("BRAINWIRE_SERVER_METRICS_LISTEN", &metrics),
        ],
    );

    // Refused logins: the name only when it is one of ours.
    for (name, token) in [("alice", ADMIN), ("mallory", READER), (READER, "x")] {
        let (_, answer) = Bolt::login(&server.1, name, token);
        assert_eq!(outcome(&answer), "Neo.ClientError.Security.Unauthorized");
    }

    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    for query in [
        "CALL db.createLabel('Ticket')",
        "CREATE INDEX FOR (t:Ticket) ON (t.code)",
        "CREATE (:Ticket {entity_id: 't1', code: 'literal-secret'})",
        "CALL db.setNodeAcl({label: 'Ticket', entityId: 't1', allow: ['user:s:alice'], deny: [], connectorIds: []}) YIELD updated RETURN updated",
        "MATCH (t:Ticket) RETURN count(t)",
        "CREATE DATABASE 2024-archive",
        "DROP DATABASE 2024-archive",
    ] {
        assert_eq!(admin.run(query), "ok", "{query}");
    }
    let parameter = map(&[("code", "parameter-secret")]);
    let query = "MATCH (t:Ticket {entity_id: 't1'}) SET t.code = $code";
    let answer = admin.run_with(query, parameter, "tickets");
    assert_eq!(outcome(answer.last().unwrap()), "ok");
    // A transaction that is committed, one that is not, and a result nobody read to its end.
    for end in [0x12, 0x13] {
        admin.ask(0x11, vec![map(&[])]);
        let run = vec![
            query_text("CREATE (:Ticket {code: 'x'})"),
            map(&[]),
            map(&[]),
        ];
        assert_eq!(outcome(&admin.ask(0x10, run)), "ok");
        assert_eq!(outcome(&admin.ask(0x3f, vec![map(&[])])), "ok");
        assert_eq!(outcome(&admin.ask(end, vec![])), "ok");
    }
    let run = vec![query_text("CREATE (t:Ticket) RETURN t"), map(&[]), map(&[])];
    assert_eq!(outcome(&admin.ask(0x10, run)), "ok");
    assert_eq!(outcome(&admin.ask(0x0f, vec![])), "ok");
    let slow = "UNWIND range(1, 1500) AS a UNWIND range(1, 1500) AS b RETURN sum(a * b) AS n";
    assert_eq!(admin.run(slow), "ok");
    assert_eq!(
        admin.run("RETURN 'not closed"),
        "Neo.ClientError.Statement.SyntaxError"
    );

    let mut alice = Bolt::connect(&server, "alice", READER);
    assert_eq!(alice.run("MATCH (t:Ticket) RETURN t.code"), "ok");
    assert_eq!(
        alice.run("CREATE (:Ticket {code: 'denied-secret'})"),
        FORBIDDEN
    );
    let other = alice.run_with("RETURN 1", map(&[]), "elsewhere");
    assert_eq!(outcome(&other[0]), FORBIDDEN);
    let begin = alice.ask(0x11, vec![map(&[("db", "elsewhere")])]);
    assert_eq!(outcome(&begin), FORBIDDEN);
    alice.ask(0x0f, vec![]);

    // A broken policy is refused, the next one reloaded, and alice loses her login.
    std::fs::write(dir.path().join("policy.json"), "{").unwrap();
    wait_for(&log, |l| {
        l["event"] == "policy" && l["outcome"] == "refused"
    });
    policy(dir.path(), r#"{"other":"read"}"#);
    wait_for(&log, |l| {
        l["event"] == "policy" && l["outcome"] == "reloaded"
    });
    let expired = "Neo.ClientError.Security.AuthorizationExpired";
    let ask = vec![query_text("RETURN 1"), map(&[]), map(&[])];
    assert_eq!(outcome(&alice.ask(0x10, ask)), expired);

    let mut scrape = TcpStream::connect(&metrics).unwrap();
    scrape.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    let mut answer = String::new();
    scrape.read_to_string(&mut answer).unwrap();
    assert!(answer.contains("\nbrainwire_audit_lines_lost_total{reason=\"queue\"} 0"));
    assert!(answer.contains("\nbrainwire_audit_lines_lost_total{reason=\"disk\"} 0"));
    let written = answer
        .lines()
        .find_map(|l| l.strip_prefix("brainwire_audit_lines_total "));
    assert!(written.unwrap().parse::<u64>().unwrap() > 15);
    // A client that goes away in the middle of a result.
    let run = vec![query_text("CREATE (t:Ticket) RETURN t"), map(&[]), map(&[])];
    assert_eq!(outcome(&admin.ask(0x10, run)), "ok");
    drop((admin, alice));
    server.terminate();

    let raw = std::fs::read_to_string(&log).unwrap();
    for secret in [
        ADMIN,
        READER,
        ADMIN_HASH,
        READER_HASH,
        "secret",
        "mallory",
        "not closed",
    ] {
        assert!(!raw.contains(secret), "{secret}");
    }
    let of = |line: &Value, names: &[&str]| -> Vec<String> {
        let text = |name: &&str| match &line[*name] {
            Value::String(text) => text.clone(),
            Value::Null => "-".into(),
            other => other.to_string(),
        };
        names.iter().map(text).collect()
    };
    let lines = lines(&log);
    let told: Vec<_> = lines
        .iter()
        .map(|l| {
            of(
                l,
                &[
                    "event", "login", "outcome", "graph", "kind", "reason", "shape",
                ],
            )
            .join(" | ")
        })
        .collect();
    let ok = |kind: &str, shape: &str| {
        format!("statement | admin | ok | tickets | {kind} | - | {shape}")
    };
    let unauthorized = "Neo.ClientError.Security.Unauthorized";
    let expected = [
        "server | - | started | - | - | - | -".to_owned(),
        format!("login | alice | {unauthorized} | - | - | wrong token | -"),
        format!("login | - | {unauthorized} | - | - | unknown login | -"),
        format!("login | - | {unauthorized} | - | - | unknown login | -"),
        "login | admin | ok | - | - | - | -".into(),
        ok("schema", "CALL db.createLabel (?)"),
        ok("schema", "CREATE INDEX FOR (t:Ticket) ON (t.code)"),
        ok("write", "CREATE (:Ticket {entity_id:?, code:?})"),
        ok("acl", "CALL db.setNodeAcl ({label:?, entityId:?, allow:[?], deny:[], connectorIds:[]}) YIELD updated RETURN updated"),
        ok("database", "CREATE DATABASE 2024-archive"),
        ok("database", "DROP DATABASE 2024-archive"),
        ok("write", "MATCH (t:Ticket {entity_id:?}) SET t.code = $code"),
        ok("write", "CREATE (:Ticket {code:?})"),
        "commit | admin | ok | tickets | - | - | -".into(),
        ok("write", "CREATE (:Ticket {code:?})"),
        "rollback | admin | ok | tickets | - | - | -".into(),
        "statement | admin | abandoned | tickets | write | - | CREATE (t:Ticket) RETURN t".into(),
        ok("read", "UNWIND range (?) AS a UNWIND range (?) AS b RETURN sum (a * b) AS n"),
        "statement | admin | Neo.ClientError.Statement.SyntaxError | tickets | unknown | - | -".into(),
        "login | alice | ok | - | - | - | -".into(),
        format!("statement | alice | {FORBIDDEN} | tickets | write | - | CREATE (:Ticket {{code:?}})"),
        format!("statement | alice | {FORBIDDEN} | elsewhere | read | - | RETURN ?"),
        format!("access | alice | {FORBIDDEN} | elsewhere | - | - | -"),
        "policy | - | refused | - | - | - | -".into(),
        "policy | - | reloaded | - | - | - | -".into(),
        format!("login | alice | {expired} | - | - | - | -"),
        "statement | admin | abandoned | tickets | write | - | CREATE (t:Ticket) RETURN t".into(),
        "server | - | stopped | - | - | - | -".into(),
    ];
    for (at, (told, expected)) in told.iter().zip(&expected).enumerate() {
        assert_eq!(told, expected, "line {at}");
    }
    assert_eq!(told.len(), expected.len());

    // The lines of one transaction carry its number, and those of a connection theirs.
    let ids = |at: usize| of(&lines[at], &["connection", "tx"]);
    assert_eq!(ids(12), ids(13));
    assert_ne!(ids(13), ids(15));
    assert_eq!(ids(4)[0], ids(15)[0]);
    assert_ne!(ids(4)[0], ids(19)[0]);
    let slow = &lines[17];
    assert_eq!((&slow["slow"], &slow["rows"]), (&true.into(), &1.into()));
    assert!(slow["ms"].as_f64().unwrap() >= 100.0);
    assert!(lines[4]["client"]
        .as_str()
        .unwrap()
        .starts_with("127.0.0.1:"));
}

/// Every answer to a reader with permissions, with the log at its most and without it.
#[test]
fn the_log_changes_no_answer() {
    let dir = tempfile::tempdir().unwrap();
    policy(dir.path(), r#"{"tickets":"read"}"#);
    let log = dir.path().join("audit.log");
    let server = start(dir.path(), &[]);
    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    // More than one page of what alice may see, and more that she may not.
    let seen: Vec<_> = (1..=1200)
        .map(|i| {
            format!("{{label: 'Ticket', entityId: 't{i}', allow: ['user:s:alice'], deny: [], connectorIds: []}}")
        })
        .collect();
    for query in [
        "CALL db.createLabel('Ticket')",
        "UNWIND range(1, 2500) AS i CREATE (:Ticket {entity_id: 't' + toString(i), i: i})",
    ] {
        assert_eq!(admin.run(query), "ok");
    }
    for some in seen.chunks(100) {
        let some = some.join(", ");
        let query = format!("CALL db.setNodeAcls([{some}]) YIELD updated RETURN updated");
        assert_eq!(admin.run(&query), "ok");
    }
    drop(admin);
    server.terminate();
    let ask = |extra: &[(&str, &str)]| {
        let server = start(dir.path(), extra);
        let mut alice = Bolt::connect(&server, "alice", READER);
        let mut answers = vec![];
        for query in [
            "MATCH (t:Ticket) RETURN t, id(t), elementId(t)",
            "MATCH (t:Ticket) RETURN count(t)",
            "UNWIND range(1, 2500) AS i RETURN i",
            "UNWIND range(1, 1500000) AS i RETURN collect(i)",
            "CREATE (:Ticket)",
            "MATCH (t:Ticket) RETURN t.i / 0",
            "CALL db.memory()",
            "CALL db.checkpoint('x')",
            "CALL db.storage()",
            "CREATE DATABASE x",
            "SHOW DATABASES",
            "CALL db.labels()",
            "nonsense 'open",
            "RETURN $missing",
        ] {
            answers.push(alice.run_with(query, map(&[]), ""));
        }
        answers.push(alice.run_with("RETURN 1", map(&[]), "nowhere"));
        drop(alice);
        server.terminate();
        answers
    };
    let without = ask(&[]);
    assert_eq!(without[0].len(), 1 + 1200 + 1);
    assert_eq!(
        outcome(&without[3][0]),
        "Neo.ClientError.Statement.MemoryLimitExceeded"
    );
    assert!(!log.exists());
    let with = ask(&[
        ("BRAINWIRE_AUDIT_FILE", log.to_str().unwrap()),
        ("BRAINWIRE_AUDIT_LEVEL", "all"),
        ("BRAINWIRE_AUDIT_SLOW_MS", "1"),
        ("BRAINWIRE_AUDIT_STATEMENT_TEXT", "true"),
    ]);
    assert_eq!(without, with);
    let statements = lines(&log);
    let statements = statements.iter().filter(|l| l["event"] == "statement");
    assert_eq!(statements.count(), with.len());
}

#[test]
fn a_log_that_cannot_be_written_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    policy(dir.path(), r#"{"tickets":"read"}"#);
    let output = command(dir.path(), &[("BRAINWIRE_AUDIT_FILE", "missing/audit.log")])
        .env("BRAINWIRE_SERVER_LISTEN", "127.0.0.1:0")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("cannot write audit.file missing/audit.log"),
        "{error}"
    );
}
