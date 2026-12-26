//! The audit log of a running server (docs/audit-log.md), over Bolt.
use std::{
    io::{Read, Write},
    net::TcpStream,
    path::Path,
};

use serde_json::Value;

mod support;
use support::*;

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
