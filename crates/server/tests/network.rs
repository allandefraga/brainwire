//! What the network may do to a running server, with logins on.
use std::{
    io::{Read, Write},
    net::TcpStream,
    path::Path,
    process::{Command, Output},
    time::{Duration, Instant},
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
    probe_with(&[], dir, address, mode)
}

fn probe_with(more: &[&str], dir: &Path, address: &str, mode: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_brainwire"))
        .args(["probe", "--address", address, "--mode", mode])
        .args(["--timeout-ms", "20000"])
        .args(more)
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

/// Works for minutes if nothing stops it, and then writes.
const LONG_WRITE: &str = "UNWIND range(1, 1000000) AS a UNWIND range(1, 5000) AS b \
    WITH a, b WHERE (a * b) % 7 = 3 WITH count(*) AS c \
    CREATE (:Ticket {entity_id: 'long', code: toString(c)})";

#[test]
fn a_shutdown_cancels_what_is_left_tells_its_client_and_exits_clean() {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let server = start(
        dir.path(),
        &[("BRAINWIRE_SERVER_SHUTDOWN_GRACE_MS", "1000")],
    );
    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    for query in [
        "CALL db.createLabel('Ticket')",
        "CREATE (:Ticket {entity_id: 'kept'})",
    ] {
        assert_eq!(admin.run(query), "ok", "{query}");
    }
    let open = |entity: &str| {
        let mut client = Bolt::connect(&server, "admin", ADMIN);
        assert_eq!(outcome(&client.ask(0x11, vec![map(&[])])), "ok");
        let create = format!("CREATE (:Ticket {{entity_id: '{entity}'}})");
        assert_eq!(client.run(&create), "ok");
        client
    };
    let (mut commits, mut waits) = (open("committed"), open("open"));
    let mut works = Bolt::connect(&server, "admin", ADMIN);
    works.send(0x10, vec![query_text(LONG_WRITE), map(&[]), map(&[])]);
    works.send(0x3f, vec![map(&[])]);
    std::thread::sleep(Duration::from_millis(300));

    let asked = Instant::now();
    let stopped = std::thread::spawn(move || server.terminate());
    std::thread::sleep(Duration::from_millis(300));
    // In the grace period an open transaction commits.
    assert_eq!(outcome(&commits.ask(0x12, vec![])), "ok");
    let unavailable = "Neo.TransientError.General.DatabaseUnavailable";
    assert_eq!(outcome(&works.receive()), unavailable);
    assert_eq!(outcome(&waits.receive()), unavailable);
    stopped.join().expect("exit code 0");
    assert!(
        asked.elapsed() < Duration::from_secs(20),
        "{:?}",
        asked.elapsed()
    );
    let log = std::fs::read_to_string(dir.path().join("server.log")).unwrap();
    assert!(
        log.contains("grace of 1000 ms is over with 2 session(s) open"),
        "{log}"
    );
    assert!(log.contains("drained; all sessions closed"), "{log}");

    let server = start(dir.path(), &[]);
    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    let query = "MATCH (t:Ticket) RETURN collect(t.entity_id) AS ids";
    let answers = admin.run_with(query, map(&[]), "");
    let mut kept = format!("{:?}", answers[1]);
    kept.retain(|c| c.is_ascii_alphabetic());
    assert!(
        kept.contains("kept") && kept.contains("committed"),
        "{kept}"
    );
    assert!(!kept.contains("open") && !kept.contains("long"), "{kept}");
}

fn scrape(metrics: &str) -> String {
    let mut scrape = TcpStream::connect(metrics).unwrap();
    scrape.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
    let mut text = String::new();
    scrape.read_to_string(&mut text).unwrap();
    text
}

fn ended(text: &str, reason: &str) -> u64 {
    let line = format!("connections_closed_total{{reason=\"{reason}\"}} ");
    let value = text.split(&line).nth(1).expect(reason);
    value.lines().next().unwrap().parse().unwrap()
}

#[test]
fn the_metrics_say_why_connections_ended_and_the_log_once_a_minute() {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let metrics = free_address();
    let server = start(
        dir.path(),
        &[
            ("BRAINWIRE_SERVER_METRICS_LISTEN", &metrics),
            ("BRAINWIRE_SERVER_IO_TIMEOUT_MS", "1000"),
        ],
    );
    for _ in 0..3 {
        // Not Bolt: the server closes. An open port check: the client does.
        let mut http = TcpStream::connect(&server.1).unwrap();
        http.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let _ = http.read(&mut [0; 1]);
        drop(TcpStream::connect(&server.1).unwrap());
    }
    let refused = Bolt::login(&server.1, "admin", READER).1;
    assert_eq!(outcome(&refused), "Neo.ClientError.Security.Unauthorized");
    let mut early = Bolt::connect(&server, "admin", ADMIN);
    early.send(0x01, vec![map(&[])]);
    early.receive();
    let mut idle = Bolt::connect(&server, "admin", ADMIN);
    assert_eq!(idle.run("RETURN 1"), "ok");

    let deadline = Instant::now() + Duration::from_secs(30);
    let text = loop {
        let text = scrape(&metrics);
        if ended(&text, "io_timeout") == 1 || Instant::now() > deadline {
            break text;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    for (reason, count) in [
        ("handshake_failed", 3),
        ("login_failed", 1),
        ("protocol", 1),
        ("io_timeout", 1),
        ("error", 0),
    ] {
        assert_eq!(ended(&text, reason), count, "{reason}: {text}");
    }
    // The start looks whether the port is open too.
    assert!(ended(&text, "client") >= 3, "{text}");
    assert!(text.contains("brainwire_connections_open 0"), "{text}");
    let log = std::fs::read_to_string(dir.path().join("server.log")).unwrap();
    let lines = |what: &str| log.lines().filter(|line| line.contains(what)).count();
    assert_eq!(
        lines("closed a connection from 127.0.0.1: it did not speak Bolt"),
        1,
        "{log}"
    );
    assert_eq!(lines("closed a connection"), 4, "{log}");
}

/// The PROXY protocol v2 header for a client at `203.0.113.<host>`.
fn header(host: u8) -> Vec<u8> {
    let mut header = b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c".to_vec();
    header.extend([203, 0, 113, host, 10, 0, 0, 3, 0xC8, 0x18, 0x1E, 0x07]);
    header
}

/// True if the server closes without an answer.
fn closed(address: &str, first: &[u8]) -> bool {
    let mut stream = TcpStream::connect(address).unwrap();
    let wait = Some(Duration::from_secs(60));
    stream.set_read_timeout(wait).unwrap();
    let bolt = [&[0x60, 0x60, 0xB0, 0x17, 0, 0, 4, 5][..], &[0; 12]].concat();
    let _ = stream.write_all(&[first, &bolt].concat());
    match stream.read(&mut [0; 1]) {
        Ok(read) => read == 0,
        Err(error) => error.kind() == std::io::ErrorKind::ConnectionReset,
    }
}

#[test]
fn a_trusted_proxy_names_the_client_for_the_audit_log_and_the_limit_of_an_address() {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let metrics = free_address();
    let log = dir.path().join("audit.log");
    let server = start(
        dir.path(),
        &[
            ("BRAINWIRE_SERVER_PROXY_PROTOCOL_FROM", "127.0.0.1"),
            ("BRAINWIRE_SERVER_MAX_CONNECTIONS_PER_PEER", "2"),
            ("BRAINWIRE_SERVER_MAX_CONNECTIONS", "3"),
            ("BRAINWIRE_SERVER_METRICS_LISTEN", &metrics),
            ("BRAINWIRE_AUDIT_FILE", log.to_str().unwrap()),
        ],
    );
    let login = |host: u8, token: &str| {
        let (bolt, answer) = Bolt::login_after(&header(host), &server.1, basic("admin", token));
        (bolt, outcome(&answer))
    };
    let full = "Neo.TransientError.Request.NoThreadsAvailable";
    assert_eq!(login(8, READER).1, "Neo.ClientError.Security.Unauthorized");
    let mut members = vec![login(9, ADMIN), login(9, ADMIN)];
    assert_eq!(login(9, ADMIN).1, full, "a third one of the same address");
    // A header is required and never guessed.
    assert!(closed(&server.1, b""));
    assert!(closed(
        &server.1,
        b"PROXY TCP4 203.0.113.9 10.0.0.3 51224 7687\r\n"
    ));
    members.push(login(10, ADMIN));
    for (member, answer) in &mut members {
        assert_eq!(
            (answer.as_str(), member.run("RETURN 1").as_str()),
            ("ok", "ok")
        );
    }
    // Full: a probe that says it is no client of the proxy passes, a client does not.
    assert_eq!(login(11, ADMIN).1, full);
    for mode in ["handshake", "live", "ready"] {
        let output = probe_with(&["--proxy-protocol"], dir.path(), &server.1, mode);
        assert!(output.status.success(), "{mode}: {output:?}");
    }
    assert!(!probe(dir.path(), &server.1, "handshake").status.success());
    // Nor can clients that come later push such a probe out before it said hello.
    let mut early = TcpStream::connect(&server.1).unwrap();
    let bolt = [&[0x60, 0x60, 0xB0, 0x17, 0, 0, 4, 5][..], &[0; 12]].concat();
    early
        .write_all(&[&brainwire_bolt::proxy::LOCAL_HEADER[..], &bolt].concat())
        .unwrap();
    early.read_exact(&mut [0; 4]).unwrap();
    let silent: Vec<_> = (0..12)
        .map(|_| TcpStream::connect(&server.1).unwrap())
        .collect();
    let later = probe_with(&["--proxy-protocol"], dir.path(), &server.1, "handshake");
    assert!(later.status.success(), "{later:?}");
    let hello = brainwire_bolt::packstream::PackValue::Struct {
        tag: 0x01,
        fields: vec![map(&[("user_agent", "brainwire-probe/0")])],
    };
    let mut body = Vec::new();
    brainwire_bolt::packstream::pack(&hello, &mut body);
    early
        .write_all(&brainwire_bolt::chunk::encode_message(&body))
        .unwrap();
    let mut answer = [0; 4];
    early.read_exact(&mut answer).unwrap();
    assert_eq!(answer[3], 0x70);
    drop((early, silent));

    let text = scrape(&metrics);
    assert_eq!(
        (ended(&text, "peer_limit"), ended(&text, "proxy_header")),
        (1, 2)
    );
    drop(members);
    server.terminate();
    let log = std::fs::read_to_string(&log).unwrap();
    let from = |client: &str| {
        log.matches(&format!("\"client\":\"{client}:51224\""))
            .count()
    };
    assert!(
        from("203.0.113.8") == 1 && from("203.0.113.9") >= 2,
        "{log}"
    );
    assert!(from("203.0.113.10") >= 1, "{log}");
}

#[test]
fn a_header_from_anybody_else_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let trusted = ("BRAINWIRE_SERVER_PROXY_PROTOCOL_FROM", "192.0.2.0/24");
    let server = start(dir.path(), &[trusted]);
    assert!(closed(&server.1, &header(9)));
    assert_eq!(Bolt::connect(&server, "admin", ADMIN).run("RETURN 1"), "ok");
}
