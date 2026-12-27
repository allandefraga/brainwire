//! A server of its own for a test, and a small Bolt client that shows every answer.
#![allow(dead_code)] // Each test file uses a part.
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

pub struct Server(Child, pub String);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub const ADMIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub const ADMIN_HASH: &str = "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb";
pub const READER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub const READER_HASH: &str = "a0fab1377f49a759b57f63318262ebe89fabfc990e8e93ceac2984561482b9d4";
pub const FORBIDDEN: &str = "Neo.ClientError.Security.Forbidden";

pub fn free_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

pub fn command(dir: &Path, extra: &[(&str, &str)]) -> Command {
    let mut c = command_of(dir, "serve", &[]);
    c.envs(extra.iter().copied()).stdout(Stdio::null());
    c
}

/// Any command with the configuration of that server.
pub fn command_of(dir: &Path, name: &str, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_brainwire"));
    c.current_dir(dir).arg(name).args(args);
    for (key, _) in std::env::vars().filter(|(k, _)| k.starts_with("BRAINWIRE_")) {
        c.env_remove(key);
    }
    c.env("BRAINWIRE_SERVER_DATA_DIR", dir.join("data"))
        .env("BRAINWIRE_SERVER_DEFAULT_DATABASE", "tickets")
        .env("BRAINWIRE_SERVER_AUTH_FILE", dir.join("policy.json"))
        // Never the default one: tests run at the same time, and a server may be up already.
        .env("BRAINWIRE_SERVER_LISTEN", free_address())
        .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
        .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB")
        .env("BRAINWIRE_MEMORY_QUERY", "16MiB")
        // A debug build on a busy machine: the time limit is not what these tests are about.
        .env("BRAINWIRE_SERVER_QUERY_TIMEOUT_MS", "300000");
    c
}

pub fn start(dir: &Path, extra: &[(&str, &str)]) -> Server {
    start_with(dir, extra, &[])
}

pub fn start_with(dir: &Path, extra: &[(&str, &str)], args: &[&str]) -> Server {
    // Another program or test can take a free port before the server does.
    (0..10)
        .find_map(|_| try_start(dir, extra, args))
        .expect("a free port")
}

/// None if an address was in use.
fn try_start(dir: &Path, extra: &[(&str, &str)], args: &[&str]) -> Option<Server> {
    let address = free_address();
    let child = command(dir, extra)
        .args(args)
        .env("BRAINWIRE_SERVER_LISTEN", &address)
        .stderr(std::fs::File::create(dir.join("server.log")).unwrap())
        .spawn()
        .unwrap();
    let mut server = Server(child, address);
    let deadline = Instant::now() + Duration::from_secs(120);
    while TcpStream::connect(&server.1).is_err() {
        if server.0.try_wait().unwrap().is_some() {
            let log = std::fs::read_to_string(dir.join("server.log")).unwrap();
            assert!(log.contains("Address already in use"), "{log}");
            return None;
        }
        assert!(Instant::now() < deadline, "server not ready");
        std::thread::sleep(Duration::from_millis(30));
    }
    Some(server)
}

impl Server {
    pub fn terminate(mut self) {
        // SAFETY: a signal to a child that was not waited for yet.
        unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) };
        assert!(self.0.wait().unwrap().success());
    }
}

pub fn map(pairs: &[(&str, &str)]) -> PackValue {
    let text = |(k, v): &(&str, &str)| (k.to_string(), PackValue::String(v.to_string()));
    PackValue::Map(pairs.iter().map(text).collect())
}

pub fn basic(principal: &str, token: &str) -> PackValue {
    map(&[
        ("scheme", "basic"),
        ("principal", principal),
        ("credentials", token),
    ])
}

pub struct Bolt(TcpStream);
impl Bolt {
    /// The answer to LOGON too: a refused one is what some tests want.
    pub fn login(address: &str, principal: &str, token: &str) -> (Self, PackValue) {
        Self::login_with(address, basic(principal, token))
    }

    pub fn login_with(address: &str, auth: PackValue) -> (Self, PackValue) {
        Self::login_after(&[], address, auth)
    }

    /// `first` goes before Bolt, as the header of a proxy does.
    pub fn login_after(first: &[u8], address: &str, auth: PackValue) -> (Self, PackValue) {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(first).unwrap();
        let timeout = Some(Duration::from_secs(60));
        stream.set_read_timeout(timeout).unwrap();
        let mut greeting = [0u8; 20];
        greeting[..4].copy_from_slice(&MAGIC);
        greeting[4..8].copy_from_slice(&[0, 0, 4, 5]);
        stream.write_all(&greeting).unwrap();
        stream.read_exact(&mut [0u8; 4]).unwrap();
        let mut bolt = Self(stream);
        let hello = bolt.ask(0x01, vec![PackValue::Map(vec![])]);
        if matches!(hello, PackValue::Struct { tag: 0x7f, .. }) {
            return (bolt, hello);
        }
        let answer = bolt.ask(0x6a, vec![auth]);
        (bolt, answer)
    }

    pub fn connect(server: &Server, principal: &str, token: &str) -> Self {
        let (bolt, answer) = Self::login(&server.1, principal, token);
        assert!(matches!(answer, PackValue::Struct { tag: 0x70, .. }));
        bolt
    }

    pub fn send(&mut self, tag: u8, fields: Vec<PackValue>) {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        self.0.write_all(&encode_message(&payload)).unwrap();
    }

    pub fn receive(&mut self) -> PackValue {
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

    pub fn ask(&mut self, tag: u8, fields: Vec<PackValue>) -> PackValue {
        self.send(tag, fields);
        self.receive()
    }

    /// RUN and PULL, then RESET after a failure: every answer, without the times in it.
    pub fn run_with(&mut self, query: &str, params: PackValue, db: &str) -> Vec<PackValue> {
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
    pub fn run(&mut self, query: &str) -> String {
        outcome(self.run_with(query, map(&[]), "").last().unwrap())
    }
}

pub fn query_text(query: &str) -> PackValue {
    PackValue::String(query.into())
}

pub fn outcome(answer: &PackValue) -> String {
    match answer {
        PackValue::Struct { tag: 0x70, .. } => "ok".into(),
        PackValue::Struct { tag: 0x7f, fields } => match fields[0].get("code") {
            Some(PackValue::String(code)) => code.clone(),
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

pub fn lines(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap();
    let parse = |line: &str| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}"));
    text.lines().map(parse).collect()
}

/// The lines of `path` once one of them is `wanted`.
pub fn wait_for(path: &Path, wanted: impl Fn(&Value) -> bool) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(120);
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
