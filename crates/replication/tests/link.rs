//! Who gets through to the other side of the standby link, and what a hostile or broken peer
//! costs.
use brainwire_replication::link::{Connection, LinkError, LinkSettings, FRAME_DEADLINE, MAX_FRAME};
use brainwire_replication::network::{TlsFiles, TransportError};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

mod certs;
use certs::{certificates, files};

const TOKEN: &str = "0123456789abcdef0123456789abcdef";
const LIMIT: usize = 64 << 20;

fn token(dir: &Path, name: &str, text: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

fn settings(dir: &Path, peer: &str, tls: Option<&TlsFiles>, epoch: u64) -> LinkSettings {
    let token = token(dir, "token", TOKEN);
    LinkSettings::load("one".into(), peer, &token, tls, epoch).unwrap()
}

/// A server that says back what it hears, and what it turned away.
struct Echo {
    address: String,
    handled: Arc<AtomicUsize>,
    rejected: Arc<Mutex<Vec<LinkError>>>,
    task: JoinHandle<Result<(), TransportError>>,
}

impl Drop for Echo {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn echo(dir: &Path, tls: Option<&TlsFiles>) -> Echo {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let settings = Arc::new(settings(dir, "127.0.0.1:1", tls, 1));
    let (handled, rejected) = (
        Arc::<AtomicUsize>::default(),
        Arc::<Mutex<Vec<_>>>::default(),
    );
    let (count, list) = (handled.clone(), rejected.clone());
    let handle = move |mut connection: Connection| {
        count.fetch_add(1, Ordering::Relaxed);
        async move {
            while let Ok(text) = connection.hear::<String>(LIMIT).await {
                if connection.say(&text).await.is_err() {
                    return;
                }
            }
        }
    };
    let task = tokio::spawn(settings.serve(listener, "9.9.9", handle, move |error| {
        list.lock().unwrap().push(error);
    }));
    Echo {
        address,
        handled,
        rejected,
        task,
    }
}

impl Echo {
    async fn works(&self, dir: &Path, tls: Option<&TlsFiles>) {
        let client = settings(dir, &self.address, tls, 1);
        let mut connection = client.call("9.9.9").await.unwrap();
        assert_eq!(connection.release, "9.9.9");
        // Larger than a frame, and not a multiple of it.
        for text in ["short".to_owned(), "x".repeat(3 * MAX_FRAME + 17)] {
            connection.say(&text).await.unwrap();
            assert!(connection.hear::<String>(LIMIT).await.unwrap() == text);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_trusted_named_and_valid_certificate_with_the_token_gets_in() {
    let (dir, other) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (dir, other) = (dir.path(), other.path());
    certificates(dir);
    certificates(other);
    let leaf = files(dir, "leaf");
    let server = echo(dir, Some(&leaf)).await;
    server.works(dir, Some(&leaf)).await;
    assert_eq!(server.handled.load(Ordering::Relaxed), 1);

    let foreign = TlsFiles {
        ca: leaf.ca.clone(),
        ..files(other, "leaf")
    };
    let bad = [
        ("another machine's", files(dir, "wrong")),
        ("expired", files(dir, "expired")),
        ("another authority's", foreign),
    ];
    for (what, tls) in &bad {
        // As the caller.
        let client = settings(dir, &server.address, Some(tls), 1);
        assert!(client.call("9.9.9").await.is_err(), "{what}");
        // As the server that a good caller reaches: it gets no token.
        let fake = echo(dir, Some(tls)).await;
        let client = settings(dir, &fake.address, Some(&leaf), 1);
        let refused = client.call("9.9.9").await;
        assert!(
            matches!(refused, Err(LinkError::Transport(TransportError::Tls))),
            "{what}"
        );
        assert_eq!(fake.handled.load(Ordering::Relaxed), 0, "{what}");
    }
    // Right certificate, wrong token or cluster.
    let secret = "f".repeat(40);
    let path = token(dir, "bad", &secret);
    for (cluster, path) in [("one", &path), ("two", &token(dir, "token", TOKEN))] {
        let client =
            LinkSettings::load(cluster.into(), &server.address, path, Some(&leaf), 1).unwrap();
        let error = client.call("9.9.9").await.err().unwrap();
        assert!(matches!(error, LinkError::Refused(_)), "{error}");
        for text in [error.to_string(), format!("{client:?} {error:?}")] {
            assert!(!text.contains(&secret) && !text.contains(TOKEN), "{text}");
        }
    }
    // No TLS at all.
    let plain = settings(dir, &server.address, None, 1);
    assert!(plain.call("9.9.9").await.is_err());
    let far = LinkSettings::load("one".into(), "db.example:1", &path, None, 1);
    assert!(matches!(far, Err(TransportError::Configuration(_))));

    assert_eq!(server.handled.load(Ordering::Relaxed), 1);
    let rejected = format!("{:?}", server.rejected.lock().unwrap());
    assert!(!rejected.contains(&secret) && !rejected.contains(TOKEN));
    server.works(dir, Some(&leaf)).await;
}

/// A server that sends `bytes` to whoever calls, and then nothing.
async fn sends(bytes: Vec<u8>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(&bytes).await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    address
}

fn frame(protocol: u16, kind: u8, epoch: u64, length: u32) -> Vec<u8> {
    let mut bytes = length.to_be_bytes().to_vec();
    bytes.extend(protocol.to_be_bytes());
    bytes.extend([kind, 0]);
    bytes.extend(epoch.to_be_bytes());
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_version_or_epoch_is_told_apart_on_both_sides() {
    let dir = TempDir::new().unwrap();
    let dir = dir.path();
    let server = echo(dir, None).await;
    let error = settings(dir, &server.address, None, 2).call("9.9.9").await;
    let error = error.err().unwrap();
    assert_eq!(error, LinkError::Epoch { theirs: 1, ours: 2 });
    let mut stream = TcpStream::connect(&server.address).await.unwrap();
    stream.write_all(&frame(7, 1, 1, 0)).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let words = String::from_utf8_lossy(&answer);
    assert!(words.contains("version 7") && words.contains("same release"));
    assert_eq!(answer[4..6], 1u16.to_be_bytes());
    assert_eq!(server.handled.load(Ordering::Relaxed), 0);

    let newer = settings(dir, &sends(frame(7, 2, 1, 0)).await, None, 1);
    let error = newer.call("9.9.9").await.err().unwrap();
    assert_eq!(error, LinkError::Version(7));
    // A frame that announces more than it may.
    let huge = settings(dir, &sends(frame(1, 2, 1, u32::MAX)).await, None, 1);
    let error = huge.call("9.9.9").await.err().unwrap();
    assert_eq!(error, LinkError::Transport(TransportError::TooLarge));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn garbage_silence_slowness_and_floods_cost_a_fixed_amount() {
    let dir = TempDir::new().unwrap();
    let dir = dir.path();
    let server = echo(dir, None).await;
    let mut open = Vec::new();
    // Garbage; a header that announces a gigabyte; a hello that ends halfway.
    let mut halfway = frame(1, 1, 1, 100);
    halfway.extend(b"{\"cluster");
    let garbage = (0..4096u32).map(|i| ((i * 7919) >> 3) as u8).collect();
    for bytes in [garbage, frame(1, 1, 1, 1 << 30), halfway] {
        let mut stream = TcpStream::connect(&server.address).await.unwrap();
        stream.write_all(&bytes).await.unwrap();
        open.push(stream);
    }
    // One byte at a time, slower than the time for a hello.
    let mut slow = TcpStream::connect(&server.address).await.unwrap();
    let slow = tokio::spawn(async move {
        let started = Instant::now();
        for byte in frame(1, 1, 1, 100).into_iter().cycle() {
            if slow.write_all(&[byte]).await.is_err() {
                return started.elapsed();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        unreachable!()
    });
    server.works(dir, None).await;
    // More silent connections than there are places.
    for _ in 0..200 {
        open.push(TcpStream::connect(&server.address).await.unwrap());
    }
    // They hold their places for one hello, and no longer.
    let started = Instant::now();
    while settings(dir, &server.address, None, 1)
        .call("9.9.9")
        .await
        .is_err()
    {
        assert!(started.elapsed() < Duration::from_secs(8));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(slow.await.unwrap() < Duration::from_secs(8));
    // Peers that did prove who they are have a limit too.
    let client = settings(dir, &server.address, None, 1);
    let mut proven = Vec::new();
    for _ in 0..16 {
        proven.push(client.call("9.9.9").await.unwrap());
        proven.last_mut().unwrap().say(&"x").await.unwrap();
    }
    let mut one_more = client.call("9.9.9").await.unwrap();
    let _ = one_more.say(&"x").await;
    assert!(one_more.hear::<String>(LIMIT).await.is_err());
    // A message above the limit is refused on arrival, not collected.
    let last = proven.last_mut().unwrap();
    last.hear::<String>(LIMIT).await.unwrap();
    last.say(&"x".repeat(4 * MAX_FRAME)).await.unwrap();
    let error = last.hear::<String>(2 * MAX_FRAME).await.err().unwrap();
    assert_eq!(error, LinkError::Transport(TransportError::TooLarge));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_hangs_is_given_up_and_one_that_works_is_not() {
    let dir = TempDir::new().unwrap();
    let dir = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = Arc::new(settings(dir, "127.0.0.1:1", None, 1));
    let long = FRAME_DEADLINE + Duration::from_secs(3);
    let handle = move |mut connection: Connection| async move {
        if connection.hear::<bool>(LIMIT).await.unwrap() {
            let work = connection.while_working(tokio::time::sleep(long)).await;
            work.unwrap();
            connection.say(&"done").await.unwrap();
        }
        std::future::pending::<()>().await;
    };
    let task = tokio::spawn(server.serve(listener, "9.9.9", handle, |_| {}));
    let client = settings(dir, &address, None, 1);
    let ask = async |works: bool| {
        let mut connection = client.call("9.9.9").await.unwrap();
        connection.say(&works).await.unwrap();
        connection.hear::<String>(LIMIT).await
    };
    // Nor does one that takes nothing hold this side for longer.
    let push = async {
        let mut connection = client.call("9.9.9").await.unwrap();
        connection.say(&false).await.unwrap();
        loop {
            if let Err(error) = connection.give(&vec![0; 8 * MAX_FRAME]).await {
                return error;
            }
        }
    };
    let (works, hangs, full) = tokio::join!(ask(true), ask(false), push);
    assert_eq!(works.unwrap(), "done");
    let timeout = LinkError::Transport(TransportError::Timeout);
    assert_eq!((hangs.err().unwrap(), full), (timeout.clone(), timeout));
    task.abort();
}
