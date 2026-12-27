use brainwire_replication::network::{
    request, serve, NetworkFactory, RpcRequest, RpcResponse, TlsFiles, TransportSettings,
    MAX_BODY_BYTES, REFUSED,
};
use brainwire_replication::{Application, BasicNode, Command, Raft, Reply, Storage};
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
mod certs;
use certs::{certificates, files};

struct App;
impl Application for App {
    fn apply(&self, _: &Command) -> Result<Reply, String> {
        Ok(Reply::Applied { revision: 1 })
    }
    fn accepts(&self, command: &Command) -> Result<(), String> {
        match command {
            Command::Write { graph, .. } if graph == "unknown" => Err("no such graph".into()),
            _ => Ok(()),
        }
    }
    fn checkpoint(&self, to: &std::path::Path) -> Result<(), String> {
        // Longer than an election timeout, as the copy of a large graph is.
        std::thread::sleep(Duration::from_secs(1));
        std::fs::create_dir(to)
            .and_then(|()| std::fs::write(to.join("state"), "graphs"))
            .map_err(|e| e.to_string())
    }
    fn install(&self, _: &std::path::Path) -> Result<(), String> {
        Ok(())
    }
}
struct Fixture {
    dir: TempDir,
    peers: BTreeMap<u64, BasicNode>,
    settings: Vec<Arc<TransportSettings>>,
    rafts: Vec<Raft>,
    stores: Vec<Storage>,
    tasks: Vec<JoinHandle<Result<(), brainwire_replication::network::TransportError>>>,
}
impl Fixture {
    async fn new(tls: bool) -> Self {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("token"), "0123456789abcdef0123456789abcdef").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                dir.path().join("token"),
                std::fs::Permissions::from_mode(0o600),
            )
            .unwrap();
        }
        if tls {
            certificates(dir.path());
        }
        let mut listeners = Vec::new();
        let mut peers = BTreeMap::new();
        for id in 1..=3 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            peers.insert(
                id,
                BasicNode {
                    addr: listener.local_addr().unwrap().to_string(),
                },
            );
            listeners.push(listener);
        }
        let mut settings = Vec::new();
        let mut rafts = Vec::new();
        let mut stores = Vec::new();
        let mut tasks = Vec::new();
        for (index, listener) in listeners.into_iter().enumerate() {
            let id = index as u64 + 1;
            let config = Arc::new(
                TransportSettings::load(
                    id,
                    "fixture".into(),
                    peers.clone(),
                    &dir.path().join("token"),
                    tls.then(|| files(dir.path(), "leaf")),
                )
                .unwrap(),
            );
            let path = dir.path().join(format!("{id}/db"));
            std::fs::create_dir(path.parent().unwrap()).unwrap();
            let store = Storage::open(path, 32 << 20, Arc::new(App)).unwrap();
            let raft_config = openraft::Config {
                snapshot_policy: openraft::SnapshotPolicy::Never,
                ..Default::default()
            }
            .validate()
            .unwrap();
            let raft = Raft::new(
                id,
                Arc::new(raft_config),
                NetworkFactory::new(config.clone()),
                store.log_store(),
                store.state_machine(),
            )
            .await
            .unwrap();
            tasks.push(tokio::spawn(serve(
                listener,
                config.clone(),
                raft.clone(),
                store.clone(),
            )));
            stores.push(store);
            settings.push(config);
            rafts.push(raft);
        }
        Self {
            dir,
            peers,
            settings,
            rafts,
            stores,
            tasks,
        }
    }
    /// Commits `count` writes and returns the leader.
    async fn write(&self, name: &str, count: usize) -> u64 {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut done = 0;
        loop {
            assert!(tokio::time::Instant::now() < deadline, "no stable leader");
            let leader = self.rafts[0].metrics().borrow().current_leader;
            let Some(leader) = leader else {
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            while done < count {
                let command = Command::Write {
                    request_id: format!("{name}-{done}"),
                    graph: "g".into(),
                    expected_revision: 0,
                    batch: vec![1],
                };
                if self.rafts[leader as usize - 1]
                    .client_write(command)
                    .await
                    .is_err()
                {
                    break;
                }
                done += 1;
            }
            if done == count {
                return leader;
            }
        }
    }
    async fn shutdown(mut self) {
        for task in &self.tasks {
            task.abort();
        }
        for raft in &self.rafts {
            raft.shutdown().await.unwrap();
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
    fn diagnostics(&self) -> String {
        format!(
            "{:?}",
            self.rafts
                .iter()
                .map(|raft| raft.metrics().borrow().clone())
                .collect::<Vec<_>>()
        )
    }
    fn altered(
        &self,
        node: u64,
        cluster: &str,
        token: &str,
        tls: Option<TlsFiles>,
    ) -> TransportSettings {
        let path = self.dir.path().join("alternate-token");
        std::fs::write(&path, token).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        TransportSettings::load(node, cluster.into(), self.peers.clone(), &path, tls).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        // Abort owned sockets even if an assertion panics.
        for task in &self.tasks {
            task.abort();
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            for raft in &self.rafts {
                let raft = raft.clone();
                runtime.spawn(async move {
                    let _ = raft.shutdown().await;
                });
            }
        }
    }
}
async fn closed(mut stream: TcpStream) {
    let mut byte = [0];
    let result = tokio::time::timeout(Duration::from_secs(7), stream.read(&mut byte))
        .await
        .unwrap();
    assert!(matches!(result, Ok(0) | Err(_)));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_three_peer_quorum_proposal_lookup_and_status() {
    let fixture = Fixture::new(false).await;
    assert!(matches!(
        request(
            &fixture.settings[0],
            1,
            RpcRequest::Initialize {
                members: fixture.peers.clone()
            }
        )
        .await
        .unwrap(),
        RpcResponse::Initialized
    ));
    let started = tokio::time::Instant::now();
    let leader = loop {
        if let Some(id) = fixture.rafts[0].metrics().borrow().current_leader {
            break id;
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    let command = Command::Write {
        request_id: "test-1".into(),
        graph: "g".into(),
        expected_revision: 0,
        batch: vec![1],
    };
    assert!(matches!(
        request(
            &fixture.settings[0],
            leader,
            RpcRequest::Propose { command }
        )
        .await
        .unwrap(),
        RpcResponse::Proposed {
            reply: Reply::Applied { revision: 1 },
            ..
        }
    ));
    let lookup = request(
        &fixture.settings[0],
        leader,
        RpcRequest::Lookup {
            request_id: "test-1".into(),
        },
    )
    .await;
    assert!(
        matches!(
            lookup,
            Ok(RpcResponse::Lookup(Some(Reply::Applied { revision: 1 })))
        ),
        "acknowledged request lookup at node {leader}: {lookup:?}; {}",
        fixture.diagnostics()
    );
    let absent = request(
        &fixture.settings[0],
        leader,
        RpcRequest::Lookup {
            request_id: "never-proposed".into(),
        },
    )
    .await;
    assert!(
        matches!(absent, Ok(RpcResponse::Lookup(None))),
        "leader {leader} missing request: {absent:?}; {}",
        fixture.diagnostics()
    );
    assert!(
        matches!(request(&fixture.settings[0], leader, RpcRequest::Status).await.unwrap(), RpcResponse::Status(s) if s.membership == vec![1,2,3] && s.committed_index.is_some() && s.running && s.max_log_bytes == 32 << 20 && s.log_bytes > 0 && s.log_remaining_bytes == s.max_log_bytes - s.log_bytes)
    );
    let follower = (1..=3).find(|id| *id != leader).unwrap();
    let began = tokio::time::Instant::now();
    while fixture.rafts[follower as usize - 1]
        .metrics()
        .borrow()
        .current_leader
        != Some(leader)
    {
        assert!(began.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for request_id in ["test-1", "never-proposed"] {
        let outcome = request(
            &fixture.settings[0],
            follower,
            RpcRequest::Lookup {
                request_id: request_id.into(),
            },
        )
        .await;
        assert!(
            matches!(outcome, Ok(RpcResponse::Rejected { ref code, leader: Some(id) }) if code == "lookup_unavailable" && id == leader),
            "follower {follower} lookup for {request_id}: {outcome:?}; {}",
            fixture.diagnostics()
        );
    }
    // A follower may not have what the command needs yet: only the leader judges it.
    let judged = |id| {
        let command = Command::Write {
            request_id: "test-2".into(),
            graph: "unknown".into(),
            expected_revision: 0,
            batch: vec![1],
        };
        request(&fixture.settings[0], id, RpcRequest::Propose { command })
    };
    let (sent_on, refused) = (judged(follower).await, judged(leader).await);
    assert!(
        matches!(sent_on, Ok(RpcResponse::Rejected { leader: Some(id), .. }) if id == leader),
        "{sent_on:?}"
    );
    assert!(
        matches!(refused, Ok(RpcResponse::Rejected { ref code, leader: None }) if *code == format!("{REFUSED}no such graph")),
        "{refused:?}"
    );
    // Without quorum, even an absent ID must never become an authoritative None.
    for id in 1..=3 {
        if id != leader {
            fixture.tasks[id as usize - 1].abort();
            fixture.rafts[id as usize - 1].shutdown().await.unwrap();
        }
    }
    for request_id in ["test-1", "possibly-lost-ack"] {
        let outcome = request(
            &fixture.settings[0],
            leader,
            RpcRequest::Lookup {
                request_id: request_id.into(),
            },
        )
        .await;
        assert!(
            matches!(outcome, Err(_) | Ok(RpcResponse::Rejected { .. })),
            "isolated node {leader} must not expose {request_id} as authoritative: {outcome:?}; {}",
            fixture.diagnostics()
        );
    }
    fixture.shutdown().await;
}
// Functional check of the pooled path with real Raft; 300 writes do not reach
// the port exhaustion that the quorum write benchmark reproduced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pooled_peer_connections_serve_quorum_reads_and_writes() {
    let fixture = Fixture::new(false).await;
    request(
        &fixture.settings[0],
        1,
        RpcRequest::Initialize {
            members: fixture.peers.clone(),
        },
    )
    .await
    .unwrap();
    for i in 0..300 {
        let command = Command::Write {
            request_id: format!("sustained-{i}"),
            graph: "g".into(),
            expected_revision: 0,
            batch: vec![1],
        };
        let operation_started = tokio::time::Instant::now();
        loop {
            let leader = fixture
                .rafts
                .iter()
                .find_map(|raft| raft.metrics().borrow().current_leader);
            if let Some(leader) = leader {
                let raft = &fixture.rafts[leader as usize - 1];
                match raft.ensure_linearizable().await {
                    Ok(_) => match raft.client_write(command.clone()).await {
                        Ok(_) => break,
                        Err(error) if error.forward_to_leader::<BasicNode>().is_some() => {}
                        Err(error) => panic!("write {i}: {error}"),
                    },
                    Err(error) if error.forward_to_leader::<BasicNode>().is_some() => {}
                    Err(error) => panic!("quorum read {i}: {error}"),
                }
            }
            assert!(
                operation_started.elapsed() < Duration::from_secs(10),
                "no stable leader for operation {i}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    fixture.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_peer_connection_serves_successive_requests() {
    let fixture = Fixture::new(false).await;
    let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
    let body = serde_json::json!({"protocol":1,"cluster_id":"fixture","sender":1,"recipient":2,"token":"0123456789abcdef0123456789abcdef","payload":"Status"}).to_string();
    for _ in 0..3 {
        stream.write_u32(body.len() as u32).await.unwrap();
        stream.write_all(body.as_bytes()).await.unwrap();
        let size = tokio::time::timeout(Duration::from_secs(5), stream.read_u32())
            .await
            .unwrap()
            .unwrap();
        let mut reply = vec![0; size as usize];
        stream.read_exact(&mut reply).await.unwrap();
        assert!(String::from_utf8(reply).unwrap().contains("Status"));
    }
    fixture.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authentication_membership_bounds_and_total_deadline() {
    let fixture = Fixture::new(false).await;
    for settings in [
        fixture.altered(1, "other", "0123456789abcdef0123456789abcdef", None),
        fixture.altered(1, "fixture", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", None),
    ] {
        assert!(request(&settings, 2, RpcRequest::Status).await.is_err());
    }
    let mut members = fixture.peers.clone();
    members.remove(&3);
    assert!(
        matches!(request(&fixture.settings[0], 2, RpcRequest::Initialize { members }).await.unwrap(), RpcResponse::Rejected { code, .. } if code == "invalid_members")
    );
    let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
    stream.write_u32(MAX_BODY_BYTES as u32 + 1).await.unwrap();
    closed(stream).await;
    let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
    let body = serde_json::json!({"protocol":1,"cluster_id":"fixture","sender":99,"recipient":2,"token":"0123456789abcdef0123456789abcdef","payload":"Status"}).to_string();
    stream.write_u32(body.len() as u32).await.unwrap();
    stream.write_all(body.as_bytes()).await.unwrap();
    closed(stream).await;
    let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
    stream.write_u32(100).await.unwrap();
    stream.write_all(b"{").await.unwrap();
    closed(stream).await;
    assert!(matches!(
        request(&fixture.settings[0], 2, RpcRequest::Status)
            .await
            .unwrap(),
        RpcResponse::Status(_)
    ));
    fixture.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_untrusted_frame_pressure_refuses_then_recovers() {
    let fixture = Fixture::new(false).await;
    let mut headers = Vec::new();
    for _ in 0..2 {
        let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
        stream.write_u32(MAX_BODY_BYTES as u32).await.unwrap();
        headers.push(stream);
    }
    assert!(matches!(
        request(&fixture.settings[0], 2, RpcRequest::Status)
            .await
            .unwrap(),
        RpcResponse::Status(_)
    ));
    drop(headers);
    let pressure = tokio::time::timeout(Duration::from_secs(2), async {
        let mut partial = Vec::new();
        let mut refused = false;
        for _ in 0..3 {
            let mut stream = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
            stream.write_u32(MAX_BODY_BYTES as u32).await.unwrap();
            // Every frame stays incomplete, so neither parsing nor authentication
            // can close it. Their aggregate capacity exceeds the shared budget.
            if stream
                .write_all(&vec![b' '; MAX_BODY_BYTES - 1])
                .await
                .is_err()
            {
                refused = true;
            }
            partial.push(stream);
        }
        if !refused {
            let (first, rest) = partial.split_at_mut(1);
            let (second, third) = rest.split_at_mut(1);
            tokio::select! {
                read = first[0].read_u8() => assert!(read.is_err()),
                read = second[0].read_u8() => assert!(read.is_err()),
                read = third[0].read_u8() => assert!(read.is_err()),
            }
        }
    })
    .await;
    assert!(
        pressure.is_ok(),
        "partial pre-authentication bodies were not refused before the RPC deadline"
    );
    let recovered = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                request(&fixture.settings[0], 2, RpcRequest::Status).await,
                Ok(RpcResponse::Status(_))
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        recovered.is_ok(),
        "ingress permits were not released after partial peers closed"
    );
    let vote = openraft::raft::VoteRequest {
        vote: openraft::Vote::new(1, 1),
        last_log_id: None,
    };
    assert!(matches!(
        request(&fixture.settings[0], 2, RpcRequest::Vote(vote))
            .await
            .unwrap(),
        RpcResponse::Voted(_)
    ));
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutual_tls_and_claimed_sender_hostname_required() {
    let fixture = Fixture::new(true).await;
    assert!(matches!(
        request(&fixture.settings[0], 2, RpcRequest::Status)
            .await
            .unwrap(),
        RpcResponse::Status(_)
    ));
    let wrong = fixture.altered(
        1,
        "fixture",
        "0123456789abcdef0123456789abcdef",
        Some(files(fixture.dir.path(), "wrong")),
    );
    assert!(request(&wrong, 2, RpcRequest::Status).await.is_err());
    let plaintext = fixture.altered(1, "fixture", "0123456789abcdef0123456789abcdef", None);
    assert!(request(&plaintext, 2, RpcRequest::Status).await.is_err());
    // A trusted client certificate is mandatory, even with the valid shared token.
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_reader_iter(&mut std::io::BufReader::new(
        std::fs::File::open(fixture.dir.path().join("ca.crt")).unwrap(),
    )) {
        roots.add(cert.unwrap()).unwrap();
    }
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let tcp = TcpStream::connect(&fixture.peers[&2].addr).await.unwrap();
    let attempt = tokio::time::timeout(Duration::from_secs(7), async {
        let mut stream = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect(
                rustls::pki_types::ServerName::try_from("127.0.0.1").unwrap(),
                tcp,
            )
            .await?;
        stream.write_all(b"not-an-authenticated-rpc").await?;
        let mut byte = [0];
        stream.read(&mut byte).await
    })
    .await
    .unwrap();
    assert!(matches!(attempt, Ok(0) | Err(_)));
    // Outgoing TLS also checks the configured destination hostname.
    let wrong_chain = CertificateDer::pem_reader_iter(&mut std::io::BufReader::new(
        std::fs::File::open(fixture.dir.path().join("wrong.crt")).unwrap(),
    ))
    .collect::<Result<Vec<_>, _>>()
    .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture.dir.path().join("wrong.key")).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(wrong_chain, key)
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peers = fixture.peers.clone();
    peers.get_mut(&2).unwrap().addr = listener.local_addr().unwrap().to_string();
    let settings = TransportSettings::load(
        1,
        "fixture".into(),
        peers,
        &fixture.dir.path().join("token"),
        Some(files(fixture.dir.path(), "leaf")),
    )
    .unwrap();
    let task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let _ = tokio_rustls::TlsAcceptor::from(Arc::new(config))
            .accept(tcp)
            .await;
    });
    assert!(request(&settings, 2, RpcRequest::Status).await.is_err());
    task.abort();
    let _ = task.await;
    // A different CA cannot authenticate the peer's certificate.
    let other = TempDir::new().unwrap();
    certificates(other.path());
    let mut wrong_ca = files(fixture.dir.path(), "leaf");
    wrong_ca.ca = other.path().join("ca.crt");
    let client = fixture.altered(
        1,
        "fixture",
        "0123456789abcdef0123456789abcdef",
        Some(wrong_ca),
    );
    assert!(request(&client, 2, RpcRequest::Status).await.is_err());
    fixture.shutdown().await;
}
#[test]
fn nonloopback_requires_tls_and_debug_hides_secret() {
    let dir = TempDir::new().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "0123456789abcdef0123456789abcdef").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let peers = (1..=3)
        .map(|id| {
            (
                id,
                BasicNode {
                    addr: format!("127.0.0.1:{}", 2000 + id),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let settings = TransportSettings::load(1, "test".into(), peers.clone(), &token, None).unwrap();
    assert!(!format!("{settings:?}").contains("0123456789abcdef"));
    let mut remote = peers;
    remote.get_mut(&2).unwrap().addr = "192.0.2.1:3000".into();
    assert!(TransportSettings::load(1, "test".into(), remote, &token, None).is_err());
}

#[cfg(unix)]
#[test]
fn token_permissions_allow_private_owner_and_read_only_secret_groups() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let dir = TempDir::new().unwrap();
    let token = dir.path().join("token");
    std::fs::write(&token, "0123456789abcdef0123456789abcdef").unwrap();
    let peers = (1..=3)
        .map(|id| (id, BasicNode::new(format!("127.0.0.1:{}", 2000 + id))))
        .collect::<BTreeMap<_, _>>();
    for mode in [0o400, 0o600, 0o440, 0o640] {
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            TransportSettings::load(1, "test".into(), peers.clone(), &token, None).is_ok(),
            "mode {mode:o}"
        );
    }
    for mode in [
        0o000, 0o644, 0o604, 0o660, 0o650, 0o700, 0o777, 0o4600, 0o2600, 0o1600,
    ] {
        std::fs::set_permissions(&token, std::fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            TransportSettings::load(1, "test".into(), peers.clone(), &token, None).is_err(),
            "mode {mode:o}"
        );
    }
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o440)).unwrap();
    let projected = dir.path().join("projected-token");
    symlink(&token, &projected).unwrap();
    assert!(TransportSettings::load(1, "test".into(), peers.clone(), &projected, None).is_ok());
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(TransportSettings::load(1, "test".into(), peers, &projected, None).is_err());
}

/// A voter that was away while the log was cut gets the state of the leader, and one that lost
/// its disk gets it only once nothing answers under its identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_behind_the_log_and_a_lost_one_copy_the_leader() {
    for tls in [false, true] {
        copies_the_leader(tls).await;
    }
}
async fn copies_the_leader(tls: bool) {
    use brainwire_replication::snapshot::{fetch, FetchError};
    use brainwire_replication::storage::{CONSENSUS, GRAPHS};
    let fixture = Fixture::new(tls).await;
    let (leader, other, away) = one_left_behind(&fixture).await;
    let at = away as usize - 1;

    let settings = fixture.settings[at].clone();
    let address = &fixture.peers[&away].addr;
    let serving = |listener| {
        tokio::spawn(serve(
            listener,
            fixture.settings[at].clone(),
            fixture.rafts[at].clone(),
            fixture.stores[at].clone(),
        ))
    };
    let task = serving(TcpListener::bind(address).await.unwrap());
    fixture.rafts[at]
        .wait(Some(Duration::from_secs(20)))
        .applied_index_at_least(Some(44), "the snapshot and what follows")
        .await
        .unwrap_or_else(|e| panic!("{e}: {}", fixture.diagnostics()));
    assert!(fixture.stores[at].lookup("meanwhile-0").unwrap().is_some());

    let into = fixture.dir.path().join("copy");
    let refused = fetch(&settings, leader, true, &into).await;
    assert!(
        matches!(&refused, Err(FetchError::Refused { code, .. }) if code == "voter_still_running"),
        "{refused:?}"
    );
    task.abort();
    let _ = task.await;
    let refused = fetch(&settings, other, true, &into).await;
    assert!(
        matches!(refused, Err(FetchError::Refused { leader: Some(id), .. }) if id == leader),
        "{refused:?}"
    );
    fetch(&settings, leader, true, &into).await.unwrap();
    assert!(
        into.join(GRAPHS).join("state").is_file() && into.join(CONSENSUS).join("CURRENT").is_file()
    );
    // Without the other voter nobody confirms the leader, which may be an old one.
    fixture.tasks[other as usize - 1].abort();
    let refused = fetch(&settings, leader, true, &into).await;
    assert!(
        matches!(&refused, Err(FetchError::Refused { code, .. }) if code == "not_a_confirmed_leader"),
        "{refused:?}"
    );
    fixture.shutdown().await;
}

/// Three voters, of which the last one is away and needs entries that the others removed.
async fn one_left_behind(fixture: &Fixture) -> (u64, u64, u64) {
    let members = fixture.peers.clone();
    request(&fixture.settings[0], 1, RpcRequest::Initialize { members })
        .await
        .unwrap();
    let leader = fixture.write("before", 5).await;
    let away = (1..=3).find(|id| *id != leader).unwrap();
    let other = 6 - leader - away;
    let at = away as usize - 1;
    fixture.rafts[at].runtime_config().elect(false);
    fixture.tasks[at].abort();
    fixture.write("meanwhile", 40).await;
    for id in [leader, other] {
        let raft = &fixture.rafts[id as usize - 1];
        raft.trigger().snapshot().await.unwrap();
        let covered = |metrics: &openraft::RaftMetrics<_, _>| metrics.snapshot.is_some();
        raft.wait(Some(Duration::from_secs(5)))
            .metrics(covered, "the snapshot")
            .await
            .unwrap();
        raft.trigger().purge_log(30).await.unwrap();
        let purged =
            |metrics: &openraft::RaftMetrics<_, _>| metrics.purged.is_some_and(|id| id.index == 30);
        raft.wait(Some(Duration::from_secs(5)))
            .metrics(purged, "the cut")
            .await
            .unwrap();
    }
    let known = fixture.stores[at].last_applied().unwrap().unwrap().index;
    assert!(known < 30);
    (leader, other, away)
}

/// Its own elections, which nobody grants while its log is behind, must not end the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_copies_a_leader_that_nobody_writes_to() {
    let fixture = Fixture::new(false).await;
    let (_, _, away) = one_left_behind(&fixture).await;
    let at = away as usize - 1;
    fixture.rafts[at].runtime_config().elect(true);
    let task = tokio::spawn(serve(
        TcpListener::bind(&fixture.peers[&away].addr).await.unwrap(),
        fixture.settings[at].clone(),
        fixture.rafts[at].clone(),
        fixture.stores[at].clone(),
    ));
    fixture.rafts[at]
        .wait(Some(Duration::from_secs(20)))
        .applied_index_at_least(Some(44), "the snapshot")
        .await
        .unwrap_or_else(|e| panic!("{e}: {}", fixture.diagnostics()));
    task.abort();
    fixture.shutdown().await;
}

/// Also when only the two of them are left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_voter_a_leader_names_takes_over() {
    let fixture = Fixture::new(false).await;
    let members = fixture.peers.clone();
    request(&fixture.settings[0], 1, RpcRequest::Initialize { members })
        .await
        .unwrap();
    let old = fixture.write("first", 3).await;
    let next = (1..=3).rev().find(|id| *id != old).unwrap();
    let third = 6 - old - next;
    let refused = request(
        &fixture.settings[third as usize - 1],
        next,
        RpcRequest::TakeOver,
    )
    .await;
    assert!(matches!(refused, Ok(RpcResponse::Rejected { .. })));
    fixture.tasks[third as usize - 1].abort();
    fixture.rafts[third as usize - 1].shutdown().await.unwrap();
    let raft = &fixture.rafts[old as usize - 1];
    raft.runtime_config().heartbeat(false);
    let asked = request(
        &fixture.settings[old as usize - 1],
        next,
        RpcRequest::TakeOver,
    )
    .await;
    assert!(matches!(asked, Ok(RpcResponse::Accepted)), "{asked:?}");
    let began = std::time::Instant::now();
    raft.wait(Some(Duration::from_secs(4)))
        .metrics(
            |metrics| metrics.current_leader == Some(next),
            "the next leader",
        )
        .await
        .unwrap_or_else(|e| panic!("{e}: {}", fixture.diagnostics()));
    println!("took over in {:?}", began.elapsed());
}
