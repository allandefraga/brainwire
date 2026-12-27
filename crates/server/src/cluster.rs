//! Opt-in static three-voter consensus. Standalone serving remains independent.

mod application;
pub(crate) use application::bounded_read;
pub(crate) use application::validate_graphs;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use brainwire_replication::network::{
    self, NetworkFactory, RpcRequest, RpcResponse, TlsFiles, TransportSettings,
};
use brainwire_replication::snapshot::{self, FetchError, OUTGOING};
use brainwire_replication::storage::{CONSENSUS, GRAPHS, INCOMING, INSTALLING};
use brainwire_replication::{Command, Raft, Reply, Storage};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::replicated_apply::ApplyLimits;
use openraft::{BasicNode, SnapshotPolicy};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::availability::{self, Mode};
use crate::config::Config;
use crate::databases::Databases;

/// The settings of `availability.mode = quorum`, checked.
#[derive(Clone)]
pub(crate) struct ClusterConfig {
    pub node_id: u64,
    pub cluster_id: String,
    pub listen: String,
    pub peers: Vec<Peer>,
    pub token_file: PathBuf,
    pub tls: Option<TlsConfig>,
    pub max_log_bytes: u64,
    pub heartbeat_ms: u64,
    pub election_timeout_ms: u64,
    pub hand_over_ms: u64,
}

fn running_diagnostic(status: &network::ClusterStatus) -> &'static str {
    match (status.running, status.running_issue.as_deref()) {
        (true, None) => "running",
        (false, Some("storage_error")) => "fatal_storage_error",
        (false, Some("panic")) => "raft_panicked",
        (false, Some("stopped")) => "raft_stopped",
        _ => "not_running",
    }
}

fn valid_running_state(status: &network::ClusterStatus) -> bool {
    (!status.running || status.running_issue.is_none())
        && status
            .running_issue
            .as_deref()
            .is_none_or(|issue| matches!(issue, "storage_error" | "panic" | "stopped"))
}

fn retained_log_capacity(status: Option<&network::ClusterStatus>) -> serde_json::Value {
    let valid = status.filter(|status| {
        ((1 << 20)..=(64_u64 << 30)).contains(&status.max_log_bytes)
            && status.log_remaining_bytes == status.max_log_bytes.saturating_sub(status.log_bytes)
    });
    let state = valid.map_or("unknown", |status| {
        let used = u128::from(status.log_bytes) * 100;
        let capacity = u128::from(status.max_log_bytes);
        if used >= capacity * 95 {
            "critical"
        } else if used >= capacity * 80 {
            "warning"
        } else {
            "normal"
        }
    });
    serde_json::json!({
        "state":state,
        "used_bytes":valid.map(|status| status.log_bytes),
        "limit_bytes":valid.map(|status| status.max_log_bytes),
        "remaining_bytes":valid.map(|status| status.log_remaining_bytes),
        "warning_percent":80,"critical_percent":95,
        "scope":"advisory status sample; no space is reserved; entries are removed from half of the limit on, and writes wait at the limit"
    })
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Peer {
    pub id: u64,
    pub address: String,
    /// Where Bolt clients reach this voter, `HOST:PORT`. With one for every voter, each of them
    /// answers ROUTE with the leader.
    pub bolt_address: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TlsConfig {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u8,
    node_id: u64,
    cluster_id: String,
    peers: BTreeMap<u64, String>,
}

impl ClusterConfig {
    pub(crate) fn of(config: &Config) -> Result<Self, String> {
        let (shared, quorum) = (&config.availability, &config.quorum);
        if shared.mode != Mode::Quorum {
            return Err(
                "this server is not one of three voters: set BRAINWIRE_AVAILABILITY_MODE=quorum \
                 and the BRAINWIRE_QUORUM_* settings, or name a file with --cluster-config"
                    .into(),
            );
        }
        for (key, unset) in [
            ("availability.cluster_id", shared.cluster_id.is_empty()),
            ("availability.listen", shared.listen.is_empty()),
            ("quorum.node_id", quorum.node_id.0 == 0),
            ("quorum.peers", quorum.peers.0.is_empty()),
        ] {
            if unset {
                return Err(availability::missing(key, shared.mode));
            }
        }
        Self {
            node_id: quorum.node_id.0,
            cluster_id: shared.cluster_id.clone(),
            listen: shared.listen.clone(),
            peers: quorum.peers.0.clone(),
            token_file: shared.token_file()?,
            tls: shared.tls()?,
            max_log_bytes: quorum.max_log.0,
            heartbeat_ms: quorum.heartbeat_ms,
            election_timeout_ms: quorum.election_timeout_ms,
            hand_over_ms: quorum.hand_over_ms,
        }
        .check()
    }

    fn check(self) -> Result<Self, String> {
        self.members()?;
        if self.cluster_id.len() > 128
            || !self
                .cluster_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            return Err("invalid cluster identity".into());
        }
        let listener: std::net::SocketAddr = self
            .listen
            .parse()
            .map_err(|_| "cluster listen must be IP:PORT")?;
        if listener.port() == 0 {
            return Err("cluster listen port must be nonzero".into());
        }
        if !listener.ip().is_loopback() && self.tls.is_none() {
            return Err(
                "non-loopback peer listener requires mutual TLS: availability.tls_cert_file, \
                 availability.tls_key_file and availability.tls_ca_file"
                    .into(),
            );
        }
        self.bolt_addresses()?;
        if !((1 << 20)..=(64_u64 << 30)).contains(&self.max_log_bytes) {
            return Err("quorum.max_log (max_log_bytes) must be between 1 MiB and 64 GiB".into());
        }
        let (heartbeat, election) = (self.heartbeat_ms, self.election_timeout_ms);
        if !(50..=5000).contains(&heartbeat) || election > 30_000 {
            return Err(
                "quorum.heartbeat_ms must be between 50 and 5000, and quorum.election_timeout_ms \
                 at most 30000"
                    .into(),
            );
        }
        // One heartbeat that comes late must not start an election.
        if election < heartbeat * 3 {
            return Err(format!(
                "quorum.election_timeout_ms ({election}) must be at least three times \
                 quorum.heartbeat_ms ({heartbeat}), or a late heartbeat costs the leader its place"
            ));
        }
        // The next leader waits two election timeouts first (`snapshot::take_over`).
        if self.hand_over_ms < election * 4 || self.hand_over_ms > 120_000 {
            return Err(format!(
                "quorum.hand_over_ms ({}) must be at least four times quorum.election_timeout_ms \
                 ({election}), the time the next leader needs, and at most 120000",
                self.hand_over_ms
            ));
        }
        Ok(self)
    }

    fn bolt_addresses(&self) -> Result<BTreeMap<u64, String>, String> {
        let named: BTreeMap<_, _> = self
            .peers
            .iter()
            .filter_map(|peer| Some((peer.id, peer.bolt_address.clone()?)))
            .collect();
        let valid = |address: &String| {
            address.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty()
                    && !host.contains(|c: char| c.is_whitespace() || c.is_control() || c == '/')
                    && port.parse::<u16>().is_ok_and(|port| port != 0)
            })
        };
        let distinct: std::collections::BTreeSet<_> = named.values().collect();
        if !named.is_empty() && (distinct.len() != self.peers.len() || !named.values().all(valid)) {
            return Err("bolt_address must be HOST:PORT, one for every voter or none".into());
        }
        Ok(named)
    }

    pub(crate) fn members(&self) -> Result<BTreeMap<u64, BasicNode>, String> {
        if self.peers.len() != 3 || self.node_id == 0 {
            return Err("cluster requires exactly three distinct voters".into());
        }
        let mut members = BTreeMap::new();
        let mut addresses = std::collections::BTreeSet::new();
        for peer in &self.peers {
            if peer.id == 0
                || members
                    .insert(peer.id, BasicNode::new(peer.address.clone()))
                    .is_some()
                || !addresses.insert(peer.address.clone())
            {
                return Err("duplicate voter ID or address".into());
            }
        }
        if !members.contains_key(&self.node_id) {
            return Err("local node is not a configured voter".into());
        }
        Ok(members)
    }

    pub(crate) fn transport(&self) -> Result<Arc<TransportSettings>, String> {
        let tls = self.tls.as_ref().map(|tls| TlsFiles {
            cert: tls.cert.clone(),
            key: tls.key.clone(),
            ca: tls.ca.clone(),
        });
        TransportSettings::load(
            self.node_id,
            self.cluster_id.clone(),
            self.members()?,
            &self.token_file,
            tls,
        )
        .map(Arc::new)
        .map_err(|error| error.to_string())
    }

    fn identity(&self) -> Identity {
        Identity {
            version: 1,
            node_id: self.node_id,
            cluster_id: self.cluster_id.clone(),
            peers: self
                .peers
                .iter()
                .map(|peer| (peer.id, peer.address.clone()))
                .collect(),
        }
    }

    fn bind_identity(&self, root: &Path) -> Result<(), String> {
        let identity = self.identity();
        std::fs::create_dir_all(root).map_err(|_| "cannot create cluster data directory")?;
        let path = root.join(IDENTITY);
        if path.exists() {
            let existing: Identity = serde_json::from_slice(&bounded_read(&path, 64 << 10)?)
                .map_err(|_| "invalid persisted cluster identity")?;
            if existing != identity {
                return Err(
                    "persisted cluster/node/membership identity differs; refusing adoption".into(),
                );
            }
        } else {
            if !held(root)
                .map_err(|_| "cannot inspect cluster data directory")?
                .is_empty()
            {
                return Err("new cluster requires an empty independent data directory; existing stores are not adopted".into());
            }
            application::durable_json(&path, &identity)?;
        }
        Ok(())
    }
}

const IDENTITY: &str = ".brainwire-cluster.json";
const CONSENSUS_STORE: &str = ".brainwire-raft";
/// `cluster replace` works here; what it left can be started over.
const REPLACING: &str = ".brainwire-replacing";
/// Starts a commit error that says that nothing was written.
pub(crate) const NOT_APPLIED: &str = "not applied: ";

/// Whether `root` is the directory of a voter.
pub(crate) fn provisioned(root: &Path) -> bool {
    root.join(IDENTITY).is_file()
}

/// Ends what a stop left of a snapshot, before any graph is opened.
fn finish_snapshot(root: &Path) -> Result<(), String> {
    for entry in std::fs::read_dir(root).map_err(|_| "cannot read cluster data directory")? {
        let entry = entry.map_err(|_| "cannot read cluster data directory")?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with(OUTGOING) || name == INCOMING {
            std::fs::remove_dir_all(entry.path())
                .map_err(|e| format!("cannot remove an unfinished snapshot: {e}"))?;
        }
    }
    let graphs = root.join(INSTALLING).join(GRAPHS);
    if graphs.is_dir() {
        application::move_graphs(&graphs, root)?;
    }
    Ok(())
}

pub(crate) struct Replica {
    pub raft: Raft,
    pub storage: Storage,
    runtime: tokio::runtime::Handle,
    writers: Arc<Semaphore>,
    cluster_id: String,
    settings: Arc<TransportSettings>,
    bolt: BTreeMap<u64, String>,
    leaving: AtomicBool,
    /// How long a leader that stops waits for the next one.
    hand_over: Duration,
}

impl Replica {
    pub(crate) async fn start(
        config: &Config,
        cluster: &ClusterConfig,
        listener: tokio::net::TcpListener,
    ) -> Result<(Arc<Self>, Arc<Databases>), String> {
        let settings = cluster.transport()?;
        if !config.server.data_dir.join(IDENTITY).is_file()
            || !config
                .server
                .data_dir
                .join(CONSENSUS_STORE)
                .join("CURRENT")
                .is_file()
        {
            return Err(
                "persisted voter identity/consensus store missing; serve never provisions a voter"
                    .into(),
            );
        }
        config
            .server
            .auth_file
            .as_ref()
            .ok_or("replicated Bolt serving requires server.auth_file")?;
        cluster.bind_identity(&config.server.data_dir)?;
        finish_snapshot(&config.server.data_dir)?;
        let databases = Arc::new(Databases::open_replica(config)?);
        databases.share_ids(settings.shared_secret("brainwire shown ids"));
        let app = Arc::new(application::GraphApplication::open(
            Arc::clone(&databases),
            &config.server.data_dir,
        )?);
        let storage = Storage::open(
            config.server.data_dir.join(CONSENSUS_STORE),
            cluster.max_log_bytes,
            app,
        )
        .map_err(|_| "cannot open durable consensus storage")?;
        if storage
            .registry_initialized()
            .map_err(|_| "cannot inspect committed registry proof")?
            && !config
                .server
                .data_dir
                .join(application::REGISTRY_FILE)
                .is_file()
        {
            return Err("committed graph registry missing; refusing empty recovery".into());
        }
        let raft_config = openraft::Config {
            cluster_name: cluster.cluster_id.clone(),
            heartbeat_interval: cluster.heartbeat_ms,
            election_timeout_min: cluster.election_timeout_ms,
            election_timeout_max: cluster.election_timeout_ms * 2,
            max_payload_entries: 1,
            // `snapshot::compact` decides both, by the size of the log.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: u64::MAX,
            ..openraft::Config::default()
        }
        .validate()
        .map_err(|_| "invalid consensus settings")?;
        let raft = Raft::new(
            cluster.node_id,
            Arc::new(raft_config),
            NetworkFactory::new(settings.clone()),
            storage.log_store(),
            storage.state_machine(),
        )
        .await
        .map_err(|_| "cannot start consensus")?;
        let replica = Arc::new(Self {
            raft: raft.clone(),
            storage: storage.clone(),
            runtime: tokio::runtime::Handle::current(),
            writers: Arc::new(Semaphore::new(1)),
            cluster_id: cluster.cluster_id.clone(),
            settings: settings.clone(),
            bolt: cluster.bolt_addresses()?,
            leaving: AtomicBool::new(false),
            hand_over: Duration::from_millis(cluster.hand_over_ms),
        });
        tokio::spawn(snapshot::compact(raft.clone(), storage.clone()));
        tokio::spawn(async move {
            if let Err(error) = network::serve(listener, settings, raft, storage).await {
                eprintln!("private consensus listener stopped: {error}");
            }
        });
        Ok((replica, databases))
    }

    pub(crate) fn request_key(&self, graph: &str, caller: &str, seed: &str) -> String {
        use sha2::{Digest, Sha256};
        let namespace =
            serde_json::to_vec(&(&self.cluster_id, graph, caller, seed)).expect("string namespace");
        Sha256::digest(namespace)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// `None` also once this voter's Raft stopped: what it last heard is not news.
    fn leader(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        metrics.running_state.as_ref().ok()?;
        metrics.current_leader
    }
    pub(crate) fn leads(&self) -> bool {
        self.leader() == Some(self.settings.node_id())
    }

    /// Reads and writes both go through the leader. Where it is, and every voter; `None`: this
    /// server, whose Bolt address the configuration does not name.
    pub(crate) fn route(&self) -> Result<Option<(String, Vec<String>)>, &'static str> {
        let leader = self.leader().ok_or("no leader now; try again")?;
        match self.bolt.get(&leader) {
            Some(address) => Ok(Some((
                address.clone(),
                self.bolt.values().cloned().collect(),
            ))),
            None if leader == self.settings.node_id() => Ok(None),
            None => Err("this server is not the leader; ask another one"),
        }
    }

    /// Before a leader stops: the running write ends, then the voter with the whole log takes
    /// over. New transactions wait here meanwhile, so their client finds the next leader at once.
    pub(crate) async fn hand_over(&self) {
        let own = self.settings.node_id();
        if self.leader() != Some(own) {
            return;
        }
        self.leaving.store(true, Ordering::SeqCst);
        let handed = tokio::time::timeout(self.hand_over, async {
            let _writer = self.writers.acquire().await;
            let mut metrics = self.raft.metrics();
            self.raft.runtime_config().heartbeat(false);
            'asking: loop {
                let whole: Vec<u64> = {
                    let metrics = metrics.borrow_and_update();
                    let last = metrics.last_log_index;
                    let peers = metrics.replication.iter().flatten();
                    let whole = peers.filter(|(id, at)| **id != own && at.map(|a| a.index) == last);
                    whole.map(|(id, _)| *id).collect()
                };
                // One that is down has the whole log too, while nothing is written.
                for next in whole {
                    let asked = network::request(&self.settings, next, RpcRequest::TakeOver).await;
                    if matches!(asked, Ok(RpcResponse::Accepted)) {
                        break 'asking;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            while self.leader().is_none_or(|leader| leader == own) {
                if metrics.changed().await.is_err() {
                    return;
                }
            }
        });
        let _ = handed.await;
        self.writers.close();
        match self.leader() {
            Some(leader) if leader != own => eprintln!("cluster: voter {leader} leads now"),
            _ => eprintln!("cluster: no voter took over; the others elect one after this stop"),
        }
    }

    async fn while_leaving(&self) -> Result<(), String> {
        if self.leaving.load(Ordering::SeqCst) {
            let _ = tokio::time::timeout(self.hand_over, self.writers.acquire()).await;
            return Err("this server stops; another voter leads".into());
        }
        Ok(())
    }

    /// Waits for room in the log, which `snapshot::compact` makes.
    async fn admit(&self, bytes: u64) -> Result<(), String> {
        let full = || {
            let used = self
                .storage
                .log_bytes()
                .map_err(|_| "cannot size the log")?;
            let cap = self.storage.max_log_bytes();
            // One entry larger than half the cap must pass at some point.
            Ok::<_, String>(used > cap / 2 && used + bytes > cap)
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while full()? {
            if Instant::now() >= deadline {
                return Err(format!("{NOT_APPLIED}the replication log is full"));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    /// The end of a write this voter proposed and lost sight of. A leader of a later term either
    /// has the entry, and then committed it with its own first one, or never will.
    async fn settle(&self, request_id: &str) -> Option<Result<(), String>> {
        let asked = tokio::time::timeout(Duration::from_secs(10), self.ask_the_next(request_id));
        asked.await.ok().flatten()
    }

    async fn ask_the_next(&self, request_id: &str) -> Option<Result<(), String>> {
        let vote = self.storage.vote().ok().flatten()?;
        let (own, term) = (self.settings.node_id(), vote.leader_id.term);
        loop {
            for voter in self.settings.peers().keys() {
                let ask = |rpc| network::request(&self.settings, *voter, rpc);
                let status = match ask(RpcRequest::Status).await {
                    Ok(RpcResponse::Status(status)) => status,
                    _ => continue,
                };
                // Another leader in the same term means that this voter led in an earlier one.
                let later =
                    status.current_term > term || (status.current_term == term && *voter != own);
                if status.leader != Some(*voter) || !later {
                    continue;
                }
                let request_id = request_id.to_owned();
                match ask(RpcRequest::Lookup { request_id }).await {
                    Ok(RpcResponse::Lookup(Some(Reply::Applied { .. }))) => return Some(Ok(())),
                    Ok(RpcResponse::Lookup(Some(_))) => {
                        return Some(Err("replicated transaction revision conflict".into()))
                    }
                    Ok(RpcResponse::Lookup(None)) => {
                        return Some(Err(format!("{NOT_APPLIED}the leader changed")))
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(crate) fn begin(
        &self,
        writable: bool,
        request_id: &str,
    ) -> Result<Option<OwnedSemaphorePermit>, String> {
        self.runtime.block_on(async {
            self.while_leaving().await?;
            let permit = if writable { Some(tokio::time::timeout(Duration::from_secs(10), self.writers.clone().acquire_owned())
                .await.map_err(|_| "writer admission timed out")?.map_err(|_| "writer admission closed")?) } else { None };
            tokio::time::timeout(Duration::from_secs(10), self.raft.ensure_linearizable()).await
                .map_err(|_| "quorum read barrier timed out")?.map_err(|_| "leader/quorum unavailable")?;
            if writable {
                match self.storage.lookup(request_id).map_err(|_| "cannot inspect durable request outcome")? {
                    Some(Reply::Applied { .. }) => return Err(format!("request {request_id} already committed; inspect durable outcome with cluster request")),
                    Some(_) => return Err(format!("request {request_id} previously rejected; use a new request ID")),
                    None => {}
                }
            }
            Ok(permit)
        })
    }

    pub(crate) fn commit(
        &self,
        request_id: String,
        graph: String,
        expected_revision: u64,
        batch: Vec<u8>,
    ) -> Result<String, String> {
        if batch.len() > (1 << 20) - 256 {
            return Err("replicated batch exceeds 1 MiB; reduce the Python batch size".into());
        }
        self.runtime.block_on(async {
            let command = Command::Write {
                request_id: request_id.clone(),
                graph,
                expected_revision,
                batch,
            };
            command
                .validate()
                .map_err(|_| "replicated command exceeds validation limits")?;
            let bytes = serde_json::to_vec(&command).map_or(0, |bytes| bytes.len() as u64);
            self.admit(bytes).await?;
            let written =
                tokio::time::timeout(Duration::from_secs(5), self.raft.client_write(command)).await;
            let bookmark = |index| format!("brainwire:{}:{index}", self.cluster_id);
            match written {
                Ok(Ok(response)) => match response.data {
                    Reply::Applied { .. } => Ok(bookmark(response.log_id.index)),
                    _ => Err("replicated transaction revision conflict".into()),
                },
                _ => match self.settle(&request_id).await {
                    // Its index is not told here; the log of this voter holds it.
                    Some(settled) => settled.map(|()| {
                        bookmark(self.raft.metrics().borrow().last_log_index.unwrap_or(0))
                    }),
                    None => Err(format!(
                        "commit outcome unknown for request {request_id}; inspect durable outcome"
                    )),
                },
            }
        })
    }
}

pub(crate) fn control(config: &ClusterConfig, request: RpcRequest) -> Result<RpcResponse, String> {
    let settings = config.transport()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot start control runtime")?
        .block_on(async {
            let follow = matches!(&request, RpcRequest::Lookup { .. });
            let mut target = config.node_id;
            for _ in 0..4 {
                let response = network::request(&settings, target, request.clone())
                    .await
                    .map_err(|_| "private control outcome unknown".to_owned())?;
                match response {
                    RpcResponse::Rejected {
                        leader: Some(leader),
                        ..
                    } if follow && leader != target && settings.peers().contains_key(&leader) => {
                        target = leader
                    }
                    _ => return Ok(response),
                }
            }
            Err("no quorum-authoritative request outcome available".into())
        })
}

pub(crate) fn probe(config: &ClusterConfig, kind: &str) -> Result<(), String> {
    let mut log_capacity = retained_log_capacity(None);
    let outcome = (|| {
        let settings = config.transport().map_err(|_| "transport_unavailable")?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| "runtime_unavailable")?;
        runtime.block_on(async {
            let status = match network::request(&settings, config.node_id, RpcRequest::Status).await
            {
                Ok(RpcResponse::Status(status)) => status,
                _ => return Err("status_unavailable"),
            };
            if status.cluster_id != config.cluster_id || status.node_id != config.node_id {
                return Err("invalid_status");
            }
            if !valid_running_state(&status) {
                return Err("invalid_status");
            }
            log_capacity = retained_log_capacity(Some(&status));
            if !status.running {
                return Err(match running_diagnostic(&status) {
                    "fatal_storage_error" => "fatal_storage_error",
                    "raft_panicked" => "raft_panicked",
                    "raft_stopped" => "raft_stopped",
                    _ => "not_running",
                });
            }
            if kind == "liveness" {
                return Ok(());
            }
            if status.membership != settings.peers().keys().copied().collect::<Vec<_>>() {
                return Err("uninitialized_or_membership_mismatch");
            }
            if status.state != "Leader" || status.leader != Some(config.node_id) {
                return Err("not_local_leader");
            }
            match network::request(
                &settings,
                config.node_id,
                RpcRequest::Lookup {
                    request_id: "brainwire-readiness-v1".into(),
                },
            )
            .await
            {
                Ok(RpcResponse::Lookup(_)) => Ok(()),
                _ => Err("quorum_unavailable"),
            }
        })
    })();
    println!(
        "{}",
        serde_json::json!({"kind":"raft_probe","node_id":config.node_id,
        "probe_kind":kind,"success":outcome.is_ok(),"reason":outcome.err().unwrap_or(if kind == "liveness" { "running" } else { "quorum_read_barrier_passed" }),
        "retained_log_capacity":log_capacity,
        "scope":"Raft only; does not verify graphs, Bolt authentication, or future writes"})
    );
    if outcome.is_err() {
        return Err("local Raft probe failed".into());
    }
    Ok(())
}

/// What a voter said of itself when asked.
pub(crate) enum Sample {
    Unavailable,
    Invalid,
    Status(Box<network::ClusterStatus>),
}

/// Asks the three voters at the same time; each with its number and the milliseconds it took.
pub(crate) fn sample(config: &ClusterConfig) -> Result<Vec<(u64, f64, Sample)>, String> {
    let settings = config.transport()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot start inspection runtime")?;
    let expected = settings.peers().keys().copied().collect::<Vec<_>>();
    let ask = |node_id| {
        let (settings, expected) = (&settings, &expected);
        async move {
            let started = Instant::now();
            let response = network::request(settings, node_id, RpcRequest::Status).await;
            let sample = match response {
                Ok(RpcResponse::Status(status)) if credible(config, expected, node_id, &status) => {
                    Sample::Status(Box::new(status))
                }
                Ok(RpcResponse::Status(_)) => Sample::Invalid,
                _ => Sample::Unavailable,
            };
            (node_id, started.elapsed().as_secs_f64() * 1_000.0, sample)
        }
    };
    // Transport validation guarantees exactly three voters; poll all before waiting.
    let samples = runtime
        .block_on(async { tokio::join!(ask(expected[0]), ask(expected[1]), ask(expected[2])) });
    Ok(vec![samples.0, samples.1, samples.2])
}

fn credible(
    config: &ClusterConfig,
    expected: &[u64],
    node_id: u64,
    status: &network::ClusterStatus,
) -> bool {
    let uninitialized = status.membership.is_empty()
        && status.last_applied.is_none()
        && status.committed_index.is_none();
    status.cluster_id == config.cluster_id
        && status.node_id == node_id
        && (status.membership == expected || uninitialized)
        && status.leader.is_none_or(|id| expected.contains(&id))
        && matches!(
            status.state.as_str(),
            "Learner" | "Follower" | "Candidate" | "Leader" | "Shutdown"
        )
        && valid_running_state(status)
        && ((1 << 20)..=(64_u64 << 30)).contains(&status.max_log_bytes)
        && status.log_remaining_bytes == status.max_log_bytes.saturating_sub(status.log_bytes)
}

/// Independent samples do not establish a quorum or a write/read readiness barrier.
pub(crate) fn inspect(config: &ClusterConfig) -> Result<(), String> {
    let mut samples = Vec::new();
    for (node_id, response_time_ms, sample) in sample(config)? {
        samples.push(match sample {
            Sample::Status(status) => {
                serde_json::json!({"node_id":node_id,"response_time_ms":response_time_ms,
                    "initialized":!status.membership.is_empty(),
                    "retained_log_capacity":retained_log_capacity(Some(&status)),
                    "diagnostic":if status.running { "sampled" } else { running_diagnostic(&status) },"status":status})
            }
            other => serde_json::json!({"node_id":node_id,"response_time_ms":response_time_ms,
                "retained_log_capacity":retained_log_capacity(None),
                "diagnostic":if matches!(other, Sample::Invalid) { "invalid_status" } else { "unavailable" },
                "status":null}),
        });
    }
    let complete = samples
        .iter()
        .all(|sample| sample["diagnostic"] == "sampled");
    let all_initialized = complete && samples.iter().all(|sample| sample["initialized"] == true);
    let replication_progress = if all_initialized {
        let committed = samples
            .iter()
            .map(|sample| sample["status"]["committed_index"].as_u64())
            .collect::<Option<Vec<_>>>();
        let applied = samples
            .iter()
            .map(|sample| sample["status"]["last_applied"].as_u64())
            .collect::<Option<Vec<_>>>();
        match (committed, applied) {
            (Some(committed), Some(applied)) => {
                let committed_min = *committed.iter().min().expect("three configured voters");
                let committed_max = *committed.iter().max().expect("three configured voters");
                let applied_min = *applied.iter().min().expect("three configured voters");
                let applied_max = *applied.iter().max().expect("three configured voters");
                for (sample, (committed, applied)) in
                    samples.iter_mut().zip(committed.into_iter().zip(applied))
                {
                    sample["committed_index_lag"] =
                        serde_json::json!(committed_max.saturating_sub(committed));
                    sample["applied_index_lag"] =
                        serde_json::json!(applied_max.saturating_sub(applied));
                }
                Some(serde_json::json!({
                    "basis":"concurrent independent samples; not an atomic snapshot or readiness proof",
                    "committed_index":{"min":committed_min,"max":committed_max,"spread":committed_max - committed_min},
                    "applied_index":{"min":applied_min,"max":applied_max,"spread":applied_max - applied_min}
                }))
            }
            _ => None,
        }
    } else {
        None
    };
    let caps = samples
        .iter()
        .filter_map(|sample| sample["status"]["max_log_bytes"].as_u64())
        .collect::<Vec<_>>();
    let cap_agreement = complete.then(|| caps.iter().all(|cap| *cap == caps[0]));
    let configured_cap_agreement =
        complete.then(|| caps.iter().all(|cap| *cap == config.max_log_bytes));
    let report = serde_json::json!({"kind":"diagnostic_sample",
        "scope":"independent status samples; not a quorum or write/read readiness proof",
        "cluster_id":config.cluster_id,"configured_max_log_bytes":config.max_log_bytes,
        "complete":complete,"all_initialized":all_initialized,
        "replication_progress":replication_progress,
        "retained_log_cap_agreement":cap_agreement,
        "configured_log_cap_agreement":configured_cap_agreement,"members":samples});
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|_| "cannot encode cluster inspection")?
    );
    if !complete || cap_agreement != Some(true) || configured_cap_agreement != Some(true) {
        return Err("cluster inspection incomplete or retained log capacities differ".into());
    }
    Ok(())
}

pub(crate) fn propose_control(
    config: &ClusterConfig,
    command: Command,
) -> Result<RpcResponse, String> {
    command
        .validate()
        .map_err(|_| "invalid or oversized cluster command")?;
    let settings = config.transport()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot start control runtime")?;
    runtime.block_on(async {
        let mut target = config.node_id;
        for _ in 0..30 {
            let response = network::request(
                &settings,
                target,
                RpcRequest::Propose {
                    command: command.clone(),
                },
            )
            .await
            .map_err(|_| {
                format!(
                    "control outcome may be unknown for request {}",
                    command.request_id()
                )
            })?;
            match response {
                RpcResponse::Rejected {
                    leader: Some(leader),
                    ..
                } if settings.peers().contains_key(&leader) => target = leader,
                RpcResponse::Rejected { code, .. } if code.starts_with(network::REFUSED) => {
                    return Err(code.replacen(network::REFUSED, "the leader refused: ", 1))
                }
                RpcResponse::Rejected { leader: None, .. } => {
                    tokio::time::sleep(Duration::from_millis(200)).await
                }
                _ => return Ok(response),
            }
        }
        Err("no leader became available".into())
    })
}

fn offline_resources(config: &Config) -> Result<Resources, String> {
    Ok(Resources::new(StoreConfig {
        cache_bytes: usize::try_from(config.memory.cache.0)
            .map_err(|_| "cache exceeds address size")?,
        memtable_bytes: usize::try_from(config.memory.memtables.0)
            .map_err(|_| "memtables exceed address size")?,
        id_block: 1024,
        conflict_history_keys: 1_000_000,
        fulltext_build_threads: 0,
    }))
}

/// Checks a graph and returns the digest of its rows.
fn check(database: &Database) -> Result<String, String> {
    brainwire_store::graph::check_invariants(database).map_err(|_| "graph/index audit failed")?;
    if !database
        .scalar_indexes_ready()
        .map_err(|_| "cannot inspect indexes")?
    {
        return Err("graph indexes not ready".into());
    }
    application::logical_digest(database)
}

pub(crate) fn audit(cluster: &ClusterConfig, config: &Config) -> Result<(), String> {
    let root = &config.server.data_dir;
    if !root.join(IDENTITY).is_file() {
        return Err("not a cluster data directory".into());
    }
    cluster.bind_identity(root)?;
    let graphs = application::read_registry(&root.join(application::REGISTRY_FILE))?;
    let resources = offline_resources(config)?;
    let mut results = BTreeMap::new();
    for name in graphs.keys() {
        let path = root.join(name);
        let metadata =
            std::fs::symlink_metadata(&path).map_err(|_| "committed graph directory missing")?;
        if !metadata.is_dir() || !path.join("CURRENT").is_file() {
            return Err("committed graph is not a local store".into());
        }
        let database = Database::open(&path, &resources)
            .map_err(|_| "cannot audit open graph; stop all owned replicas first")?;
        let digest = check(&database)?;
        results.insert(name,serde_json::json!({"status":"ok","logical_sha256":digest,
            "revision":brainwire_store::replicated_apply::applied_state(&database).map_err(|_| "invalid graph apply ledger")?.map_or(0,|state|state.index)}));
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({"result":"PASS","graphs":results}))
            .map_err(|_| "cannot encode audit")?
    );
    Ok(())
}

/// Copies the graphs of the stopped standalone server in `from`, and says what they are.
fn seed(config: &Config, from: &Path) -> Result<(), String> {
    let root = &config.server.data_dir;
    if from.join(IDENTITY).exists() {
        return Err("--from must be the data directory of a standalone server".into());
    }
    let resources = offline_resources(config)?;
    let mut seeds = BTreeMap::new();
    for entry in std::fs::read_dir(from).map_err(|e| format!("cannot read --from: {e}"))? {
        let entry = entry.map_err(|e| format!("cannot read --from: {e}"))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if !entry.path().join("CURRENT").is_file() {
            continue;
        }
        let cannot = |why: &dyn std::fmt::Display| format!("cannot copy graph {name:?}: {why}");
        if !crate::databases::valid_name(&name) {
            return Err(cannot(&"not a graph this server made"));
        }
        // Opening a store takes its lock, so a running server is refused here.
        let source = Database::open(&entry.path(), &resources).map_err(|e| cannot(&e))?;
        let catalog = source.catalog().map_err(|e| cannot(&e))?;
        let Some(catalog) = catalog else {
            continue;
        };
        let to = root.join(&name);
        source.checkpoint(&to).map_err(|e| cannot(&e))?;
        drop(source);
        // Hard links, where both are on one disk: read-only files, never changed in place.
        let copy = Database::open(&to, &resources).map_err(|e| cannot(&e))?;
        // Refuses what a cluster graph cannot hold.
        copy.begin()
            .with_replicated_ids()
            .prepare_replication(ApplyLimits::default())
            .map_err(|e| cannot(&e))?;
        let logical_sha256 = check(&copy).map_err(|e| cannot(&e))?;
        seeds.insert(
            name,
            application::Seed {
                logical_sha256,
                catalog,
            },
        );
    }
    if seeds.is_empty() {
        return Err("--from holds no graph".into());
    }
    let encoded = seeds
        .iter()
        .map(|(name, seed)| serde_json::to_vec(seed).map(|seed| (name.clone(), seed)))
        .collect::<Result<_, _>>()
        .map_err(|_| "cannot encode the seeds")?;
    validate_graphs(&encoded)?;
    application::durable_json(&root.join(application::SEEDS), &seeds)
}

/// What a data directory holds, without the directory that a new ext4 volume comes with.
fn held(root: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    let mut held = std::fs::read_dir(root)?.collect::<Result<Vec<_>, _>>()?;
    held.retain(|entry| entry.file_name() != "lost+found");
    Ok(held)
}

/// Makes this voter a copy of the leader, in place of the one that lost its disk. The identity
/// is written last: until then `serve` refuses the directory, so nothing votes before it holds
/// everything the lost voter could have promised (see `snapshot::refuse`).
pub(crate) fn replace(cluster: &ClusterConfig, config: &Config) -> Result<(), String> {
    let settings = cluster.transport()?;
    let root = &config.server.data_dir;
    let io = |e: std::io::Error| format!("cannot prepare {}: {e}", root.display());
    std::fs::create_dir_all(root).map_err(io)?;
    let started = root.join(REPLACING);
    let left = held(root).map_err(io)?;
    if !left.is_empty() && (!started.is_file() || root.join(IDENTITY).exists()) {
        return Err(
            "replacing a voter requires an empty data directory; this one holds data".into(),
        );
    }
    application::durable_json(&started, &cluster.identity())?;
    for entry in left.iter().filter(|entry| entry.path() != started) {
        let path = entry.path();
        if path.is_dir() {
            std::fs::remove_dir_all(path).map_err(io)?;
        } else {
            std::fs::remove_file(path).map_err(io)?;
        }
    }
    drop(
        std::net::TcpListener::bind(&cluster.listen).map_err(|e| {
            format!("this voter seems to run: cannot listen on its peer address: {e}")
        })?,
    );
    let incoming = root.join(INCOMING);
    let leader = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| "cannot start the copy")?
        .block_on(copy_leader(&settings, &incoming))?;
    application::move_graphs(&incoming.join(GRAPHS), root)?;
    std::fs::rename(incoming.join(CONSENSUS), root.join(CONSENSUS_STORE)).map_err(io)?;
    application::sync_dir(root)?;
    let databases = Arc::new(Databases::open_replica(config)?);
    let app = Arc::new(application::GraphApplication::open(databases, root)?);
    let storage = Storage::open(root.join(CONSENSUS_STORE), cluster.max_log_bytes, app)
        .map_err(|e| format!("the copy does not open: {e}"))?;
    let applied = storage.last_applied().map_err(|e| e.to_string())?;
    drop(storage);
    std::fs::remove_dir_all(&incoming).map_err(io)?;
    application::durable_json(&root.join(IDENTITY), &cluster.identity())?;
    std::fs::remove_file(&started).map_err(io)?;
    application::sync_dir(root)?;
    println!(
        "{}",
        serde_json::json!({"status":"replaced","cluster_id":cluster.cluster_id,"node_id":cluster.node_id,
            "copied_from":leader,"last_applied":applied.map(|id| id.index)})
    );
    Ok(())
}

async fn copy_leader(settings: &TransportSettings, into: &Path) -> Result<u64, String> {
    let others: Vec<u64> = settings.peers().keys().copied().collect();
    let mut others = others
        .iter()
        .filter(|id| **id != settings.node_id())
        .cycle();
    let mut target = *others.next().expect("three voters");
    let mut last = String::new();
    for _ in 0..20 {
        match snapshot::fetch(settings, target, true, into).await {
            Ok(()) => return Ok(target),
            Err(FetchError::Refused { code, .. }) if code == "voter_still_running" => {
                return Err(
                    "a server still answers under this voter's identity; stop it first".into(),
                )
            }
            Err(FetchError::Refused {
                leader: Some(leader),
                ..
            }) if leader != settings.node_id() && leader != target => {
                target = leader;
                continue;
            }
            Err(error) => last = format!("voter {target}: {error}"),
        }
        target = *others.next().expect("three voters");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(format!(
        "no leader that the other voter confirms gave a copy; {last}"
    ))
}

pub(crate) fn provision(
    cluster: &ClusterConfig,
    config: &Config,
    from: Option<&Path>,
) -> Result<(), String> {
    config
        .server
        .auth_file
        .as_ref()
        .ok_or("replicated serving requires server.auth_file")?;
    cluster.transport()?;
    let root = &config.server.data_dir;
    if root.exists()
        && !held(root)
            .map_err(|_| "cannot inspect new member directory")?
            .is_empty()
    {
        return Err("one-time provisioning requires an empty directory; never re-provision a lost voter under its previous ID, use `cluster replace`".into());
    }
    cluster.bind_identity(root)?;
    if let Some(from) = from {
        seed(config, from)?;
    }
    let databases = Arc::new(Databases::open_replica(config)?);
    let app = Arc::new(application::GraphApplication::open(databases, root)?);
    let storage = Storage::open(root.join(CONSENSUS_STORE), cluster.max_log_bytes, app)
        .map_err(|_| "cannot provision durable consensus storage")?;
    if storage
        .last_applied()
        .map_err(|_| "cannot inspect consensus state")?
        .is_some()
    {
        return Err("provisioning refuses existing consensus history".into());
    }
    drop(storage);
    println!(
        "{}",
        serde_json::json!({"status":"provisioned","cluster_id":cluster.cluster_id,"node_id":cluster.node_id,
            "schemas":from.map(|_| root.join(application::SEEDS))})
    );
    Ok(())
}

#[cfg(test)]
mod config_tests {
    use super::{retained_log_capacity, ClusterConfig};
    use brainwire_replication::network::ClusterStatus;

    fn capacity_sample(used: u64, limit: u64) -> ClusterStatus {
        ClusterStatus {
            cluster_id: "test".into(),
            node_id: 1,
            state: "Leader".into(),
            current_term: 1,
            leader: Some(1),
            last_log_index: Some(1),
            last_applied: Some(1),
            committed_index: Some(1),
            membership: vec![1, 2, 3],
            log_bytes: used,
            max_log_bytes: limit,
            log_remaining_bytes: limit.saturating_sub(used),
            running: true,
            running_issue: None,
            purged_index: None,
        }
    }

    #[test]
    fn retained_log_advisory_uses_exact_thresholds_and_preserves_bytes() {
        let limit = 100 * (1 << 20);
        for (used, state) in [
            (0, "normal"),
            (limit * 80 / 100 - 1, "normal"),
            (limit * 80 / 100, "warning"),
            (limit * 95 / 100 - 1, "warning"),
            (limit * 95 / 100, "critical"),
            (limit, "critical"),
            // One entry may pass the limit.
            (limit + 1, "critical"),
        ] {
            let result = retained_log_capacity(Some(&capacity_sample(used, limit)));
            assert_eq!(result["state"], state);
            assert_eq!(result["used_bytes"], used);
            assert_eq!(result["limit_bytes"], limit);
            assert_eq!(result["remaining_bytes"], limit.saturating_sub(used));
            assert_eq!(result["warning_percent"], 80);
            assert_eq!(result["critical_percent"], 95);
            assert!(result["scope"]
                .as_str()
                .unwrap()
                .contains("no space is reserved"));
        }
        let largest = 64_u64 << 30;
        assert_eq!(
            retained_log_capacity(Some(&capacity_sample(largest, largest)))["state"],
            "critical"
        );
    }

    #[test]
    fn retained_log_advisory_does_not_present_invalid_capacity_as_healthy() {
        let limit = 1 << 20;
        let mut inconsistent = capacity_sample(0, limit);
        inconsistent.log_remaining_bytes = limit - 1;
        let invalid = [
            None,
            Some(capacity_sample(0, 0)),
            Some(capacity_sample(0, limit - 1)),
            Some(capacity_sample(0, (64_u64 << 30) + 1)),
            Some(inconsistent),
        ];
        for sample in invalid {
            let result = retained_log_capacity(sample.as_ref());
            assert_eq!(result["state"], "unknown");
            for field in ["used_bytes", "limit_bytes", "remaining_bytes"] {
                assert!(result[field].is_null(), "invalid field {field} was exposed");
            }
        }
    }

    #[test]
    fn bolt_addresses_are_for_all_voters_or_none() {
        let load = |named: [&str; 3]| {
            let peers = (1..).zip(named).map(|(id, bolt)| super::Peer {
                id,
                address: format!("127.0.0.1:1900{id}"),
                bolt_address: Some(bolt.to_owned()).filter(|bolt| !bolt.is_empty()),
            });
            ClusterConfig {
                node_id: 1,
                cluster_id: "test".into(),
                listen: "127.0.0.1:19001".into(),
                peers: peers.collect(),
                token_file: "unused".into(),
                tls: None,
                max_log_bytes: 1 << 20,
                heartbeat_ms: 100,
                election_timeout_ms: 500,
                hand_over_ms: 3000,
            }
            .bolt_addresses()
        };
        assert!(load(["", "", ""]).unwrap().is_empty());
        assert_eq!(load(["a:1", "b:1", "[::1]:1"]).unwrap()[&2], "b:1");
        for wrong in [
            ["a:1", "b:1", ""],
            ["a:1", "a:1", "c:1"],
            ["a:1", "b:1", "c"],
            ["a:1", "b:1", ":1"],
            ["a:1", "b:1", "c:0"],
            ["a:1", "b:1", "bolt://c:1"],
        ] {
            assert!(load(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn static_peer_listener_requires_a_fixed_nonzero_port() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cluster.toml");
        for (listen, valid) in [
            ("127.0.0.1:0", false),
            ("[::1]:0", false),
            ("127.0.0.1:19001", true),
            ("[::1]:19001", true),
        ] {
            std::fs::write(
                &path,
                format!(
                    r#"
node_id = 1
cluster_id = "fixed-ports"
listen = "{listen}"
token_file = "not-opened-by-config-load"
[[peers]]
id = 1
address = "127.0.0.1:19001"
[[peers]]
id = 2
address = "127.0.0.1:19002"
[[peers]]
id = 3
address = "127.0.0.1:19003"
"#
                ),
            )
            .unwrap();
            let file = Some((super::Mode::Quorum, path.as_path()));
            let loaded = crate::config::load_here(None, file);
            if valid {
                assert!(loaded.is_ok(), "valid listener {listen} rejected");
            } else {
                assert!(loaded
                    .unwrap_err()
                    .ends_with("cluster listen port must be nonzero"));
            }
        }
    }
}
