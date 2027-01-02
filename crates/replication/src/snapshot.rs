//! Snapshots in use: they keep the log short, and they bring a voter back that needs entries the
//! log no longer has. A voter fetches the files itself, the leader only tells it to; so one
//! transfer serves a voter that fell behind and one that lost its disk.

#![allow(clippy::result_large_err)] // The size of the storage error is that of OpenRaft.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use openraft::{LogId, Snapshot, Vote};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::link::{Connection, LinkError};
use crate::network::{
    rejected, request, request_copy, RpcRequest, RpcResponse, Stream, TransportError,
    TransportSettings, RPC_DEADLINE,
};
use crate::storage::INCOMING;
use crate::{Raft, Storage};

/// Directories that hold a copy while it is sent; what a stop leaves goes at the next start.
pub const OUTGOING: &str = ".brainwire-outgoing-";
/// The list of files, and their digests.
const MAX_LIST: usize = 64 << 20;

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("the peer refused the copy: {code}")]
    Refused { code: String, leader: Option<u64> },
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error("cannot write the copy: {0}")]
    Io(#[from] std::io::Error),
    #[error("a file of the copy is missing, damaged or not allowed")]
    Damaged,
}

impl From<TransportError> for FetchError {
    fn from(error: TransportError) -> Self {
        LinkError::from(error).into()
    }
}

/// Keeps the retained log under half of its cap by removing entries that are applied here, for
/// as long as this voter runs. Entries that a peer still needs stay up to three quarters of the
/// cap; a peer that needs older ones gets a snapshot.
pub async fn compact(raft: Raft, storage: Storage) {
    let mut metrics = raft.metrics();
    while metrics.changed().await.is_ok() {
        // ponytail: ten looks a second. Commits wait at the cap, so a slow look costs time only.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let behind = {
            let metrics = metrics.borrow_and_update();
            if metrics.running_state.is_err() {
                return;
            }
            // Only a leader knows.
            let peers = metrics.replication.iter().flat_map(|peers| peers.values());
            peers.map(|at| at.map_or(0, |id| id.index)).min()
        };
        let store = storage.clone();
        let look = move || {
            let (used, cap) = (store.log_bytes()?, store.max_log_bytes());
            let floor = behind.filter(|_| used <= cap / 4 * 3).unwrap_or(u64::MAX);
            if used <= cap / 2 {
                return Ok(None);
            }
            store.removable(cap / 4, floor)
        };
        let looked = tokio::task::spawn_blocking(look).await;
        let Ok(Ok(Some(upto))) = looked else { continue };
        // Raft removes only what its last snapshot covers.
        if raft.trigger().snapshot().await.is_err() {
            return;
        }
        let wait = raft.wait(Some(RPC_DEADLINE));
        let covered = |metrics: &openraft::RaftMetrics<_, _>| {
            metrics.snapshot.is_some_and(|at| at.index >= upto)
        };
        let covered = wait.metrics(covered, "snapshot for the log purge").await;
        if covered.is_ok() && raft.trigger().purge_log(upto).await.is_err() {
            return;
        }
    }
}

/// The snapshot this voter fetches because its leader told it to. One at a time.
#[derive(Clone, Default)]
pub(crate) struct Pull(Arc<Mutex<Option<Installation>>>);
type Installation = JoinHandle<Result<(), String>>;

impl Pull {
    /// Starts it, or says how far it is.
    pub(crate) async fn advance(
        &self,
        settings: &Arc<TransportSettings>,
        raft: &Raft,
        storage: &Storage,
        (leader, vote, upto): (u64, Vote<u64>, LogId<u64>),
    ) -> RpcResponse {
        // The leader sends no heartbeats meanwhile. Without them this voter would seek votes that
        // nobody gives it, and refuse the snapshot for the higher term it reached that way.
        let heartbeat = AppendEntriesRequest {
            vote,
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        match raft.append_entries(heartbeat).await {
            // The leader gives way, and the next one starts from this vote.
            Ok(AppendEntriesResponse::HigherVote(vote)) => return RpcResponse::Installed { vote },
            Ok(_) => {}
            Err(_) => return rejected("storage_unavailable", None),
        }
        let mut running = self.0.lock().await;
        let store = storage.clone();
        // Judged by what is applied here, never by which transfer ended: an earlier leader may
        // have asked for that one, up to an earlier entry.
        match tokio::task::spawn_blocking(move || store.last_applied()).await {
            Ok(Ok(applied)) if applied >= Some(upto) => {
                let vote = raft.metrics().borrow().vote;
                return RpcResponse::Installed { vote };
            }
            Ok(Ok(_)) => {}
            _ => return rejected("storage_unavailable", None),
        }
        if let Some(task) = running.take() {
            if !task.is_finished() {
                *running = Some(task);
                return RpcResponse::Installing;
            }
            if let Ok(Err(why)) = task.await {
                eprintln!("cluster: the snapshot of voter {leader} was not installed: {why}");
                return rejected("snapshot_failed", None);
            }
        }
        eprintln!("cluster: this voter is too far behind for the log; it copies voter {leader}");
        let (settings, raft, storage) = (settings.clone(), raft.clone(), storage.clone());
        *running = Some(tokio::spawn(async move {
            let into = storage.root().join(INCOMING);
            let done = install(&settings, &raft, &storage, &into, leader, vote).await;
            let _ = tokio::fs::remove_dir_all(&into).await;
            done
        }));
        RpcResponse::Installing
    }
}

async fn install(
    settings: &TransportSettings,
    raft: &Raft,
    storage: &Storage,
    into: &Path,
    leader: u64,
    vote: Vote<u64>,
) -> Result<(), String> {
    fetch(settings, leader, false, into)
        .await
        .map_err(|e| e.to_string())?;
    let store = storage.clone();
    let meta = tokio::task::spawn_blocking(move || store.incoming())
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    let at = meta.snapshot_id.clone();
    let snapshot = Snapshot {
        meta,
        snapshot: Box::default(),
    };
    let answer = raft
        .install_full_snapshot(vote, snapshot)
        .await
        .map_err(|e| e.to_string())?;
    if answer.vote > vote {
        return Err(format!("this voter is at {} now", answer.vote));
    }
    eprintln!("cluster: this voter took over the snapshot at {at}");
    Ok(())
}

/// Why `sender` does not get a copy of this voter, if it does not.
pub(crate) async fn refuse(
    settings: &TransportSettings,
    raft: &Raft,
    sender: u64,
    replace: bool,
) -> Option<RpcResponse> {
    if !replace {
        return None;
    }
    // Two voters under one identity could both promise their vote. The lost one must be gone,
    // which also proves that the other voter is the one that confirms this leader below.
    match request(settings, sender, RpcRequest::Status).await {
        Err(TransportError::Unreachable | TransportError::Timeout) => {}
        _ => return Some(rejected("voter_still_running", None)),
    }
    // Whatever the lost voter helped to commit, and any later vote it gave, is known to one of
    // the other two. A leader that both agree on after the loss therefore holds every commit, at
    // a term no lower than any the lost voter promised.
    match tokio::time::timeout(RPC_DEADLINE, raft.ensure_linearizable()).await {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => {
            let leader = error.forward_to_leader().and_then(|to| to.leader_id);
            Some(rejected("not_a_confirmed_leader", leader))
        }
        Err(_) => Some(rejected("not_a_confirmed_leader", None)),
    }
}

/// Removes the copy however the transfer ends, off the async threads.
struct Remove(PathBuf);
impl Drop for Remove {
    fn drop(&mut self) {
        let path = std::mem::take(&mut self.0);
        std::thread::spawn(move || std::fs::remove_dir_all(path));
    }
}

/// Sends this voter's state on `stream`: the list of files, their bytes, their digests.
pub(crate) async fn give(stream: Stream, storage: &Storage) {
    static COPIES: AtomicU64 = AtomicU64::new(0);
    let number = COPIES.fetch_add(1, Ordering::Relaxed);
    let copy = Remove(storage.root().join(format!("{OUTGOING}{number}")));
    let mut connection = Connection::new(stream, 0);
    let (store, to) = (storage.clone(), copy.0.clone());
    let made = tokio::task::spawn_blocking(move || {
        store.checkpoint(&to).map_err(|e| e.to_string())?;
        let mut files = Vec::new();
        list(&to, &to, &mut files).map_err(|e| e.to_string())?;
        Ok::<_, String>(files)
    });
    let files = match connection.while_working(made).await {
        Ok(Ok(Ok(files))) => files,
        Ok(failed) => {
            let why = failed.map_or_else(|e| e.to_string(), |made| made.unwrap_err());
            eprintln!("cluster: cannot copy this voter for a peer: {why}");
            let gone = TransportError::Unreachable.into();
            connection.refuse("the copy could not be made", gone).await;
            return;
        }
        Err(_) => return,
    };
    // The peer is told of a failure by the end of the connection, and asks again.
    let _ = give_files(&mut connection, &copy.0, files).await;
}

fn list(root: &Path, dir: &Path, files: &mut Vec<(String, u64)>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            list(root, &path, files)?;
        } else {
            let name = path.strip_prefix(root).expect("listed below it");
            let name = name.to_str().ok_or(std::io::ErrorKind::InvalidData)?;
            files.push((name.to_owned(), path.metadata()?.len()));
        }
    }
    Ok(())
}

async fn give_files(
    connection: &mut Connection,
    from: &Path,
    files: Vec<(String, u64)>,
) -> Result<(), FetchError> {
    connection.say(&files).await?;
    let mut digests = BTreeMap::new();
    let mut buffer = vec![0; 1 << 20];
    for (name, size) in files {
        let mut file = tokio::fs::File::open(from.join(&name)).await?.take(size);
        let (mut hash, mut left) = (Sha256::new(), size);
        while left > 0 {
            let read = file.read(&mut buffer).await?;
            if read == 0 {
                return Err(FetchError::Damaged);
            }
            hash.update(&buffer[..read]);
            connection.give(&buffer[..read]).await?;
            left -= read as u64;
        }
        digests.insert(name, format!("{:x}", hash.finalize()));
    }
    Ok(connection.say(&digests).await?)
}

/// Copies the state of voter `from` into the directory `into`, whole and durable, or fails.
/// What was in `into` is removed first.
pub async fn fetch(
    settings: &TransportSettings,
    from: u64,
    replace: bool,
    into: &Path,
) -> Result<(), FetchError> {
    match tokio::fs::remove_dir_all(into).await {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
        _ => tokio::fs::create_dir_all(into).await?,
    }
    let stream = match request_copy(settings, from, replace).await? {
        (RpcResponse::SnapshotFollows, stream) => stream,
        (RpcResponse::Rejected { code, leader }, _) => {
            return Err(FetchError::Refused { code, leader })
        }
        _ => return Err(TransportError::Protocol.into()),
    };
    let mut connection = Connection::new(stream, 0);
    let files: Vec<(String, u64)> = connection.hear(MAX_LIST).await?;
    let mut digests = BTreeMap::new();
    let mut directories = std::collections::BTreeSet::from([into.to_owned()]);
    for (name, size) in files {
        let relative = Path::new(&name);
        let mut parts = relative.components();
        if name.is_empty() || !parts.all(|part| matches!(part, Component::Normal(_))) {
            return Err(FetchError::Damaged);
        }
        for parent in relative.ancestors().skip(1) {
            directories.insert(into.join(parent));
        }
        let path = into.join(relative);
        tokio::fs::create_dir_all(path.parent().expect("below `into`")).await?;
        let mut file = tokio::fs::File::create_new(&path).await?;
        let (mut hash, mut left) = (Sha256::new(), size);
        while left > 0 {
            let bytes = connection.take(left).await?;
            hash.update(&bytes);
            file.write_all(&bytes).await?;
            left -= bytes.len() as u64;
        }
        file.sync_all().await?;
        digests.insert(name, format!("{:x}", hash.finalize()));
    }
    if connection
        .hear::<BTreeMap<String, String>>(MAX_LIST)
        .await?
        != digests
    {
        return Err(FetchError::Damaged);
    }
    for directory in directories {
        tokio::fs::File::open(directory).await?.sync_all().await?;
    }
    Ok(())
}

/// The leader `old` stops now. The voters refuse a new one until it was silent for a while, so
/// this waits that long and then does not wait for its own election timer.
pub(crate) fn take_over(raft: &Raft, old: u64) -> RpcResponse {
    let leader = raft.metrics().borrow().current_leader;
    if leader != Some(old) {
        return rejected("not_the_leader", leader);
    }
    let raft = raft.clone();
    tokio::spawn(async move {
        let lease = Duration::from_millis(raft.config().election_timeout_max + 20);
        for wait in [lease, lease / 3, lease / 3, lease / 3] {
            tokio::time::sleep(wait).await;
            let leader = raft.metrics().borrow().current_leader;
            if leader.is_some_and(|leader| leader != old) || raft.trigger().elect().await.is_err() {
                return;
            }
        }
    });
    RpcResponse::Accepted
}
