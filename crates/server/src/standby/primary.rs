//! The primary's side: it answers what the standby asks, and no commit waits for that.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use brainwire_replication::link::{Connection, LinkError, LinkSettings};
use brainwire_replication::network::TransportError;
use brainwire_store::standby::{Place, StandbyError};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use super::definitions::Definitions;
use super::*;
use crate::databases::Databases;

/// How often a waiting `Watch` looks for new commits. ponytail: a poll; have the committer tell
/// if 20 ms of lag or a scan of a very long list of graphs ever matters.
const LOOK: Duration = Duration::from_millis(20);
const WATCH: Duration = Duration::from_secs(1);
/// How long a returning primary waits for a peer whose port is open but silent.
const SILENT_PEER: Duration = Duration::from_secs(600);
/// Copies for new followers being read at once.
const SEEDS: usize = 2;

type Known = BTreeMap<String, Option<(String, u64)>>;

pub(crate) struct Primary {
    databases: Weak<Databases>,
    data_dir: PathBuf,
    policy: Option<PathBuf>,
    pair: Pair,
    min_free: u64,
    seeds: Semaphore,
    status: Mutex<Status>,
    complained: Mutex<Option<Instant>>,
    /// The other server was promoted: this one stops.
    replaced: tokio::sync::watch::Sender<bool>,
}

/// What [`prepare`] found: which directory this is, and the way to the other server.
pub(crate) struct Pair {
    instance: String,
    link: Arc<LinkSettings>,
    epoch: u64,
    _held: std::fs::File,
}

/// What a failed answer means for the connection.
enum Failure {
    Link(LinkError),
    /// The stream is between two frames: the standby can be told.
    Tell(Answer),
}

impl From<LinkError> for Failure {
    fn from(error: LinkError) -> Self {
        Failure::Link(error)
    }
}

impl From<StandbyError> for Failure {
    fn from(error: StandbyError) -> Self {
        Failure::Tell(match error {
            StandbyError::SeedAgain(why) => Answer::SeedAgain(why.into()),
            StandbyError::Store(e) => Answer::Unavailable(e.to_string()),
        })
    }
}

fn later(why: impl ToString) -> Failure {
    Failure::Tell(Answer::Unavailable(why.to_string()))
}

/// Removes a checkpoint, off the async threads.
struct Remove(PathBuf);
impl Drop for Remove {
    fn drop(&mut self) {
        let path = std::mem::take(&mut self.0);
        std::thread::spawn(move || std::fs::remove_dir_all(path));
    }
}

/// Before the graphs open: what this directory is, and whether the other server took its place.
/// A server that does not answer is no reason to wait for: that is how a standby looks, too.
pub(crate) async fn prepare(data_dir: &Path, config: &StandbyConfig) -> Result<Pair, String> {
    prepare_within(data_dir, config, SILENT_PEER).await
}

pub(super) async fn prepare_within(
    data_dir: &Path,
    config: &StandbyConfig,
    patience: Duration,
) -> Result<Pair, String> {
    let held = hold(data_dir)?;
    let marker = claim_directory(data_dir, config)?;
    let missing = "the primary's directory has no instance";
    let pair = Pair {
        instance: marker.instance.ok_or(missing)?,
        link: Arc::new(config.link(marker.epoch)?),
        epoch: marker.epoch,
        _held: held,
    };
    if let Some(epoch) = ask_peer(&pair.link, &config.peer, patience).await? {
        fence(data_dir, epoch)?;
        refuse_standby_directory(data_dir)?;
    }
    Ok(pair)
}

/// The epoch of the other server if it was promoted. A standby never listens, so a port that is
/// open and silent is a promoted server that is still opening its graphs: wait for it, up to
/// `patience`, and then do not start. A machine that is not there goes on, or losing one would
/// stop the other.
async fn ask_peer(
    link: &LinkSettings,
    peer: &str,
    patience: Duration,
) -> Result<Option<u64>, String> {
    let until = Instant::now() + patience;
    let mut said = false;
    loop {
        match tokio::time::timeout(Duration::from_secs(3), promoted(link)).await {
            Ok(Ok(epoch)) => return Ok(Some(epoch)),
            // Refused, closed, or another answer: not a server that is starting.
            Ok(Err(_)) => return Ok(None),
            Err(_) => {}
        }
        let port = tokio::time::timeout(Duration::from_secs(3), TcpStream::connect(peer)).await;
        if !matches!(port, Ok(Ok(_))) {
            return Ok(None);
        }
        if Instant::now() >= until {
            return Err(format!(
                "the server at {peer} accepts connections but does not answer: it may be a \
                 promoted server that is still starting. Not started, so that no commit is \
                 taken that it would fence; try again when it answers or is stopped"
            ));
        }
        if !said {
            said = true;
            eprintln!(
                "standby: the server at {peer} accepts connections but does not answer yet: \
                 waiting up to {} s for it, and not starting if it stays silent",
                patience.as_secs()
            );
        }
        tokio::time::sleep(FENCE_EVERY).await;
    }
}

/// The epoch of the other server if it was promoted; else what it answers, `None` for nothing.
pub(super) async fn promoted(link: &LinkSettings) -> Result<u64, Option<String>> {
    Err(Some(match link.call(RELEASE).await {
        // A standby does not listen, and a machine that is gone does not either.
        Err(LinkError::Transport(TransportError::Unreachable | TransportError::Timeout)) => {
            return Err(None)
        }
        Err(LinkError::Epoch { theirs, ours }) if theirs > ours => {
            match link.call_at(theirs, RELEASE).await {
                Ok(_) => return Ok(theirs),
                Err(e) => format!("the server at `peer` is at epoch {theirs}, and not proven to be the other one of this pair: {e}"),
            }
        }
        Err(LinkError::Epoch { theirs, .. }) => format!(
            "the server that this one replaced still runs, at epoch {theirs}. Stop it: what it \
             writes is lost"
        ),
        Err(e) => format!("cannot ask whether the other server was promoted: {e}"),
        Ok(_) => "the server at `peer` is a primary too, at the same epoch: is `peer` the address \
                  of this one?"
            .into(),
    }))
}

/// Note for good that the standby was promoted, at the epoch it has now.
fn fence(data_dir: &Path, epoch: u64) -> Result<(), String> {
    let marker = read_marker(data_dir)?.ok_or("the marker of the primary is gone")?;
    let fenced = Some(epoch);
    write_marker(data_dir, &Marker { fenced, ..marker })
}

/// `stop`, or that the standby was promoted.
pub(crate) async fn stop_or_replaced(
    stop: impl std::future::Future<Output = ()>,
    primary: Option<Arc<Primary>>,
) {
    let Some(primary) = primary else {
        return stop.await;
    };
    let mut replaced = primary.replaced.subscribe();
    drop(primary);
    tokio::select! {
        () = stop => {}
        Ok(_) = replaced.wait_for(|replaced| *replaced) => {}
    }
}

impl Primary {
    pub(crate) fn start(
        config: &StandbyConfig,
        listener: TcpListener,
        databases: &Arc<Databases>,
        (data_dir, policy): (&Path, Option<PathBuf>),
        pair: Pair,
    ) -> Result<Arc<Self>, String> {
        let link = pair.link.clone();
        let primary = Arc::new(Primary {
            databases: Arc::downgrade(databases),
            data_dir: data_dir.to_owned(),
            policy,
            min_free: config.min_free.0,
            seeds: Semaphore::new(SEEDS),
            status: Mutex::new(Status {
                role: Some(Role::Primary),
                release: RELEASE.into(),
                epoch: pair.epoch,
                ..Status::default()
            }),
            pair,
            complained: Mutex::default(),
            replaced: tokio::sync::watch::channel(false).0,
        });
        let this = primary.clone();
        let handle = move |connection| this.clone().answer(connection);
        let this = primary.clone();
        let rejected = move |error: LinkError| this.failed(&error);
        tokio::spawn(async move {
            if let Err(e) = link.serve(listener, RELEASE, handle, rejected).await {
                eprintln!("standby: the listener stopped: {e}");
            }
        });
        let this = primary.clone();
        tokio::spawn(async move {
            loop {
                let status = this.status();
                let to = this.data_dir.clone();
                let _ = tokio::task::spawn_blocking(move || write_status(&to, &status)).await;
                tokio::time::sleep(STATUS_EVERY).await;
            }
        });
        tokio::spawn(primary.clone().look_for_promotion());
        Ok(primary)
    }

    /// Protects only while the two servers reach each other: one that is cut off goes on.
    async fn look_for_promotion(self: Arc<Self>) {
        let mut said = String::new();
        loop {
            tokio::time::sleep(FENCE_EVERY).await;
            let trouble = match promoted(&self.pair.link).await {
                Ok(epoch) => return self.replaced(epoch).await,
                Err(trouble) => trouble.unwrap_or_default(),
            };
            if trouble != said && !trouble.is_empty() {
                eprintln!("warning: standby: {trouble}");
            }
            said = trouble;
        }
    }

    async fn replaced(&self, epoch: u64) {
        if let Some(databases) = self.databases.upgrade() {
            databases.resources().refuse_commits();
        }
        eprintln!(
            "standby: the other server was promoted (epoch {epoch}, this one is at {}). This one \
             takes no more commits and stops",
            self.pair.epoch
        );
        let data_dir = self.data_dir.clone();
        let written = tokio::task::spawn_blocking(move || fence(&data_dir, epoch)).await;
        if let Ok(Err(e)) = written {
            // The next start asks again before it opens a graph.
            eprintln!("error: standby: {e}");
        }
        self.replaced.send_replace(true);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Status> {
        self.status.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(crate) fn status(&self) -> Status {
        let mut status = self.lock().clone();
        status.written_ms = now_ms();
        let recent = |ms| status.written_ms.saturating_sub(ms) < 5000;
        status.connected = status.contact_ms.is_some_and(recent);
        status
    }

    /// Anyone who reaches the port can cause this, so it does not log each one.
    fn failed(&self, error: &LinkError) {
        let error = error.to_string();
        let mut status = self.lock();
        let mut complained = self.complained.lock().unwrap_or_else(|p| p.into_inner());
        let quiet = complained.is_some_and(|at| at.elapsed() < Duration::from_secs(60));
        if !quiet && status.error.as_ref() != Some(&error) {
            eprintln!("standby: turned a connection away: {error}");
            *complained = Some(Instant::now());
        }
        status.error = Some(error);
    }

    async fn answer(self: Arc<Self>, mut connection: Connection) {
        let mut known = None;
        loop {
            let ask = match connection.hear::<Ask>(MAX_ASK).await {
                Ok(ask) => ask,
                Err(_) => return,
            };
            {
                let mut status = self.lock();
                if status.peer_release != connection.release {
                    eprintln!("standby: connected, release {}", connection.release);
                }
                status.peer_release.clone_from(&connection.release);
                status.contact_ms = Some(now_ms());
                status.error = None;
            }
            let answered = match ask {
                Ask::Watch => self.watch(&mut connection, &mut known).await,
                Ask::Pull {
                    graph,
                    identity,
                    after,
                } => self.pull(&mut connection, &graph, identity, after).await,
                Ask::Seed { graph } => self.seed(&mut connection, &graph).await,
                Ask::Check { graph, from } => self.check(&mut connection, &graph, from).await,
                Ask::Definitions { have } => self.definitions(&mut connection, have).await,
            };
            let ended = match answered {
                Ok(()) => continue,
                Err(Failure::Tell(answer)) => connection.say(&answer).await,
                Err(Failure::Link(error)) => Err(error),
            };
            if ended.is_err() {
                return;
            }
        }
    }

    /// The result of `work` on the graph, which is not held in between: a bulk load and
    /// `DROP DATABASE` wait until nobody uses it.
    async fn with<T: Send + 'static>(
        &self,
        connection: &mut Connection,
        graph: &str,
        work: impl FnOnce(&brainwire_store::db::Database) -> Result<T, StandbyError> + Send + 'static,
    ) -> Result<T, Failure> {
        let databases = self
            .databases
            .upgrade()
            .ok_or_else(|| later("shutting down"))?;
        let database = databases
            .get(graph)
            .ok_or_else(|| later("not in service now"))?;
        drop(databases);
        let work = tokio::task::spawn_blocking(move || work(&database));
        Ok(connection.while_working(work).await?.map_err(later)??)
    }

    /// Every stored graph; `None` where it cannot be read now.
    fn graphs(&self, before: Option<&Known>) -> Result<Known, String> {
        let databases = self.databases.upgrade().ok_or("shutting down")?;
        let mut now = Known::new();
        for (name, database) in databases.stored() {
            let place = database.map(|database| {
                // The identity first: with a later sequence it only asks for a page too many.
                let identity = database.standby_identity()?;
                Ok::<_, brainwire_store::db::StoreError>((identity, database.latest_sequence()))
            });
            now.insert(name, place.transpose().unwrap_or(None));
        }
        // Not in service is not gone: a copy goes only when the files here are gone too.
        let named = match before {
            None => stored(&self.data_dir)?,
            Some(before) => before.keys().cloned().collect(),
        };
        for name in named {
            if !now.contains_key(&name) && self.data_dir.join(&name).symlink_metadata().is_ok() {
                now.insert(name, None);
            }
        }
        Ok(now)
    }

    async fn watch(
        self: &Arc<Self>,
        connection: &mut Connection,
        known: &mut Option<Known>,
    ) -> Result<(), Failure> {
        let started = Instant::now();
        loop {
            let (this, before) = (self.clone(), known.take());
            let look = tokio::task::spawn_blocking(move || {
                let now = this.graphs(before.as_ref());
                (before, now)
            });
            let (before, now) = look.await.map_err(later)?;
            let now = now.map_err(|e| {
                // Never an empty or partial list in place of the real one.
                Failure::Tell(Answer::Unavailable(e))
            })?;
            let old = before.as_ref();
            let same =
                |name: &String, place: &_| old.is_some_and(|old| old.get(name) == Some(place));
            let changed: Known = now
                .iter()
                .filter(|(name, place)| !same(name, place))
                .map(|(name, place)| (name.clone(), place.clone()))
                .collect();
            let gone: Vec<_> = old
                .into_iter()
                .flat_map(|old| old.keys())
                .filter(|name| !now.contains_key(*name))
                .cloned()
                .collect();
            *known = Some(now);
            let nothing = before.is_some() && changed.is_empty() && gone.is_empty();
            if !nothing || started.elapsed() >= WATCH {
                let answer = Answer::Graphs {
                    instance: self.pair.instance.clone(),
                    complete: before.is_none(),
                    changed,
                    gone,
                };
                return Ok(connection.say(&answer).await?);
            }
            tokio::time::sleep(LOOK).await;
        }
    }

    async fn definitions(&self, connection: &mut Connection, have: String) -> Result<(), Failure> {
        let (data_dir, policy) = (self.data_dir.clone(), self.policy.clone());
        let read =
            tokio::task::spawn_blocking(move || Definitions::read(&data_dir, policy.as_deref()));
        let mut all = connection
            .while_working(read)
            .await?
            .map_err(later)?
            .map_err(later)?;
        if all.digest == have {
            all = Definitions {
                digest: have,
                ..Definitions::default()
            };
        }
        Ok(connection.say(&Answer::Definitions(all)).await?)
    }

    async fn pull(
        &self,
        connection: &mut Connection,
        graph: &str,
        identity: String,
        after: u64,
    ) -> Result<(), Failure> {
        let read = move |database: &brainwire_store::db::Database| {
            database.read_log(&identity, after, PAGE)
        };
        let page = self.with(connection, graph, read).await?;
        if page.records.iter().any(|r| r.len() as u64 > MAX_RECORD) {
            let why = "one commit is larger than the link carries";
            return Err(Failure::Tell(Answer::SeedAgain(why.into())));
        }
        let head = Answer::Page {
            identity: page.identity,
            families: page.families,
            latest: page.latest,
            sizes: page.records.iter().map(|r| r.len() as u64).collect(),
        };
        connection.say(&head).await?;
        for record in page.records {
            connection.give(&record).await?;
        }
        Ok(())
    }

    fn space(&self) -> bool {
        brainwire_store::db::volume_bytes(&self.data_dir)
            .is_none_or(|(free, _)| free >= self.min_free)
    }

    async fn seed(&self, connection: &mut Connection, graph: &str) -> Result<(), Failure> {
        let Ok(_place) = self.seeds.try_acquire() else {
            return Err(later("other graphs are being copied"));
        };
        // A checkpoint keeps files that compactions would give back.
        if !self.space() {
            return Err(later("the primary's disk is nearly full"));
        }
        let parent = self.data_dir.join(SEEDS_DIR);
        std::fs::create_dir_all(&parent).map_err(later)?;
        let remove = Remove(parent.join(uuid::Uuid::new_v4().to_string()));
        let to = remove.0.clone();
        let copy = move |database: &brainwire_store::db::Database| database.seed(&to);
        let identity = self.with(connection, graph, copy).await?;
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&remove.0).map_err(later)? {
            let entry = entry.map_err(later)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            files.push((name, entry.metadata().map_err(later)?.len()));
        }
        eprintln!("standby: copying graph {graph} to the other side");
        let head = Answer::Seed {
            identity,
            files: files.clone(),
        };
        connection.say(&head).await?;
        let mut digests = BTreeMap::new();
        let broken = |_| Failure::Link(LinkError::Transport(TransportError::Unreachable));
        for (name, size) in files {
            let file = tokio::fs::File::open(remove.0.join(&name)).await;
            let (mut file, mut hash) = (file.map_err(broken)?.take(size), Sha256::new());
            let (mut left, mut buffer) = (size, vec![0; 1 << 20]);
            while left > 0 {
                let read = file.read(&mut buffer).await.map_err(broken)?;
                // The other side is told by the end of the connection, and asks again.
                if read == 0 || !self.space() {
                    return Err(Failure::Link(LinkError::Transport(
                        TransportError::Overloaded,
                    )));
                }
                hash.update(&buffer[..read]);
                connection.give(&buffer[..read]).await?;
                left -= read as u64;
            }
            digests.insert(name, format!("{:x}", hash.finalize()));
        }
        connection.say(&Answer::Digests(digests)).await?;
        self.lock().seeds += 1;
        Ok(())
    }

    async fn check(
        &self,
        connection: &mut Connection,
        graph: &str,
        from: Place,
    ) -> Result<(), Failure> {
        let read =
            move |database: &brainwire_store::db::Database| Ok(database.check_rows(&from, PAGE)?);
        let checked = self.with(connection, graph, read).await?;
        let answer = Answer::Checked {
            sequence: checked.sequence,
            next: checked.next,
            rows: checked.rows,
            bytes: checked.bytes,
            hash: checked.hash,
        };
        Ok(connection.say(&answer).await?)
    }
}
