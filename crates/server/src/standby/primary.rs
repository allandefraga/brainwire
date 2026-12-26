//! The primary's side: it answers what the standby asks, and no commit waits for that.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use brainwire_replication::link::{Connection, LinkError};
use brainwire_replication::network::TransportError;
use brainwire_store::standby::{Place, StandbyError};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use super::*;
use crate::databases::Databases;

/// How often a waiting `Watch` looks for new commits. ponytail: a poll; have the committer tell
/// if 20 ms of lag or a scan of a very long list of graphs ever matters.
const LOOK: Duration = Duration::from_millis(20);
const WATCH: Duration = Duration::from_secs(1);
/// Copies for new followers being read at once.
const SEEDS: usize = 2;

type Known = BTreeMap<String, Option<(String, u64)>>;

pub(crate) struct Primary {
    databases: Weak<Databases>,
    data_dir: PathBuf,
    instance: String,
    min_free: u64,
    seeds: Semaphore,
    status: Mutex<Status>,
    complained: Mutex<Option<Instant>>,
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

/// Before the graphs open: what this directory is.
pub(crate) fn prepare(data_dir: &Path, config: &StandbyConfig) -> Result<String, String> {
    let marker = claim_directory(data_dir, config)?;
    marker
        .instance
        .ok_or("the primary's directory has no instance".into())
}

impl Primary {
    pub(crate) fn start(
        config: &StandbyConfig,
        listener: TcpListener,
        databases: &Arc<Databases>,
        data_dir: &Path,
        instance: String,
    ) -> Result<Arc<Self>, String> {
        let link = Arc::new(config.link()?);
        let primary = Arc::new(Primary {
            databases: Arc::downgrade(databases),
            data_dir: data_dir.to_owned(),
            instance,
            min_free: config.min_free.0,
            seeds: Semaphore::new(SEEDS),
            status: Mutex::new(Status {
                role: Some(Role::Primary),
                release: RELEASE.into(),
                ..Status::default()
            }),
            complained: Mutex::default(),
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
        Ok(primary)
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
                    instance: self.instance.clone(),
                    complete: before.is_none(),
                    changed,
                    gone,
                };
                return Ok(connection.say(&answer).await?);
            }
            tokio::time::sleep(LOOK).await;
        }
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
