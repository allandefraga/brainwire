//! The standby's side: it asks for everything itself, one task per graph, and keeps each copy as
//! a [`Follower`]. A graph that fails waits and tries again; the others do not notice.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use brainwire_replication::link::{Connection, LinkError, LinkSettings, FRAME_DEADLINE};
use brainwire_replication::network::TransportError;
use brainwire_store::db::Resources;
use brainwire_store::standby::{Checked, Follower, LogPage, Place, StandbyError};
use tokio::sync::{Notify, Semaphore, SemaphorePermit};
use tokio::task::{spawn_blocking, JoinSet};

use super::*;
use crate::databases::DROPPED;

const RETRY_FIRST: Duration = Duration::from_millis(200);
const RETRY_LAST: Duration = Duration::from_secs(30);
/// Graphs that ask at once, each for a page, and graphs copied at once.
const PULLS: usize = 8;
const SEEDS: usize = 2;
/// How often the definitions of virtual graphs are compared.
const DEFINITIONS_EVERY: Duration = Duration::from_secs(5);
/// Sequences the primary was seen at that a copy did not reach yet. ponytail: when there are
/// more, every second one goes, and the lag of that graph gets coarser.
const SEEN: usize = 256;

/// The running standby. Dropping it stops the tasks; see [`Standby::stop`].
pub(crate) struct Standby {
    pub shared: Arc<Shared>,
    tasks: JoinSet<()>,
}

pub(crate) struct Shared {
    link: LinkSettings,
    data_dir: PathBuf,
    resources: Arc<Resources>,
    min_free: u64,
    marker: Mutex<Marker>,
    graphs: Mutex<BTreeMap<String, Arc<Graph>>>,
    /// Connections that wait for the next question, and since when.
    idle: Mutex<Vec<(Instant, Connection)>>,
    pulls: Semaphore,
    seeds: Semaphore,
    connected: tokio::sync::watch::Sender<bool>,
    status: Mutex<Status>,
    checked_bytes: AtomicU64,
    /// One for each open copy, to wait for at the end.
    open: Arc<()>,
    spawn: tokio::sync::mpsc::UnboundedSender<(String, Arc<Graph>)>,
    /// Neither a second server nor a promotion uses the directory meanwhile.
    _held: std::fs::File,
}

/// What the primary says of a graph.
#[derive(Clone, PartialEq, Eq)]
enum Target {
    /// Nothing yet, or that it cannot be read now.
    Unknown,
    At(String, u64),
    Gone,
}

struct Graph {
    state: Mutex<State>,
    wake: Notify,
    /// The next stretch of content is to be compared.
    check: AtomicBool,
}

struct State {
    target: Target,
    seen: VecDeque<(u64, u64)>,
    shown: GraphStatus,
    /// The sequence at which the whole content was last found equal.
    equal_at: Option<u64>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
    /// The copy holds `sequence`, of the primary's present history.
    fn holds(&mut self, sequence: u64) {
        self.shown.sequence = sequence;
        while self.seen.front().is_some_and(|(_, at)| *at <= sequence) {
            let (when, _) = self.seen.pop_front().expect("just seen");
            self.shown.holds_until_ms = self.shown.holds_until_ms.max(Some(when));
        }
    }

    fn follows(&mut self) {
        self.shown.state = "following".into();
        self.shown.stale = None;
        self.shown.error = None;
    }

    /// The primary was at `latest`, or later, when it was asked at `when`.
    fn sees(&mut self, when: u64, latest: u64) {
        self.shown.latest = latest;
        match self.seen.back_mut() {
            Some(last) if last.1 == latest => last.0 = when,
            _ => self.seen.push_back((when, latest)),
        }
        if self.seen.len() > SEEN {
            let mut keep = false;
            self.seen.retain(|_| {
                keep = !keep;
                keep
            });
        }
    }
}

#[derive(Debug)]
enum Trouble {
    Link(LinkError),
    /// The copy cannot go on.
    SeedAgain(String),
    /// Anything that may pass.
    Later(String),
}

impl From<LinkError> for Trouble {
    fn from(error: LinkError) -> Self {
        Trouble::Link(error)
    }
}

impl From<StandbyError> for Trouble {
    fn from(error: StandbyError) -> Self {
        match error {
            StandbyError::SeedAgain(why) => Trouble::SeedAgain(why.into()),
            StandbyError::Store(e) => Trouble::Later(e.to_string()),
        }
    }
}

fn later(why: impl ToString) -> Trouble {
    Trouble::Later(why.to_string())
}

const NONSENSE: Trouble = Trouble::Link(LinkError::Transport(TransportError::Protocol));

/// A copy that is open, counted.
struct Copy(Follower, #[allow(dead_code)] Arc<()>);

/// Work on the copy off the async threads. It comes back only if all went well: after an error it
/// is closed, and what is on disk decides.
async fn on<T: Send + 'static>(
    held: &mut Option<Copy>,
    work: impl FnOnce(&mut Follower) -> Result<T, StandbyError> + Send + 'static,
) -> Result<T, Trouble> {
    let mut copy = held.take().ok_or_else(|| later("the copy is closed"))?;
    let done = spawn_blocking(move || work(&mut copy.0).map(|done| (copy, done)));
    let (copy, done) = done.await.map_err(later)??;
    *held = Some(copy);
    Ok(done)
}

/// A place among the graphs that ask, and a connection; the connection is kept for the next one
/// only when its last answer was read to the end.
struct Lease<'a> {
    connection: Option<Connection>,
    shared: &'a Shared,
    _place: SemaphorePermit<'a>,
}

impl Lease<'_> {
    async fn ask(&mut self, ask: &Ask) -> Result<Answer, Trouble> {
        let connection = self.connection.as_mut().expect("leased");
        connection.say(ask).await?;
        match connection.hear(MAX_ANSWER).await? {
            Answer::SeedAgain(why) => Err(Trouble::SeedAgain(why)),
            Answer::Unavailable(why) => Err(Trouble::Later(why)),
            answer => Ok(answer),
        }
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            lock(&self.shared.idle).push((Instant::now(), connection));
        }
    }
}

fn number(release: &str) -> Option<[u64; 3]> {
    let mut parts = release
        .split(['-', '+'])
        .next()?
        .split('.')
        .map(|n| n.parse().ok());
    Some([parts.next()??, parts.next()??, parts.next()??])
}

impl Shared {
    /// Whether this copy may follow a primary at a later epoch: only while it holds nothing yet.
    fn join(&self, epoch: u64) -> Result<(), Trouble> {
        let mut marker = lock(&self.marker);
        if marker.instance.is_some() || !lock(&self.graphs).is_empty() {
            return Err(later(format!(
                "the primary was promoted (epoch {epoch}, this copy is at {}): its history is \
                 another one. Start this standby with an empty directory",
                marker.epoch
            )));
        }
        let before = std::mem::replace(&mut marker.epoch, epoch);
        write_marker(&self.data_dir, &marker).map_err(|e| {
            marker.epoch = before;
            Trouble::Later(e)
        })?;
        self.link.join(epoch);
        Ok(())
    }

    async fn call(&self) -> Result<Connection, Trouble> {
        let connection = match self.link.call(RELEASE).await {
            Err(LinkError::Epoch { theirs, ours }) if theirs > ours => {
                let connection = self.link.call_at(theirs, RELEASE).await?;
                self.join(theirs)?;
                connection
            }
            connection => connection?,
        };
        // A newer primary may write what this release cannot read.
        if number(&connection.release).is_none_or(|theirs| Some(theirs) > number(RELEASE)) {
            return Err(later(format!(
                "the primary runs {}, this standby {RELEASE}: upgrade the standby first",
                connection.release
            )));
        }
        Ok(connection)
    }

    async fn lease<'a>(&'a self, places: &'a Semaphore) -> Result<Lease<'a>, Trouble> {
        let _place = places.acquire().await.map_err(later)?;
        let idle = {
            let mut idle = lock(&self.idle);
            // The primary closes those that ask nothing for longer.
            idle.retain(|(since, _)| since.elapsed() < FRAME_DEADLINE / 2);
            idle.pop()
        };
        let connection = match idle {
            Some((_, connection)) => connection,
            None => self.call().await?,
        };
        Ok(Lease {
            connection: Some(connection),
            shared: self,
            _place,
        })
    }

    pub(super) fn status(&self) -> Status {
        let mut status = lock(&self.status).clone();
        status.written_ms = now_ms();
        status.connected = *self.connected.borrow();
        status.epoch = lock(&self.marker).epoch;
        status.checked_bytes = self.checked_bytes.load(Relaxed);
        let graphs = lock(&self.graphs);
        let shown = |(name, graph): (&String, &Arc<Graph>)| {
            (name.clone(), lock(&graph.state).shown.clone())
        };
        status.graphs = graphs.iter().map(shown).collect();
        status
    }

    fn graph(&self, name: &str, shown: GraphStatus) -> Arc<Graph> {
        let mut graphs = lock(&self.graphs);
        if let Some(graph) = graphs.get(name) {
            return graph.clone();
        }
        let graph = Arc::new(Graph {
            state: Mutex::new(State {
                target: Target::Unknown,
                seen: VecDeque::new(),
                shown,
                equal_at: None,
            }),
            wake: Notify::new(),
            check: AtomicBool::new(false),
        });
        graphs.insert(name.to_owned(), graph.clone());
        let _ = self.spawn.send((name.to_owned(), graph.clone()));
        graph
    }

    /// Keep to the primary this directory belongs to.
    fn know(&self, instance: &str) -> Result<(), Trouble> {
        let mut marker = lock(&self.marker);
        match &marker.instance {
            Some(known) if known == instance => Ok(()),
            Some(_) => Err(later(
                "the primary's data directory is not the one this standby copied from; nothing \
                 was changed. If that is meant, start the standby with an empty directory",
            )),
            None => {
                marker.instance = Some(instance.to_owned());
                let written = write_marker(&self.data_dir, &marker);
                if written.is_err() {
                    marker.instance = None;
                }
                written.map_err(Trouble::Later)
            }
        }
    }

    async fn watch(&self, retry: &mut Duration) -> Result<(), Trouble> {
        let mut connection = self.call().await?;
        lock(&self.status)
            .peer_release
            .clone_from(&connection.release);
        let (mut have, mut compared) = (String::new(), None::<Instant>);
        loop {
            // After `know`: definitions of another primary's directory change nothing here.
            if compared.is_some_and(|at| at.elapsed() >= DEFINITIONS_EVERY) {
                have = self.definitions(&mut connection, have).await?;
                compared = Some(Instant::now());
            }
            let asked = now_ms();
            connection.say(&Ask::Watch).await?;
            let answer = connection.hear(MAX_ANSWER).await?;
            let (instance, complete, changed, gone) = match answer {
                Answer::Graphs {
                    instance,
                    complete,
                    changed,
                    gone,
                } => (instance, complete, changed, gone),
                Answer::Unavailable(why) => return Err(Trouble::Later(why)),
                _ => return Err(NONSENSE),
            };
            // These become paths.
            if !changed
                .keys()
                .chain(&gone)
                .all(|name| crate::databases::valid_name(name))
            {
                return Err(NONSENSE);
            }
            self.know(&instance)?;
            if compared.is_none() {
                have = self.definitions(&mut connection, have).await?;
                compared = Some(Instant::now());
            }
            for name in changed.keys() {
                self.graph(name, GraphStatus::default());
            }
            let graphs = lock(&self.graphs).clone();
            for (name, graph) in graphs {
                let mut state = lock(&graph.state);
                let target = match changed.get(&name) {
                    Some(None) => Target::Unknown,
                    Some(Some((identity, latest))) => Target::At(identity.clone(), *latest),
                    None if complete || gone.contains(&name) => Target::Gone,
                    None => state.target.clone(),
                };
                if let Target::At(identity, latest) = &target {
                    if !matches!(&state.target, Target::At(old, _) if old == identity) {
                        state.seen.clear();
                    }
                    state.sees(asked, *latest);
                    // A copy that is to be replaced holds another history: no lag to show.
                    if state.target == target && state.shown.stale.is_none() {
                        let sequence = state.shown.sequence;
                        state.holds(sequence);
                    }
                }
                if state.target != target {
                    state.target = target;
                    graph.wake.notify_one();
                }
            }
            {
                let mut status = lock(&self.status);
                status.contact_ms = Some(asked);
                status.error = None;
            }
            *retry = RETRY_FIRST;
            if !self.connected.send_replace(true) {
                eprintln!("standby: connected, release {}", connection.release);
            }
        }
    }

    /// Take over the primary's definitions of virtual graphs if they are not those of the digest
    /// `have`; the digest of what is here now.
    async fn definitions(
        &self,
        connection: &mut Connection,
        have: String,
    ) -> Result<String, Trouble> {
        let ask = Ask::Definitions { have: have.clone() };
        connection.say(&ask).await?;
        let mut all = match connection.hear(MAX_ANSWER).await? {
            Answer::Definitions(all) => all,
            // The graphs go on without them.
            Answer::Unavailable(why) => {
                lock(&self.status).left_out = [("(all of them)".to_owned(), why)].into();
                return Ok(String::new());
            }
            _ => return Err(NONSENSE),
        };
        if all.digest == have {
            return Ok(have);
        }
        let mut names = all.virtuals.keys().chain(all.hybrids.keys());
        if !names.all(|name| crate::databases::valid_name(name)) {
            return Err(NONSENSE);
        }
        let data_dir = self.data_dir.clone();
        let written =
            spawn_blocking(move || all.write(&data_dir).map(|failed| (all, failed))).await;
        let mut status = lock(&self.status);
        match written.map_err(later)? {
            Ok((all, failed)) => {
                if status.left_out != all.left_out {
                    for (name, why) in &all.left_out {
                        eprintln!("standby: definition of virtual graph {name} not copied: {why}");
                    }
                }
                status.left_out = all.left_out;
                status.policy = all.policy;
                // A digest that is not kept is asked for again, and what failed is retried.
                Ok(if failed { String::new() } else { all.digest })
            }
            Err(why) => {
                eprintln!("standby: definitions of virtual graphs: {why}");
                status.left_out = [("(all of them)".to_owned(), why)].into();
                Ok(String::new())
            }
        }
    }

    async fn page(&self, name: &str, follower: &Follower) -> Result<LogPage, Trouble> {
        let mut lease = self.lease(&self.pulls).await?;
        let ask = Ask::Pull {
            graph: name.to_owned(),
            identity: follower.identity().to_owned(),
            after: follower.sequence(),
        };
        let answered = lease.ask(&ask).await;
        if !matches!(answered, Ok(Answer::Page { .. })) {
            if !matches!(answered, Err(Trouble::SeedAgain(_) | Trouble::Later(_))) {
                lease.connection = None;
            }
            return Err(answered.err().unwrap_or(NONSENSE));
        }
        let Ok(Answer::Page {
            identity,
            families,
            latest,
            sizes,
        }) = answered
        else {
            unreachable!()
        };
        // Not kept if this is not read to its end.
        let mut connection = lease.connection.take().expect("leased");
        let whole = sizes
            .iter()
            .try_fold(0u64, |sum, size| sum.checked_add(*size));
        if whole.is_none_or(|whole| whole > PAGE as u64 + MAX_RECORD) {
            return Err(NONSENSE);
        }
        let mut records = Vec::with_capacity(sizes.len());
        for size in sizes {
            let mut record = Vec::new();
            while (record.len() as u64) < size {
                record.extend(connection.take(size - record.len() as u64).await?);
            }
            records.push(record);
        }
        lease.connection = Some(connection);
        Ok(LogPage {
            follows: follower.identity().to_owned(),
            identity,
            families,
            latest,
            records,
        })
    }

    async fn seed(
        &self,
        name: &str,
        graph: &Graph,
        held: &mut Option<Copy>,
        why: &str,
    ) -> Result<(), Trouble> {
        let path = self.data_dir.join(name);
        if path.symlink_metadata().is_ok() && !Follower::is_at(&path) {
            return Err(later(format!(
                "{} is not a copy that follows; it is not replaced",
                path.display()
            )));
        }
        let _place = self.seeds.acquire().await.map_err(later)?;
        lock(&graph.state).shown.state = "copying".into();
        let mut connection = self.call().await?;
        let ask = Ask::Seed {
            graph: name.to_owned(),
        };
        connection.say(&ask).await?;
        let (identity, files) = match connection.hear(MAX_ANSWER).await? {
            Answer::Seed { identity, files } => (identity, files),
            Answer::Unavailable(why) | Answer::SeedAgain(why) => return Err(Trouble::Later(why)),
            _ => return Err(NONSENSE),
        };
        eprintln!("standby: copying graph {name}: {why}");
        // A file name from the wire: one plain component, and none that this side gives meaning.
        let plain = |name: &str| {
            !name.starts_with(['.', '-'])
                && !name.starts_with("standby.")
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        };
        let whole = files
            .iter()
            .try_fold(0u64, |sum, (_, size)| sum.checked_add(*size));
        let Some(whole) = whole.filter(|_| files.iter().all(|(name, _)| plain(name))) else {
            return Err(NONSENSE);
        };
        let free = brainwire_store::db::volume_bytes(&self.data_dir);
        if free.is_some_and(|(free, _)| free < whole.saturating_add(self.min_free)) {
            return Err(later(format!(
                "a new copy needs {} MiB beside the present one and {} MiB left free",
                whole >> 20,
                self.min_free >> 20
            )));
        }
        let seed = self.data_dir.join(format!("{ARRIVING}{name}"));
        match tokio::fs::remove_dir_all(&seed).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(later(e)),
            _ => {}
        }
        tokio::fs::create_dir(&seed).await.map_err(later)?;
        for (file, size) in &files {
            let mut to = tokio::fs::File::create(seed.join(file))
                .await
                .map_err(later)?;
            let mut left = *size;
            while left > 0 {
                let part = connection.take(left).await?;
                left -= part.len() as u64;
                tokio::io::AsyncWriteExt::write_all(&mut to, &part)
                    .await
                    .map_err(later)?;
            }
            tokio::io::AsyncWriteExt::flush(&mut to)
                .await
                .map_err(later)?;
        }
        let Answer::Digests(mut digests) = connection.hear(MAX_ANSWER).await? else {
            return Err(NONSENSE);
        };
        let files: Option<BTreeMap<_, _>> = files
            .into_iter()
            .map(|(file, size)| digests.remove(&file).map(|digest| (file, (size, digest))))
            .collect();
        let files = files.ok_or(NONSENSE)?;
        let old = held.take();
        let install = move || {
            let (old, _open) = old.map(|Copy(old, open)| (old, open)).unzip();
            Follower::install(&seed, &identity, &files, &path, old)
        };
        spawn_blocking(install).await.map_err(later)??;
        lock(&self.status).seeds += 1;
        let mut state = lock(&graph.state);
        state.equal_at = None;
        state.shown.stale = None;
        Ok(())
    }

    /// Bring the copy to the primary's sequence, or to `until`.
    async fn pull(
        &self,
        name: &str,
        graph: &Graph,
        held: &mut Option<Copy>,
        until: Option<u64>,
    ) -> Result<u64, Trouble> {
        let follower = &held.as_ref().ok_or_else(|| later("the copy is closed"))?.0;
        let mut page = self.page(name, follower).await?;
        if let Some(until) = until {
            page.up_to(until);
        }
        // An identity that is news here is news to `watch` too; until then nothing is held.
        let sequence = on(held, move |follower| follower.apply(&page)).await?;
        lock(&graph.state).holds(sequence);
        Ok(sequence)
    }

    /// Compare the next stretch of content with the primary's at one sequence.
    async fn check(
        &self,
        name: &str,
        graph: &Graph,
        held: &mut Option<Copy>,
        check: &mut (Place, u64),
    ) -> Result<(), Trouble> {
        let ask = Ask::Check {
            graph: name.to_owned(),
            from: check.0.clone(),
        };
        let answered = {
            let mut lease = self.lease(&self.pulls).await?;
            let answered = lease.ask(&ask).await;
            if !matches!(
                answered,
                Ok(Answer::Checked { .. }) | Err(Trouble::SeedAgain(_) | Trouble::Later(_))
            ) {
                lease.connection = None;
            }
            answered?
        };
        let Answer::Checked {
            sequence,
            next,
            rows,
            bytes,
            hash,
        } = answered
        else {
            return Err(NONSENSE);
        };
        let checked = Checked {
            sequence,
            next: next.clone(),
            rows,
            bytes,
            hash,
        };
        while held
            .as_ref()
            .is_some_and(|copy| copy.0.sequence() < sequence)
        {
            self.pull(name, graph, held, Some(sequence)).await?;
        }
        if check.0 == Place::default() {
            check.1 = sequence;
        }
        let from = check.0.clone();
        let agrees = on(held, move |follower| {
            let agrees = follower.agrees(&from, &checked)?;
            if !agrees {
                follower.distrust()?;
            }
            Ok(agrees)
        });
        if !agrees.await? {
            // Nothing more is written to it, also when the new copy has to wait.
            *held = None;
            lock(&self.status).mismatches += 1;
            let family = &check.0 .0;
            eprintln!("standby: DIFFERENCE: graph {name} at sequence {sequence}, from family {family:?}: the copy does not hold what the primary holds. Copying it again; check both disks");
            *check = Default::default();
            return Err(Trouble::SeedAgain(
                "its content differs from the primary's".into(),
            ));
        }
        self.checked_bytes.fetch_add(bytes, Relaxed);
        match next {
            Some(next) => check.0 = next,
            None => {
                lock(&graph.state).equal_at = Some(check.1);
                check.0 = Default::default();
            }
        }
        Ok(())
    }

    /// The next thing to do for a graph; whether there may be more.
    async fn step(
        &self,
        name: &str,
        graph: &Graph,
        held: &mut Option<Copy>,
        check: &mut (Place, u64),
    ) -> Result<bool, Trouble> {
        let target = lock(&graph.state).target.clone();
        let Target::At(identity, latest) = target else {
            lock(&graph.state).shown.state = "waiting".into();
            return Ok(false);
        };
        if held.is_none() {
            let (path, resources) = (self.data_dir.join(name), self.resources.clone());
            if path.symlink_metadata().is_err() {
                return Err(Trouble::SeedAgain("new".into()));
            }
            let open = self.open.clone();
            let opened =
                spawn_blocking(move || Follower::open(&path, &resources).map(|f| Copy(f, open)));
            let copy = opened.await.map_err(later)??;
            lock(&graph.state).shown.sequence = copy.0.sequence();
            *held = Some(copy);
        }
        let follower = &held.as_ref().expect("open").0;
        if follower.identity() != identity || follower.sequence() < latest {
            self.pull(name, graph, held, None).await?;
            if held
                .as_ref()
                .is_some_and(|copy| copy.0.sequence() >= latest)
            {
                // `watch` tells when there is more, also of an identity this one learned first.
                lock(&graph.state).follows();
                return Ok(graph.check.load(Relaxed));
            }
        } else if graph.check.swap(false, Relaxed) {
            self.check(name, graph, held, check).await?;
        } else {
            let mut state = lock(&graph.state);
            state.holds(latest);
            state.follows();
            return Ok(false);
        }
        lock(&graph.state).follows();
        Ok(true)
    }

    async fn follow(self: Arc<Self>, name: String, graph: Arc<Graph>) {
        let (mut held, mut check) = (None, <(Place, u64)>::default());
        let (mut retry, mut seeded) = (RETRY_FIRST, None::<Instant>);
        let mut connected = self.connected.subscribe();
        loop {
            if lock(&graph.state).target == Target::Gone {
                match self.remove(&name, &graph, &mut held).await {
                    Ok(true) => return,
                    Ok(false) => continue,
                    Err(why) => self.show(&name, &graph, why),
                }
                tokio::time::sleep(RETRY_LAST).await;
                continue;
            }
            if connected.wait_for(|connected| *connected).await.is_err() {
                return;
            }
            let mut done = self.step(&name, &graph, &mut held, &mut check).await;
            if let Err(Trouble::SeedAgain(why)) = &done {
                if self.data_dir.join(&name).symlink_metadata().is_ok() {
                    lock(&graph.state).shown.stale = Some(why.clone());
                }
                // One that is told so again and again must not copy without a pause.
                let pause = seeded.map_or(Duration::ZERO, |at| {
                    (RETRY_LAST / 3).saturating_sub(at.elapsed())
                });
                tokio::time::sleep(pause).await;
                done = self
                    .seed(&name, &graph, &mut held, why)
                    .await
                    .map(|()| true);
                seeded = Some(Instant::now());
                check = Default::default();
            }
            match done {
                Ok(true) => retry = RETRY_FIRST,
                Ok(false) => graph.wake.notified().await,
                Err(trouble) => {
                    let why = match trouble {
                        Trouble::Link(e) => e.to_string(),
                        Trouble::SeedAgain(why) | Trouble::Later(why) => why,
                    };
                    self.show(&name, &graph, why);
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(RETRY_LAST);
                }
            }
        }
    }

    /// Each reason is logged once in a row.
    fn show(&self, name: &str, graph: &Graph, why: String) {
        let mut state = lock(&graph.state);
        state.shown.state = "failing".into();
        if state.shown.error.as_ref() != Some(&why) {
            eprintln!("standby: graph {name}: {why}");
            state.shown.error = Some(why);
        }
    }

    /// The primary dropped the graph. False if there is one of that name again.
    async fn remove(
        &self,
        name: &str,
        graph: &Graph,
        held: &mut Option<Copy>,
    ) -> Result<bool, String> {
        let (path, old) = (self.data_dir.join(name), held.take());
        let gone = self.data_dir.join(format!("{DROPPED}{name}"));
        let remove = move || {
            let (old, _open) = old.map(|Copy(old, open)| (old, open)).unzip();
            match path.symlink_metadata() {
                Ok(_) => Follower::remove(&path, old, &gone),
                Err(_) => Ok(()),
            }
        };
        let removed = spawn_blocking(remove).await.map_err(|e| e.to_string())?;
        removed.map_err(|e| e.to_string())?;
        let mut graphs = lock(&self.graphs);
        let mut state = lock(&graph.state);
        state.shown = GraphStatus::default();
        state.equal_at = None;
        if state.target != Target::Gone {
            return Ok(false);
        }
        drop(state);
        graphs.remove(name);
        eprintln!("standby: graph {name} was dropped on the primary; its copy is gone too");
        Ok(true)
    }

    /// Ask for one comparison after another, graph by graph, at the configured rate.
    async fn checks(self: Arc<Self>, mib_per_sec: u32) {
        let pace = Duration::from_secs_f64((PAGE >> 20) as f64 / f64::from(mib_per_sec));
        let mut last = String::new();
        loop {
            tokio::time::sleep(pace).await;
            let graphs = lock(&self.graphs).clone();
            let due = |graph: &Arc<Graph>| {
                let state = lock(&graph.state);
                state.shown.state == "following" && state.equal_at != Some(state.shown.sequence)
            };
            let after = graphs
                .range(last.clone() + "\0"..)
                .chain(graphs.range(..=last.clone()));
            if let Some((name, graph)) = after.into_iter().find(|(_, graph)| due(graph)) {
                last.clone_from(name);
                graph.check.store(true, Relaxed);
                graph.wake.notify_one();
            }
        }
    }
}

impl Standby {
    pub(crate) fn start(
        config: &StandbyConfig,
        data_dir: &Path,
        resources: Resources,
    ) -> Result<Self, String> {
        let held = hold(data_dir)?;
        let marker = claim_directory(data_dir, config)?;
        let link = config.link(marker.epoch)?;
        let mut copies = Vec::new();
        for entry in std::fs::read_dir(data_dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(DROPPED) || name.starts_with(ARRIVING) {
                std::fs::remove_dir_all(entry.path())
                    .map_err(|e| format!("cannot remove {name}: {e}"))?;
            }
        }
        copies.extend(stored(data_dir)?);
        let before = read_status(data_dir).unwrap_or_default();
        let (spawn, mut spawned) = tokio::sync::mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            link,
            data_dir: data_dir.to_owned(),
            resources: Arc::new(resources),
            min_free: config.min_free.0,
            marker: Mutex::new(marker),
            graphs: Mutex::default(),
            idle: Mutex::default(),
            pulls: Semaphore::new(PULLS),
            seeds: Semaphore::new(SEEDS),
            connected: tokio::sync::watch::channel(false).0,
            status: Mutex::new(Status {
                role: Some(Role::Standby),
                release: RELEASE.into(),
                contact_ms: before.contact_ms,
                left_out: before.left_out,
                policy: before.policy,
                ..Status::default()
            }),
            checked_bytes: AtomicU64::new(0),
            open: Arc::new(()),
            spawn,
            _held: held,
        });
        for name in copies {
            // How old it is counts from before this start.
            let shown = GraphStatus {
                state: "waiting".into(),
                error: None,
                ..before.graphs.get(&name).cloned().unwrap_or_default()
            };
            shared.graph(&name, shown);
        }
        let mut tasks = JoinSet::new();
        let this = shared.clone();
        tasks.spawn(async move {
            let mut graphs = JoinSet::new();
            loop {
                tokio::select! {
                    Some((name, graph)) = spawned.recv() => {
                        graphs.spawn(this.clone().follow(name, graph));
                    }
                    Some(_) = graphs.join_next(), if !graphs.is_empty() => {}
                    else => return,
                }
            }
        });
        let this = shared.clone();
        tasks.spawn(async move {
            let mut retry = RETRY_FIRST;
            loop {
                let trouble = match this.watch(&mut retry).await {
                    Err(Trouble::Link(e)) => e.to_string(),
                    Err(Trouble::Later(why) | Trouble::SeedAgain(why)) => why,
                    Ok(()) => continue,
                };
                this.connected.send_replace(false);
                lock(&this.idle).clear();
                {
                    let mut status = lock(&this.status);
                    if status.error.as_ref() != Some(&trouble) {
                        eprintln!("standby: no connection to the primary: {trouble}");
                        status.error = Some(trouble);
                    }
                }
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(RETRY_LAST);
            }
        });
        let this = shared.clone();
        tasks.spawn(async move {
            loop {
                let status = this.status();
                let to = this.data_dir.clone();
                let _ = spawn_blocking(move || write_status(&to, &status)).await;
                tokio::time::sleep(STATUS_EVERY).await;
            }
        });
        if config.check_mib_per_sec > 0 {
            tasks.spawn(shared.clone().checks(config.check_mib_per_sec));
        }
        Ok(Standby { shared, tasks })
    }

    /// Stop and close every copy: RocksDB must not be open when the process ends. False if one
    /// still works after five seconds.
    pub(crate) async fn stop(mut self) -> bool {
        self.tasks.shutdown().await;
        for _ in 0..500 {
            if Arc::strong_count(&self.shared.open) == 1 {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }
}
