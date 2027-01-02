//! Conservative per-RUN allocation accounting, not a process RSS limit.
//! Scoped read-pipeline temporaries are released; eager operators retain charges.
//! ponytail: pool reservations keep each transaction's high-water estimate until
//! it ends; replace with allocator-aware leases when exact live accounting exists.
use super::fair::{self, Fair};
use super::*;
use std::cell::{Cell, RefCell};
use std::mem::size_of;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
    Arc, Condvar, Mutex, OnceLock,
};
use std::time::{Duration, Instant};

type ProcessRss = Box<
    dyn Fn() -> Option<usize> + Send + Sync + std::panic::RefUnwindSafe + std::panic::UnwindSafe,
>;

/// Queries that wait past this are refused at once: each holds a thread and a connection, and the
/// queries that must finish first need threads too. The workers of one count once, or a few
/// queries that share out their work would fill the line for everybody.
const MAX_WAITERS: usize = 128;
/// Release of RSS or of the shared input ledger notifies nobody, so waiters look again.
const WAIT_POLL: Duration = Duration::from_millis(50);
/// What a waiter takes beyond its need when there is room.
const WAIT_STEP: usize = 64 << 10;
/// A query that has this much grows by [`WAIT_STEP`] while the pool is half empty: one that
/// collects a row at a time would otherwise look at the whole process for each.
const GROWS_BY_STEPS: usize = 1 << 20;
/// A coordinator taking over its finished workers looks blocked for a moment.
const STALL_GRACE: Duration = Duration::from_millis(20);
/// When every query waits, one that runs once and holds less than `1 / LIGHT_SHARE` of what the
/// largest of them holds is not the one refused: it would free next to nothing.
const LIGHT_SHARE: usize = 8;
/// Process memory often falls by itself within this time (the block cache shrinks).
const PROCESS_GRACE: Duration = Duration::from_millis(2_500);
/// The same for a query that can start again, while nobody works: two samples of that memory.
const YIELD_GRACE: Duration = Duration::from_millis(200);
/// A query is heavy once it holds more than `1 / HEAVY_SHARE` of the pool.
const HEAVY_SHARE: usize = 8;
/// Heavy autocommit reads that run at once, at least; the light ones keep flowing beside them.
const HEAVY_SLOTS: usize = 2;
/// One slot for each of these in the pool and for every two CPUs, up to `MAX_HEAVY_SLOTS`.
const HEAVY_SLOT_BYTES: usize = 256 << 20;
const MAX_HEAVY_SLOTS: usize = 8;

fn heavy_slots(pool_bytes: usize, cpus: usize) -> usize {
    (pool_bytes / HEAVY_SLOT_BYTES)
        .min(cpus / 2)
        .clamp(HEAVY_SLOTS, MAX_HEAVY_SLOTS)
}
/// Texts remembered as heavy, so the next run waits for its slot before it holds anything.
const HEAVY_TEXTS: usize = 1024;
/// At most one log line about waiting in this time.
const WAIT_LOG: Duration = Duration::from_secs(10);

/// The line of queries waiting for memory (docs/design/2026-12-17-queries-wait-for-memory.md).
#[derive(Default)]
struct Line {
    /// How long one RUN may wait; unset or zero refuses at once.
    patience: OnceLock<Duration>,
    /// By class ([`RUNNING`], [`YIELDING`], [`NEW`]); inside each the older transaction first.
    /// With what the whole RUN of each held when it came.
    places: Mutex<BTreeMap<Place, usize>>,
    waiting: AtomicUsize,
    released: Condvar,
    ages: AtomicU64,
    /// Bytes nobody can release now: held by waiters, by a coordinator blocked on its
    /// workers and by workers that finished before the others.
    parked: AtomicUsize,
    joined: AtomicUsize,
    refused: AtomicUsize,
    millis: AtomicU64,
    longest: AtomicU64,
    /// Waits by what was short, in the order of [`Short`].
    short: [AtomicUsize; 3],
    logged: Mutex<Option<Instant>>,
    heavy: Mutex<Heavy>,
    turned: Condvar,
}
/// Why a query waited.
#[derive(Clone, Copy)]
enum Short {
    Pool,
    Process,
    Heavy,
}
/// The slots of heavy queries and who waits before its text is parsed: whoever waits here holds
/// no query memory, not even its parsed text (see [`IDLE_SHARE`]), so it cannot starve the ones
/// that run.
#[derive(Default)]
struct Heavy {
    running: usize,
    /// By transaction age and ticket: who waits for room only, and who waits for a slot too.
    places: [BTreeMap<(u64, u64), Stand>; 2],
    texts: std::collections::VecDeque<u64>,
    /// What the trees of long query texts hold.
    trees: usize,
}
/// What one of them waits for.
struct Stand {
    since: Instant,
    /// Room in the pool, and how much of it a parsed text keeps.
    need: usize,
    kept: usize,
}
impl Stand {
    /// Whether younger ones may pass this one, for which there is no room. Yes at first, then by
    /// turns that double: the pool empties for it in the end, however long the others run, and
    /// they never wait for much longer than they had already.
    fn lets_pass(&self, grace: Duration) -> bool {
        let turns = self.since.elapsed().as_nanos() / grace.as_nanos().max(1);
        (turns + 1).ilog2().is_multiple_of(2)
    }
}
/// Results of earlier RUNs that a transaction may hold while it waits for a slot: 1/1024 of the
/// pool, so 64 of them leave the two that run 15/16 of it.
const IDLE_SHARE: usize = 1024;
/// The RUN runs once: a later RUN of a transaction that may write, or a row went out.
const ONCE: u8 = 0;
/// It may still start again from nothing.
const MAY_AGAIN: u8 = 1;
/// It gave way: what it does now is thrown away, and no row of it goes out.
const MUST_AGAIN: u8 = 2;
/// One RUN's turn, shared by its workers and output leases.
struct Turn {
    pool: Arc<QueryMemoryPool>,
    /// What all of them hold in the pool.
    bytes: AtomicUsize,
    /// [`ONCE`], [`MAY_AGAIN`] or [`MUST_AGAIN`].
    again: AtomicU8,
    /// Bytes it wanted when it gave way.
    need: AtomicUsize,
    heavy: AtomicBool,
    slot: AtomicBool,
    text: AtomicU64,
    /// What the parsed text holds, and how many wait and cannot give it back meanwhile.
    tree: AtomicUsize,
    tree_waiters: AtomicUsize,
    /// Milliseconds in line, which the execution timeout does not count.
    waited: AtomicU64,
    /// Nanoseconds a long read paused for short statements, which the timeout does not count.
    paused: AtomicU64,
    /// When the RUN began, on the clock of [`Fair`], and whether it may pause.
    began: AtomicU64,
    reads: AtomicBool,
    /// The client's own transaction deadline, which counts everything.
    end: OnceLock<Instant>,
}
impl Turn {
    fn new(pool: &Arc<QueryMemoryPool>) -> Arc<Self> {
        Arc::new(Self {
            pool: Arc::clone(pool),
            bytes: AtomicUsize::new(0),
            again: AtomicU8::new(ONCE),
            need: AtomicUsize::new(0),
            heavy: AtomicBool::new(false),
            slot: AtomicBool::new(false),
            text: AtomicU64::new(0),
            tree: AtomicUsize::new(0),
            tree_waiters: AtomicUsize::new(0),
            waited: AtomicU64::new(0),
            paused: AtomicU64::new(0),
            began: AtomicU64::new(pool.fair.now()),
            reads: AtomicBool::new(false),
            end: OnceLock::new(),
        })
    }
    /// How long before `now`, on the clock of [`Fair`], the RUN began.
    fn ran(&self, now: u64) -> Duration {
        Duration::from_nanos(now.saturating_sub(self.began.load(Ordering::Relaxed)))
    }
    /// Takes a heavy slot if one is free and nobody waits for it. Workers may race here.
    fn take_slot(&self) -> bool {
        let mut heavy = self.pool.line.heavy.lock().expect("heavy queries");
        if self.slot.load(Ordering::Relaxed) {
            return true;
        }
        if heavy.running >= self.pool.heavy_slots || !heavy.places[1].is_empty() {
            return false;
        }
        heavy.running += 1;
        self.slot.store(true, Ordering::Relaxed);
        true
    }
    fn release_slot(&self) {
        let mut heavy = self.pool.line.heavy.lock().expect("heavy queries");
        if self.slot.swap(false, Ordering::Relaxed) {
            heavy.running -= 1;
            drop(heavy);
            self.pool.line.turned.notify_all();
        }
    }
    /// False if a row went out meanwhile: the RUN goes on as it is.
    fn give_way(&self, need: usize) -> bool {
        self.need.store(need, Ordering::Relaxed);
        self.again
            .compare_exchange(MAY_AGAIN, MUST_AGAIN, Ordering::AcqRel, Ordering::Acquire)
            .map_or_else(|state| state == MUST_AGAIN, |_| true)
    }
    fn gave_way(&self) -> bool {
        self.again.load(Ordering::Acquire) == MUST_AGAIN
    }
    /// Before `extra` more bytes: a query that becomes heavy needs a slot. Without a free one it
    /// gives way, and starts again when it has one ([`Reservation::start_again`]).
    fn grow(&self, extra: usize) -> Result<(), ExecError> {
        let state = self.again.load(Ordering::Acquire);
        if state == ONCE {
            return Ok(());
        }
        if state == MUST_AGAIN {
            return Err(self.pool.exhausted(extra));
        }
        let total = self.bytes.load(Ordering::Relaxed).saturating_add(extra);
        if total <= self.pool.limit / HEAVY_SHARE {
            return Ok(());
        }
        self.needs_slot(total)
    }
    /// Writes need none: they end soon.
    fn needs_slot(&self, total: usize) -> Result<(), ExecError> {
        if self.again.load(Ordering::Acquire) == ONCE || !self.reads.load(Ordering::Relaxed) {
            return Ok(());
        }
        if !self.heavy.swap(true, Ordering::Relaxed) {
            self.pool
                .line
                .remember(self.text.load(Ordering::Relaxed), true);
        }
        if self.take_slot() || !self.give_way(total) {
            return Ok(());
        }
        Err(self.pool.exhausted(total))
    }
}
impl Drop for Turn {
    fn drop(&mut self) {
        self.release_slot();
    }
}
impl Line {
    fn remember(&self, text: u64, is_heavy: bool) {
        let mut heavy = self.heavy.lock().expect("heavy queries");
        heavy.texts.retain(|known| *known != text);
        if is_heavy {
            if heavy.texts.len() == HEAVY_TEXTS {
                heavy.texts.pop_front();
            }
            heavy.texts.push_back(text);
        }
    }
    /// Counts a finished wait and, now and then, tells the operator about it.
    fn record(&self, started: Instant, refused: bool, short: Short) {
        let millis = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.millis.fetch_add(millis, Ordering::Relaxed);
        self.longest.fetch_max(millis, Ordering::Relaxed);
        self.short[short as usize].fetch_add(1, Ordering::Relaxed);
        if refused {
            self.refused.fetch_add(1, Ordering::Relaxed);
        }
        let mut logged = self.logged.lock().expect("wait log");
        if millis < 1_000 && !refused || logged.is_some_and(|at| at.elapsed() < WAIT_LOG) {
            return;
        }
        *logged = Some(Instant::now());
        let [pool, process, heavy] = self.short.each_ref().map(|n| n.load(Ordering::Relaxed));
        eprintln!(
            "brainwire memory: queries wait for memory since start: waited={} refused={} \
             longest_ms={} reason_query_pool={pool} reason_process_limit={process} \
             reason_heavy_slot={heavy}; more memory or fewer clients shorten the line",
            self.joined.load(Ordering::Relaxed),
            self.refused.load(Ordering::Relaxed),
            self.longest.load(Ordering::Relaxed),
        );
    }
}
/// (class, age of the transaction, ticket)
type Place = (u8, u64, u64);
/// Running, and lost if refused: first in line.
const RUNNING: u8 = 0;
/// Running, and able to start again: the first to give way.
const YIELDING: u8 = 1;
/// Holds nothing yet.
const NEW: u8 = 2;

/// How many queries wait: the workers of one stand side by side.
fn queries(places: &BTreeMap<Place, usize>) -> usize {
    let mut last = None;
    places
        .keys()
        .filter(|place| last.replace((place.0, place.1)) != Some((place.0, place.1)))
        .count()
}

/// Who gives way when every query waits: the youngest that can start again, or else the youngest
/// that is not light beside the largest.
fn gives_way(places: &BTreeMap<Place, usize>) -> Option<Place> {
    let running = || places.range(..(NEW, 0, 0));
    let largest = running().map(|(_, run)| *run).max()?;
    let heavy = |run: usize| run >= largest / LIGHT_SHARE;
    let chosen = running().rfind(|(place, run)| place.0 == YIELDING || heavy(**run));
    chosen.map(|(place, _)| *place)
}

/// What one wait needs to know about its caller.
struct Wait<'w> {
    /// Bytes a running query holds; `None` for a new one.
    holds: Option<usize>,
    /// The same for all the workers of its RUN.
    run: usize,
    yields: bool,
    age: u64,
    until: Instant,
    gone: &'w dyn Fn() -> bool,
    /// Set when it ended because everybody waited, not because of its time or its client.
    gave_way: &'w Cell<bool>,
}
/// Bytes their owner cannot release until somebody else moves.
pub(super) struct Parked {
    pool: Arc<QueryMemoryPool>,
    bytes: usize,
}
impl Parked {
    fn new(pool: &Arc<QueryMemoryPool>, bytes: usize) -> Self {
        pool.line.parked.fetch_add(bytes, Ordering::Relaxed);
        Self {
            pool: Arc::clone(pool),
            bytes,
        }
    }
}
impl Drop for Parked {
    fn drop(&mut self) {
        self.pool
            .line
            .parked
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// A parsed text counted among the bytes nobody can release, once however many of its RUN wait.
pub(super) struct ParkedTree<'t>(&'t Turn);
impl<'t> ParkedTree<'t> {
    fn new(turn: &'t Turn) -> Self {
        if turn.tree_waiters.fetch_add(1, Ordering::AcqRel) == 0 {
            let bytes = turn.tree.load(Ordering::Relaxed);
            turn.pool.line.parked.fetch_add(bytes, Ordering::Relaxed);
        }
        Self(turn)
    }
}
impl Drop for ParkedTree<'_> {
    fn drop(&mut self) {
        if self.0.tree_waiters.fetch_sub(1, Ordering::AcqRel) == 1 {
            let bytes = self.0.tree.load(Ordering::Relaxed);
            self.0.pool.line.parked.fetch_sub(bytes, Ordering::Relaxed);
        }
    }
}

/// Shared accounting for transaction high-water reservations, not allocator RSS.
pub struct QueryMemoryPool {
    line: Line,
    fair: Fair,
    process_memory: std::sync::OnceLock<(usize, ProcessRss)>,
    shared_admission: std::sync::OnceLock<Arc<brainwire_core::admission::MemoryAdmission>>,
    limit: usize,
    heavy_slots: usize,
    /// Private embedded budgets must not appear as server-wide pool telemetry.
    observable: bool,
    reserved: AtomicUsize,
    peak: AtomicUsize,
    rejections: AtomicUsize,
    /// Bytes the whole process may still grow by (the process memory ceiling).
    headroom: std::sync::OnceLock<
        Box<dyn Fn() -> usize + Send + Sync + std::panic::RefUnwindSafe + std::panic::UnwindSafe>,
    >,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryMemoryUsage {
    pub limit_bytes: usize,
    pub reserved_bytes: usize,
    pub peak_bytes: usize,
    pub rejections: usize,
    /// Bytes the process may still grow before its memory ceiling; None without one.
    pub process_headroom_bytes: Option<usize>,
    /// Times a query waited for memory, the total of those waits, and how many ended refused.
    pub waits: usize,
    pub wait_millis: u64,
    pub waits_refused: usize,
    /// The longest of those waits, and how many queries stand in line now.
    pub longest_wait_millis: u64,
    pub waiting: usize,
    /// Configured process guard limit; None without a telemetry provider.
    pub process_limit_bytes: Option<usize>,
    /// On-demand process sample; None if unavailable or no provider is installed.
    pub process_rss_bytes: Option<usize>,
}
impl QueryMemoryPool {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            line: Line::default(),
            fair: Fair::new(std::thread::available_parallelism().map_or(1, usize::from)),
            process_memory: std::sync::OnceLock::new(),
            shared_admission: std::sync::OnceLock::new(),
            limit: limit_bytes,
            heavy_slots: heavy_slots(
                limit_bytes,
                std::thread::available_parallelism().map_or(1, usize::from),
            ),
            observable: true,
            reserved: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            rejections: AtomicUsize::new(0),
            headroom: std::sync::OnceLock::new(),
        }
    }
    /// Install the same cooperative ledger used by ingress, before serving work.
    pub fn set_shared_admission(&self, ledger: Arc<brainwire_core::admission::MemoryAdmission>) {
        let _ = self.shared_admission.set(ledger);
    }
    /// Let a RUN wait up to `patience` for memory before it is refused. Set once, at startup;
    /// without it (embedded use, tests) a refusal is immediate.
    pub fn set_admission_wait(&self, patience: Duration) {
        let _ = self.line.patience.set(patience);
    }
    /// A new RUN's wait for a gate outside this pool (process or container memory), in the same
    /// line as pool waits. `attempt` is `Ok` once the gate is open.
    pub fn wait_to_start<E>(
        self: &Arc<Self>,
        deadline: Option<Instant>,
        gone: &dyn Fn() -> bool,
        attempt: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        self.wait_at_gate(None, deadline, gone, attempt)
    }
    /// `holder`: what an open transaction holds and its age. It never waits behind new queries.
    fn wait_at_gate<E>(
        self: &Arc<Self>,
        holder: Option<(usize, u64)>,
        deadline: Option<Instant>,
        gone: &dyn Fn() -> bool,
        mut attempt: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        if holder.is_some() || self.line.waiting.load(Ordering::Acquire) == 0 {
            match attempt() {
                Ok(()) => return Ok(()),
                Err(_) if self.patience().is_some() => {}
                Err(refused) => return Err(refused),
            }
        }
        let until = Instant::now() + self.patience().unwrap_or_default();
        let wait = Wait {
            holds: holder.map(|(bytes, _)| bytes),
            run: holder.map_or(0, |(bytes, _)| bytes),
            yields: false,
            age: holder.map_or_else(
                || self.line.ages.fetch_add(1, Ordering::Relaxed),
                |(_, age)| age,
            ),
            until: deadline.map_or(until, |deadline| until.min(deadline)),
            gone,
            gave_way: &Cell::new(false),
        };
        self.wait(wait, || attempt().map_err(|error| (error, false)))
    }
    fn patience(&self) -> Option<Duration> {
        self.line
            .patience
            .get()
            .copied()
            .filter(|patience| !patience.is_zero())
    }
    /// Stands in line until `attempt` succeeds at the front, the time is up, the caller is gone
    /// or everybody waits and this is the one [`gives_way`]. Whoever leaves tries once more first.
    /// `attempt` says with its error whether the pool itself (not process memory) is short.
    fn wait<E>(
        self: &Arc<Self>,
        wait: Wait<'_>,
        mut attempt: impl FnMut() -> Result<(), (E, bool)>,
    ) -> Result<(), E> {
        let line = &self.line;
        let mut places = line.places.lock().expect("memory line");
        if places.len() >= MAX_WAITERS && queries(&places) >= MAX_WAITERS {
            drop(places);
            return attempt().map_err(|(error, _)| {
                line.refused.fetch_add(1, Ordering::Relaxed);
                error
            });
        }
        let ticket = line.joined.fetch_add(1, Ordering::Relaxed) as u64;
        let class = match wait.holds {
            None => NEW,
            Some(_) if wait.yields => YIELDING,
            Some(_) => RUNNING,
        };
        let place: Place = (class, wait.age, ticket);
        places.insert(place, wait.run);
        line.waiting.store(places.len(), Ordering::Release);
        let parked = Parked::new(self, wait.holds.unwrap_or(0));
        let started = Instant::now();
        let mut stalled_since: Option<Instant> = None;
        let mut youngest_since: Option<Instant> = None;
        let mut short = Short::Process;
        let result = loop {
            if places.keys().next() == Some(&place) {
                match attempt() {
                    Ok(()) => break Ok(()),
                    Err((_, true)) => short = Short::Pool,
                    Err(_) => {}
                }
            }
            let now = Instant::now();
            // Nobody is left to release memory: the youngest running query gives way (one that
            // can start again before any that cannot), so the oldest always goes on.
            let running = || places.range(..(NEW, 0, 0)).map(|(place, _)| place);
            let youngest = gives_way(&places) == Some(place);
            youngest_since = youngest.then(|| youngest_since.unwrap_or(now));
            let stalled = youngest
                && self.reserved.load(Ordering::Relaxed) <= line.parked.load(Ordering::Relaxed);
            stalled_since = stalled.then(|| stalled_since.unwrap_or(now));
            let last = now >= wait.until || (wait.gone)();
            let patient = (wait.until.saturating_duration_since(started) / 2).min(PROCESS_GRACE);
            let moment = if class == YIELDING {
                patient.min(YIELD_GRACE)
            } else {
                patient
            };
            // Slow readers may keep the rest for long. One that can start again does not hold
            // up the others meanwhile. Only the youngest: two that give way together meet again
            // and lose their work again.
            let blocks = class == YIELDING
                && youngest_since.is_some_and(|since| now >= since + patient)
                && places.keys().any(|other| other.1 != wait.age);
            if last || blocks || stalled_since.is_some_and(|since| now >= since + STALL_GRACE) {
                match attempt() {
                    Ok(()) => break Ok(()),
                    // Process memory may fall by itself (the block cache shrinks), so it gets
                    // a moment, and the whole wait when no other query would profit. One that can
                    // start again loses less than the others would by waiting for it.
                    Err((error, pool))
                        if last
                            || pool
                            || blocks
                            || (now >= started + moment
                                && running().any(|other| other.1 != wait.age)) =>
                    {
                        wait.gave_way.set(!last);
                        break Err(error);
                    }
                    Err(_) => {}
                }
            }
            let pause = if stalled { STALL_GRACE } else { WAIT_POLL };
            places = line
                .released
                .wait_timeout(places, pause.min(wait.until.saturating_duration_since(now)))
                .expect("memory line")
                .0;
        };
        places.remove(&place);
        line.waiting.store(places.len(), Ordering::Release);
        drop(places);
        drop(parked);
        line.released.notify_all();
        line.record(started, result.is_err() && !wait.gave_way.get(), short);
        result
    }
    /// Whether one that waits holding nothing could go on now. Parsed texts have half of the pool
    /// together, or statements that cannot start again would find no room to go on.
    fn fits(&self, heavy: &Heavy, slot: bool, stand: &Stand) -> bool {
        self.reserved.load(Ordering::Relaxed) + stand.need <= self.limit
            && (!slot || heavy.running < self.heavy_slots)
            && (stand.kept == 0 || heavy.trees == 0 || heavy.trees + stand.kept <= self.limit / 2)
    }
    fn exhausted(&self, requested: usize) -> ExecError {
        ExecError::MemoryPoolExhausted {
            limit: self.limit,
            reserved: self.reserved.load(Ordering::Relaxed),
            requested,
        }
    }
    pub(super) fn new_private(limit_bytes: usize) -> Self {
        Self {
            observable: false,
            ..Self::new(limit_bytes)
        }
    }
    /// Conservatively bounds all live reservations by sampled process headroom.
    /// This may count reservations already reflected in RSS twice and refuse early.
    /// Set once, at startup; it does not establish a hard process RSS ceiling.
    pub fn set_process_headroom(
        &self,
        headroom: impl Fn() -> usize
            + Send
            + Sync
            + std::panic::RefUnwindSafe
            + std::panic::UnwindSafe
            + 'static,
    ) {
        let _ = self.headroom.set(Box::new(headroom));
    }
    /// Install process telemetry once. RSS is sampled on demand; None means unavailable.
    /// This observation does not change admission or establish an RSS guarantee.
    pub fn set_process_memory(
        &self,
        limit: usize,
        rss: impl Fn() -> Option<usize>
            + Send
            + Sync
            + std::panic::RefUnwindSafe
            + std::panic::UnwindSafe
            + 'static,
    ) {
        let _ = self.process_memory.set((limit, Box::new(rss)));
    }
    /// Individual counters are atomic; this telemetry is not one atomic snapshot.
    pub fn usage(&self) -> QueryMemoryUsage {
        QueryMemoryUsage {
            limit_bytes: self.limit,
            reserved_bytes: self.reserved.load(Ordering::Relaxed),
            peak_bytes: self.peak.load(Ordering::Relaxed),
            rejections: self.rejections.load(Ordering::Relaxed),
            waits: self.line.joined.load(Ordering::Relaxed),
            wait_millis: self.line.millis.load(Ordering::Relaxed),
            waits_refused: self.line.refused.load(Ordering::Relaxed),
            longest_wait_millis: self.line.longest.load(Ordering::Relaxed),
            waiting: self.line.waiting.load(Ordering::Relaxed) + {
                let heavy = self.line.heavy.lock().expect("heavy queries");
                heavy.places.iter().map(BTreeMap::len).sum::<usize>()
            },
            process_headroom_bytes: self.headroom.get().map(|headroom| headroom()),
            process_limit_bytes: self.process_memory.get().map(|(limit, _)| *limit),
            process_rss_bytes: self.process_memory.get().and_then(|(_, rss)| rss()),
        }
    }
}
#[derive(Clone)]
pub(super) struct Reservation(Arc<ReservationInner>);

pub(super) struct ReservationInner {
    pool: Arc<QueryMemoryPool>,
    ledger: Option<Arc<brainwire_core::admission::MemoryAdmission>>,
    bytes: AtomicUsize,
    output: Arc<AtomicUsize>,
    /// Order of transaction start in this pool; workers and leases share it.
    age: u64,
    /// Set when the client that would read the result closed its connection or gave up.
    gone: OnceLock<Arc<AtomicBool>>,
    turn: Arc<Turn>,
}
impl std::ops::Deref for Reservation {
    type Target = ReservationInner;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl Reservation {
    pub fn new(pool: Arc<QueryMemoryPool>) -> Self {
        Self(Arc::new(ReservationInner {
            turn: Turn::new(&pool),
            ledger: pool.shared_admission.get().cloned(),
            age: pool.line.ages.fetch_add(1, Ordering::Relaxed),
            pool,
            bytes: AtomicUsize::new(0),
            output: Arc::new(AtomicUsize::new(0)),
            gone: OnceLock::new(),
        }))
    }
    fn fork(&self) -> Self {
        Self(Arc::new(ReservationInner {
            pool: Arc::clone(&self.pool),
            ledger: self.ledger.clone(),
            bytes: AtomicUsize::new(0),
            output: Arc::new(AtomicUsize::new(0)),
            age: self.age,
            gone: self.gone.clone(),
            turn: Arc::clone(&self.turn),
        }))
    }
    /// A RUN begins, and `text` names its query. Nothing of it is parsed yet.
    pub(super) fn begin_run(&self, text: u64) {
        let turn = &self.turn;
        turn.waited.store(0, Ordering::Relaxed);
        turn.need.store(0, Ordering::Relaxed);
        turn.heavy.store(false, Ordering::Relaxed);
        turn.text.store(text, Ordering::Relaxed);
        turn.again.store(ONCE, Ordering::Release);
    }
    /// Its text is parsed. `again`: until its first row it may start again from nothing, and that
    /// gives the parsed text back too. `reads`: once long, it pauses while short statements arrive.
    pub(super) fn parsed(&self, again: bool, reads: bool) {
        let turn = &self.turn;
        turn.reads.store(reads, Ordering::Relaxed);
        turn.paused.store(0, Ordering::Relaxed);
        turn.began.store(self.pool.fair.now(), Ordering::Relaxed);
        let own = turn.tree.load(Ordering::Relaxed);
        let again = again && self.pool.patience().is_some() && self.idle(own);
        turn.again
            .store(if again { MAY_AGAIN } else { ONCE }, Ordering::Release);
    }
    /// Whether the transaction holds next to nothing beside `own` bytes.
    fn idle(&self, own: usize) -> bool {
        let held = self.turn.bytes.load(Ordering::Relaxed);
        held.saturating_sub(own) <= self.pool.limit / IDLE_SHARE
    }
    /// The client's own transaction deadline, which counts every wait.
    pub(super) fn ends_at(&self, end: Instant) {
        let _ = self.turn.end.set(end);
    }
    /// While the RUN waits for something that is not memory.
    pub(super) fn park_tree(&self) -> ParkedTree<'_> {
        ParkedTree::new(&self.turn)
    }
    pub(super) fn leave_slot(&self) {
        self.turn.release_slot();
    }
    /// Before its first row goes out: its blocking work is over, so others may be heavy now, and
    /// it cannot start again. False if it gave way before: the row must not go out.
    pub(super) fn settle(&self) -> bool {
        match self
            .turn
            .again
            .compare_exchange(MAY_AGAIN, ONCE, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => self.turn.release_slot(),
            Err(state) => return state == ONCE,
        }
        true
    }
    /// A RUN that ended well without getting heavy is not heavy next time. An error if it gave
    /// way and could not start again: whatever it answered is not complete.
    pub(super) fn end_run(&self, ok: bool) -> Result<(), ExecError> {
        let turn = &self.turn;
        let ran = turn.ran(self.pool.fair.now());
        if ran < fair::LONG || !turn.reads.load(Ordering::Relaxed) {
            self.pool.fair.short_ran(ran);
        }
        if ok && turn.slot.load(Ordering::Relaxed) && !turn.heavy.load(Ordering::Relaxed) {
            self.pool
                .line
                .remember(turn.text.load(Ordering::Relaxed), false);
        }
        let whole = self.settle();
        turn.release_slot();
        if whole {
            Ok(())
        } else {
            self.pool.line.refused.fetch_add(1, Ordering::Relaxed);
            Err(self.pool.exhausted(turn.need.load(Ordering::Relaxed)))
        }
    }
    /// What a transaction that wrote nothing kept for RUNs whose results are gone.
    pub(super) fn release_kept(&self) {
        self.give_back(self.bytes.load(Ordering::Relaxed));
    }
    /// After a RUN: true when it gave way to others and may start again. Its caller drops the
    /// parsed text too, and then all its memory is back in the pool; nothing of it was sent or
    /// written.
    pub(super) fn start_again(&self, until: Instant) -> bool {
        let turn = &self.turn;
        if !turn.gave_way() || self.is_gone() || Instant::now() >= until {
            return false;
        }
        self.give_back(self.bytes.load(Ordering::Relaxed));
        turn.release_slot();
        turn.again.store(ONCE, Ordering::Release);
        true
    }
    fn give_back(&self, bytes: usize) {
        self.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.turn.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.pool.reserved.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(ledger) = &self.ledger {
            ledger.release(bytes);
        }
        // Without the line's lock a waiter may miss this; it looks again within WAIT_POLL.
        self.pool.line.released.notify_all();
    }
    /// Waits, holding nothing, for what `stand` says and, if `slot`, for a heavy slot. `enter`
    /// takes the room, or says `None` if another query was faster. The oldest transaction goes
    /// first; while there is no room for it, those that fit pass it ([`Stand::lets_pass`]),
    /// whether they need a slot or not.
    fn stand<T>(
        &self,
        slot: bool,
        stand: Stand,
        until: Instant,
        cancelled: &dyn Fn() -> bool,
        enter: impl Fn() -> Result<Option<T>, ExecError>,
    ) -> Result<T, ExecError> {
        let (turn, line, line_of) = (&self.turn, &self.pool.line, usize::from(slot));
        let (need, kept, started) = (stand.need, stand.kept, stand.since);
        let grace = (until.saturating_duration_since(started) / 2).min(PROCESS_GRACE);
        let until = turn.end.get().map_or(until, |end| until.min(*end));
        let _parked = Parked::new(&self.pool, turn.bytes.load(Ordering::Relaxed));
        let mut heavy = line.heavy.lock().expect("heavy queries");
        let place = (self.age, line.ages.fetch_add(1, Ordering::Relaxed));
        let mut waited = false;
        let full = heavy.places[line_of].len() >= MAX_WAITERS;
        heavy.places[line_of].insert(place, stand);
        let result = loop {
            let places = &heavy.places[line_of];
            let (first, oldest) = places.first_key_value().expect("this one stands in it");
            let mine =
                *first == place || !self.pool.fits(&heavy, slot, oldest) && oldest.lets_pass(grace);
            // The two lines share the room: an older one of the other line that lacks only that
            // holds this one up by the same turns. One that lacks a slot does not.
            let held = heavy.places[1 - line_of]
                .first_key_value()
                .is_some_and(|(other, stand)| {
                    *other < place
                        && (slot || heavy.running < self.pool.heavy_slots)
                        && !stand.lets_pass(grace)
                });
            if mine && !held && self.pool.fits(&heavy, slot, &places[&place]) {
                match enter() {
                    Ok(None) => {}
                    Ok(Some(entered)) => {
                        heavy.trees += kept;
                        if slot {
                            heavy.running += 1;
                            turn.slot.store(true, Ordering::Relaxed);
                        }
                        break Ok(entered);
                    }
                    Err(error) => break Err(error),
                }
            }
            if full || Instant::now() >= until || cancelled() || self.is_gone() {
                break Err(self.pool.exhausted(need));
            }
            if !std::mem::replace(&mut waited, true) {
                line.joined.fetch_add(1, Ordering::Relaxed);
            }
            heavy = line
                .turned
                .wait_timeout(heavy, WAIT_POLL)
                .expect("heavy queries")
                .0;
        };
        heavy.places[line_of].remove(&place);
        drop(heavy);
        line.turned.notify_all();
        if waited || result.is_err() {
            line.record(started, result.is_err(), Short::Heavy);
        }
        result
    }
    pub(super) fn patience(&self) -> Duration {
        self.pool.patience().unwrap_or_default()
    }
    pub(super) fn is_gone(&self) -> bool {
        self.gone
            .get()
            .is_some_and(|gone| gone.load(Ordering::Acquire))
    }
    /// The gate of a later RUN of an open transaction, which goes before new queries.
    pub(super) fn wait_at_gate<E>(
        &self,
        deadline: Option<Instant>,
        gone: &dyn Fn() -> bool,
        attempt: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        let holder = (self.turn.bytes.load(Ordering::Relaxed), self.age);
        self.pool
            .wait_at_gate(Some(holder), deadline, gone, attempt)
    }
    pub(super) fn watch_client(&self, gone: Arc<AtomicBool>) {
        let _ = self.gone.set(gone);
    }
    fn park(&self) -> Parked {
        Parked::new(&self.pool, self.bytes.load(Ordering::Relaxed))
    }
    pub(super) fn output_bytes(&self) -> usize {
        self.output.load(Ordering::Acquire)
    }
    pub(super) fn reserve_output(
        &self,
        bytes: usize,
        limit: usize,
    ) -> Result<OutputReservation, ExecError> {
        self.lease_output(bytes, limit, |lease| lease.grow_to(bytes))
    }
    fn lease_output(
        &self,
        bytes: usize,
        limit: usize,
        grow: impl FnOnce(&Reservation) -> Result<(), ExecError>,
    ) -> Result<OutputReservation, ExecError> {
        let base = self.bytes.load(Ordering::Acquire);
        self.output
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                live.checked_add(bytes)
                    .filter(|total| base.saturating_add(*total) <= limit)
            })
            .map_err(|live| ExecError::MemoryLimit {
                limit,
                attempted: base.saturating_add(live).saturating_add(bytes),
            })?;
        let reservation = self.fork();
        if let Err(error) = grow(&reservation) {
            self.output.fetch_sub(bytes, Ordering::AcqRel);
            return Err(error);
        }
        Ok(OutputReservation {
            _reservation: reservation,
            output: Arc::clone(&self.output),
            bytes,
        })
    }
    /// Grow now or be refused.
    pub(super) fn grow_to(&self, bytes: usize) -> Result<(), ExecError> {
        self.try_grow(bytes).inspect_err(|_| {
            self.pool.rejections.fetch_add(1, Ordering::Relaxed);
        })
    }
    /// Grow after waiting in the pool's line until `until`. `holds` is what the query already
    /// has in this pool.
    fn grow_in_line(
        &self,
        bytes: usize,
        holds: usize,
        until: Instant,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<(), ExecError> {
        let gone = || cancelled() || self.is_gone() || self.turn.gave_way();
        let gave_way = Cell::new(false);
        let _tree = self.park_tree();
        let wait = Wait {
            holds: (holds > 0).then_some(holds),
            run: holds.max(self.turn.bytes.load(Ordering::Relaxed)),
            yields: self.turn.again.load(Ordering::Acquire) != ONCE,
            age: self.age,
            until,
            gone: &gone,
            gave_way: &gave_way,
        };
        self.pool
            .wait(wait, || {
                // Some room ahead, so a query does not stand in line again for its next row.
                let ahead = self.try_grow(bytes.saturating_add(WAIT_STEP));
                ahead.or_else(|_| self.try_grow(bytes)).map_err(|error| {
                    let pool = matches!(error, ExecError::MemoryPoolExhausted { .. });
                    (error, pool)
                })
            })
            .inspect_err(|error| {
                let total = self.turn.bytes.load(Ordering::Relaxed);
                // Starting again helps only if others hold memory or wait for it, or did when it
                // failed: since it left the line they may have gone.
                let then = match error {
                    ExecError::MemoryPoolExhausted { reserved, .. } => *reserved,
                    _ => 0,
                };
                let others = then.max(self.pool.reserved.load(Ordering::Relaxed)) > total
                    || self.pool.line.waiting.load(Ordering::Acquire) > 0;
                if gave_way.get() {
                    // With only the room it had, a heavy one would meet the same queries again
                    // and throw its work away again. A light one goes back to this line, or waits
                    // for as much as it had before a long text is parsed again.
                    let need = if self.turn.heavy.load(Ordering::Relaxed) {
                        self.pool.limit
                    } else {
                        let tree = self.turn.tree.load(Ordering::Relaxed);
                        let more = bytes.saturating_sub(self.bytes.load(Ordering::Relaxed));
                        total.saturating_sub(tree) + more
                    };
                    if others && self.turn.give_way(need) {
                        return;
                    }
                    self.pool.line.refused.fetch_add(1, Ordering::Relaxed);
                }
                self.pool.rejections.fetch_add(1, Ordering::Relaxed);
            })
    }
    // Each reservation has one charging executor; workers own separate leases.
    fn try_grow(&self, bytes: usize) -> Result<(), ExecError> {
        let extra = bytes.saturating_sub(self.bytes.load(Ordering::Relaxed));
        if extra == 0 {
            return Ok(());
        }
        // Compare the shared total atomically, so concurrent/small increments cannot
        // each spend the same sampled headroom. Already resident reservations count
        // twice deliberately: an epoch-aware allocator lease can relax this later.
        let shared_credit = if let Some(ledger) = &self.ledger {
            Some(
                ledger
                    .reserve(extra)
                    .ok_or_else(|| ExecError::ProcessMemoryLimit {
                        requested: extra,
                        available: ledger.available(),
                    })?,
            )
        } else {
            None
        };
        let process_headroom = self.pool.headroom.get().map(|headroom| headroom());
        let capacity = process_headroom
            .map(|available| available.min(self.pool.limit))
            .unwrap_or(self.pool.limit);
        let result =
            self.pool
                .reserved
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                    reserved
                        .checked_add(extra)
                        .filter(|total| *total <= capacity)
                });
        match result {
            Ok(previous) => {
                if let Some(credit) = shared_credit {
                    credit.commit();
                }
                self.bytes.store(bytes, Ordering::Relaxed);
                self.turn.bytes.fetch_add(extra, Ordering::Relaxed);
                self.pool
                    .peak
                    .fetch_max(previous + extra, Ordering::Relaxed);
                Ok(())
            }
            Err(reserved) => {
                if let Some(headroom) = process_headroom {
                    let available = headroom.saturating_sub(reserved);
                    if extra > available {
                        if let Some(ledger) = &self.ledger {
                            ledger.fell_short();
                        }
                        return Err(ExecError::ProcessMemoryLimit {
                            requested: extra,
                            available,
                        });
                    }
                }
                Err(ExecError::MemoryPoolExhausted {
                    limit: self.pool.limit,
                    reserved,
                    requested: extra,
                })
            }
        }
    }
    fn absorb(&self, other: Reservation) {
        assert_eq!(
            Arc::strong_count(&other.0),
            1,
            "worker reservation must have one owner before transfer"
        );
        assert!(Arc::ptr_eq(&self.pool, &other.pool));
        assert!(
            match (&self.ledger, &other.ledger) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            },
            "worker reservations must share admission ownership"
        );
        let bytes = other.bytes.swap(0, Ordering::Relaxed);
        // Both leases already contribute to the same bounded pool total.
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }
}
/// See [`Budget::hold_text`]. `counted`: its part of [`Heavy::trees`].
pub(super) struct TextHold {
    turn: Arc<Turn>,
    bytes: usize,
    counted: usize,
}
impl Drop for TextHold {
    fn drop(&mut self) {
        self.turn.tree.fetch_sub(self.bytes, Ordering::Relaxed);
        if self.counted > 0 {
            let line = &self.turn.pool.line;
            line.heavy.lock().expect("heavy queries").trees -= self.counted;
            line.turned.notify_all();
        }
    }
}
/// The tree's lease, and what the parser holds only while it works.
pub(super) type LongText = ((QueryOutputLease, Option<TextHold>), QueryOutputLease);
pub(super) struct OutputReservation {
    _reservation: Reservation,
    output: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for OutputReservation {
    fn drop(&mut self) {
        self.output.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

impl Drop for ReservationInner {
    fn drop(&mut self) {
        let bytes = self.bytes.load(Ordering::Relaxed);
        self.turn.bytes.fetch_sub(bytes, Ordering::Relaxed);
        self.pool.reserved.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(ledger) = &self.ledger {
            ledger.release(bytes);
        }
        // Without the line's lock a waiter may miss this; it looks again within WAIT_POLL.
        self.pool.line.released.notify_all();
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ExecutionLimits {
    pub memory_bytes: usize,
    /// Cooperative per-RUN execution deadline; parsing/storage calls can overshoot.
    pub timeout: Option<Duration>,
}
impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            memory_bytes: usize::MAX,
            timeout: None,
        }
    }
}

enum RegexCache {
    Empty,
    Cached {
        pattern: String,
        regex: regex_automata::meta::Regex,
        credit: usize,
    },
    Disabled,
}

pub(super) struct Budget<'a> {
    limit: usize,
    used: Cell<usize>,
    retained: Cell<usize>,
    /// The part of `retained` that optional caches hold: they outlive the operator that fills them.
    cached: Cell<usize>,
    /// Held on the engine's account and not on the query's: it counts for the pool and never for
    /// `limit`, whose refusals a restricted reader sees.
    aside: Cell<usize>,
    peak: Cell<usize>,
    reservation: Option<std::borrow::Cow<'a, Reservation>>,
    deadline: Cell<Option<Instant>>,
    ticks: Cell<u32>,
    /// When this thread last paid for its CPU time, what that clock said then, and among how
    /// many workers the query is split.
    paid: Cell<(u64, u64)>,
    workers: u64,
    regex_cache: RefCell<RegexCache>,
    /// The last unanchored pattern `string.matchRegEx` / `replaceRegEx` compiled: one slot, so the
    /// pattern of the previous row is reused. It holds at most one program (`REGEX_PROGRAM_BYTES`).
    /// The last pattern a `string.*RegEx` function used, with the bytes retained for it.
    search_regex: RefCell<Option<(String, regex_automata::meta::Regex, usize)>>,
    /// The lists rows carry that `IN` keeps testing, indexed.
    pub(super) list_sets: RefCell<super::eval::ListSets>,
    cancellation: RefCell<Option<Arc<AtomicBool>>>,
    /// What is left of this RUN's wait for memory.
    patience: Cell<Duration>,
    /// The instant `date()` and `datetime()` show, one for the whole query: seconds and
    /// nanoseconds since the epoch. It lives here because every worker's budget is a fork.
    clock: (i64, u32),
}
impl<'a> Budget<'a> {
    pub fn new(limits: ExecutionLimits, reservation: Option<&'a Reservation>) -> Self {
        Self {
            limit: limits.memory_bytes,
            used: Cell::new(0),
            retained: Cell::new(0),
            cached: Cell::new(0),
            aside: Cell::new(0),
            peak: Cell::new(0),
            reservation: reservation.map(std::borrow::Cow::Borrowed),
            deadline: Cell::new(
                limits
                    .timeout
                    .and_then(|timeout| Instant::now().checked_add(timeout)),
            ),
            ticks: Cell::new(0),
            paid: Cell::new((0, 0)),
            workers: 1,
            regex_cache: RefCell::new(RegexCache::Empty),
            search_regex: RefCell::new(None),
            list_sets: Default::default(),
            cancellation: RefCell::new(None),
            patience: Cell::new(
                reservation
                    .and_then(|reservation| reservation.pool.patience())
                    .unwrap_or_default(),
            ),
            clock: super::temporal::wall_clock(),
        }
    }
    pub(super) fn clock(&self) -> (i64, u32) {
        self.clock
    }
    /// A budget that owns its reservation, for executors outside this crate.
    fn owned(limits: ExecutionLimits, reservation: Reservation) -> Budget<'static> {
        let mut budget = Budget::new(limits, None);
        budget
            .patience
            .set(reservation.pool.patience().unwrap_or_default());
        budget.reservation = Some(std::borrow::Cow::Owned(reservation));
        budget
    }
    /// The execution deadline, later by the time spent in line; never past the client's own.
    pub(super) fn deadline(&self) -> Option<Instant> {
        let deadline = self.deadline.get()?;
        let Some(turn) = self.reservation.as_deref().map(|own| &own.turn) else {
            return Some(deadline);
        };
        let waited = Duration::from_millis(turn.waited.load(Ordering::Relaxed))
            + Duration::from_nanos(turn.paused.load(Ordering::Relaxed));
        let later = deadline.checked_add(waited).unwrap_or(deadline);
        Some(turn.end.get().map_or(later, |end| later.min(*end)))
    }
    /// Waits for memory no longer than until then.
    pub(super) fn wait_until(&self, until: Instant) {
        self.patience
            .set(until.saturating_duration_since(Instant::now()));
    }
    pub(super) fn cancellation(&self) -> Option<Arc<AtomicBool>> {
        self.cancellation.borrow().clone()
    }
    pub(super) fn set_cancellation(&self, cancellation: Arc<AtomicBool>) {
        *self.cancellation.borrow_mut() = Some(cancellation);
    }
    pub(super) fn output_lease(&self, bytes: usize) -> Result<QueryOutputLease, ExecError> {
        self.lease(bytes.saturating_mul(2).saturating_add(256))
    }
    /// Reserves exactly `bytes` from the query's allowance and the pool, kept until the lease
    /// drops (a warehouse scan's temp table, which outlives the budget's own scope).
    pub(super) fn lease(&self, bytes: usize) -> Result<QueryOutputLease, ExecError> {
        self.lease_holding(bytes, |reservation| {
            reservation.bytes.load(Ordering::Relaxed).max(1)
        })
    }
    /// [`Self::lease`] for the text of a query, which stands in line as a new query while its
    /// transaction holds nothing.
    pub(super) fn lease_text(&self, bytes: usize) -> Result<QueryOutputLease, ExecError> {
        self.lease_holding(bytes, |reservation| {
            let turn = &reservation.turn;
            let tree = turn.tree.load(Ordering::Relaxed);
            turn.bytes.load(Ordering::Relaxed).saturating_sub(tree)
        })
    }
    /// Says that the parsed text holds `lease`, which no waiter of this transaction can release.
    pub(super) fn hold_text(&self, lease: &QueryOutputLease) -> Option<TextHold> {
        // What it got and not what it asked for: one that waited has some room ahead.
        let lease = lease._reservation.as_ref()?;
        let bytes = lease._reservation.bytes.load(Ordering::Relaxed);
        let turn = &self.reservation.as_deref()?.turn;
        turn.tree.fetch_add(bytes, Ordering::Relaxed);
        Some(TextHold {
            turn: Arc::clone(turn),
            bytes,
            counted: 0,
        })
    }
    /// Whether this statement may wait for the room its text needs: it holds nothing meanwhile.
    pub(super) fn may_stand(&self) -> bool {
        let own = self.reservation.as_deref();
        !self.patience.get().is_zero() && own.is_some_and(|own| own.idle(0))
    }
    /// The most a parsed text may ever take.
    pub(super) fn largest_text(&self) -> usize {
        let pool = self.reservation.as_deref().map(|own| own.pool.limit);
        self.limit.min(pool.unwrap_or(usize::MAX))
    }
    /// Where a statement waits before its text is parsed, holding nothing: until the pool has
    /// room for the `kept` bytes of the tree and what the parser needs `meanwhile`, both leased
    /// at once, and, if it `turns` out to be known as heavy, for its slot and for room to run.
    /// `None` for a text that asks as it goes: a short one, or one whose transaction holds memory
    /// already.
    pub(super) fn admit_text(
        &self,
        kept: usize,
        meanwhile: usize,
        turns: bool,
    ) -> Result<Option<LongText>, ExecError> {
        let Some(own) = self.reservation.as_deref() else {
            return Ok(None);
        };
        let (turn, limit) = (&own.turn, own.pool.limit);
        if !self.may_stand() {
            return Ok(None);
        }
        turn.release_slot();
        let slot = turns && {
            let heavy = own.pool.line.heavy.lock().expect("heavy queries");
            turn.heavy.load(Ordering::Relaxed)
                || heavy.texts.contains(&turn.text.load(Ordering::Relaxed))
        };
        let text = kept + meanwhile;
        let run = turn.need.load(Ordering::Relaxed);
        // A light read goes back to its line in the pool. A write that gave way has more to lose,
        // so it waits here for the room it had.
        let writes = run > 0 && !turn.reads.load(Ordering::Relaxed);
        if text == 0 && !slot && !writes {
            return Ok(None);
        }
        if text > limit {
            return Err(own.pool.exhausted(text));
        }
        let run = if slot {
            run.max(limit / HEAVY_SHARE)
        } else {
            run
        };
        let since = Instant::now();
        let stand = Stand {
            since,
            need: text.max((text + run).min(limit / 4 * 3)),
            kept,
        };
        let lease = |bytes| {
            let lease = own.lease_output(bytes, self.limit, |lease| lease.try_grow(bytes))?;
            Ok::<_, ExecError>(self.output_of(Some(lease)))
        };
        let enter = || match lease(kept).and_then(|kept| Ok((kept, lease(meanwhile)?))) {
            Ok(leases) => Ok(Some(leases)),
            Err(error @ ExecError::MemoryLimit { .. }) => Err(error),
            Err(_) => Ok(None),
        };
        let until = since + self.patience.get();
        let entered = own.stand(slot, stand, until, &|| self.cancelled(), enter);
        self.wait_until(until);
        let (tree, list) = entered?;
        turn.tree.fetch_add(kept, Ordering::Relaxed);
        let hold = TextHold {
            turn: Arc::clone(turn),
            bytes: kept,
            counted: kept,
        };
        Ok((text > 0).then_some(((tree, Some(hold)), list)))
    }
    fn lease_holding(
        &self,
        bytes: usize,
        holds: impl Fn(&Reservation) -> usize,
    ) -> Result<QueryOutputLease, ExecError> {
        let reservation = self
            .reservation
            .as_deref()
            .map(|reservation| {
                let holds = holds(reservation);
                reservation.lease_output(bytes, self.limit, |lease| self.grow(lease, bytes, holds))
            })
            .transpose()?;
        if bytes > self.limit {
            return Err(ExecError::MemoryLimit {
                limit: self.limit,
                attempted: bytes,
            });
        }
        Ok(self.output_of(reservation))
    }
    fn output_of(&self, reservation: Option<OutputReservation>) -> QueryOutputLease {
        QueryOutputLease {
            _reservation: reservation,
            page_bytes: (self.limit / 32).clamp(1, 4 << 20),
        }
    }
    pub fn cached_regex_match(&self, pattern: &str, text: &str) -> Option<bool> {
        let mut cache = self.regex_cache.borrow_mut();
        match &*cache {
            RegexCache::Cached {
                pattern: found,
                regex,
                ..
            } if found == pattern => return Some(regex.is_match(text.as_bytes())),
            RegexCache::Cached { .. } => {}
            _ => return None,
        }
        // Free the native cache before returning its exact retained credit.
        // Disable refill for this RUN to avoid pattern-dependent cache thrash.
        let old = std::mem::replace(&mut *cache, RegexCache::Disabled);
        drop(cache);
        if let RegexCache::Cached {
            pattern,
            regex,
            credit,
        } = old
        {
            drop(regex);
            drop(pattern);
            self.cached.set(self.cached.get().saturating_sub(credit));
            self.retained.set(
                self.retained
                    .get()
                    .checked_sub(credit)
                    .expect("regex cache owns its retained credit"),
            );
        }
        None
    }
    pub fn cached_search_regex(&self, pattern: &str) -> Option<regex_automata::meta::Regex> {
        let slot = self.search_regex.borrow();
        slot.as_ref()
            .filter(|(p, _, _)| p == pattern)
            .map(|(_, r, _)| r.clone())
    }
    /// `credit` is what [`Self::try_retain_cache`] admitted for it.
    pub fn store_search_regex(
        &self,
        pattern: &str,
        regex: &regex_automata::meta::Regex,
        credit: usize,
    ) {
        self.drop_search_regex();
        *self.search_regex.borrow_mut() = Some((pattern.to_owned(), regex.clone(), credit));
    }
    pub fn drop_search_regex(&self) {
        if let Some((_, regex, credit)) = self.search_regex.take() {
            drop(regex);
            self.release_cache(credit);
        }
    }
    /// Whether `=~` holds this pattern compiled. Unlike [`Self::cached_regex_match`], another
    /// pattern keeps its place.
    pub fn holds_regex(&self, pattern: &str) -> bool {
        matches!(&*self.regex_cache.borrow(), RegexCache::Cached { pattern: p, .. } if p == pattern)
    }
    pub fn regex_cache_empty(&self) -> bool {
        matches!(*self.regex_cache.borrow(), RegexCache::Empty)
    }
    pub fn store_regex(&self, pattern: String, regex: regex_automata::meta::Regex, credit: usize) {
        debug_assert!(self.regex_cache_empty());
        *self.regex_cache.borrow_mut() = RegexCache::Cached {
            pattern,
            regex,
            credit,
        };
    }

    pub fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        self.tick()?;
        let used = self.used.get().saturating_add(bytes);
        let execution = used.saturating_add(self.retained.get());
        let attempted = execution.saturating_add(
            self.reservation
                .as_deref()
                .map_or(0, Reservation::output_bytes),
        );
        if attempted > self.limit {
            return Err(ExecError::MemoryLimit {
                limit: self.limit,
                attempted,
            });
        }
        if let Some(reservation) = self.reservation.as_deref() {
            // Several times for each row, and nearly always within what the query already has.
            let wanted = execution.saturating_add(self.aside.get());
            if wanted > reservation.bytes.load(Ordering::Relaxed) {
                self.grow(reservation, wanted, 0)?;
            }
        }
        self.used.set(used);
        self.peak.set(self.peak.get().max(attempted));
        Ok(())
    }
    /// [`Self::charge`] for working memory beside the values a statement keeps. It takes its place
    /// among the others, but a statement that fits its limit without it is not refused for it.
    pub fn charge_work(&self, bytes: usize) -> Result<(), ExecError> {
        if bytes > self.remaining() {
            return Ok(());
        }
        self.charge(bytes)
    }
    /// Pool growth with what is left of this RUN's patience. `holds` is what the query already
    /// has when `reservation` is a new lease of it.
    fn grow(&self, reservation: &Reservation, bytes: usize, holds: usize) -> Result<(), ExecError> {
        #[cfg(test)]
        tests::GROWS.set(tests::GROWS.get() + 1);
        let own = reservation.bytes.load(Ordering::Relaxed);
        if bytes > own {
            reservation.turn.grow(bytes - own)?;
        }
        let pool = &reservation.pool;
        if (GROWS_BY_STEPS..bytes).contains(&own)
            && pool.reserved.load(Ordering::Relaxed) < pool.limit / 2
            && reservation
                .try_grow(bytes.saturating_add(WAIT_STEP))
                .is_ok()
        {
            return Ok(());
        }
        let patience = self.patience.get();
        if patience.is_zero() || bytes > reservation.pool.limit {
            return reservation.grow_to(bytes);
        }
        // A RUN that holds nothing but its parsed text is not a new query: others may wait for it.
        let holds = own
            .max(holds)
            .max(reservation.turn.tree.load(Ordering::Relaxed).min(1));
        // A new query does not pass the ones already waiting.
        let free = holds > 0 || reservation.pool.line.waiting.load(Ordering::Acquire) == 0;
        if bytes <= own || free && reservation.try_grow(bytes).is_ok() {
            return Ok(());
        }
        let started = Instant::now();
        let until = started + patience;
        let turn = &reservation.turn;
        let until = turn.end.get().map_or(until, |end| until.min(*end));
        let result = reservation.grow_in_line(bytes, holds, until, &|| self.cancelled());
        self.patience
            .set(patience.saturating_sub(started.elapsed()));
        // Time in line is not execution time. Workers wait side by side, so the longest counts.
        if let Some(whole) = reservation.pool.patience() {
            let waited = whole.saturating_sub(self.patience.get()).as_millis();
            turn.waited
                .fetch_max(u64::try_from(waited).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
        result
    }
    /// `work` with refusals instead of waits, for a caller that can free its own memory.
    pub(super) fn at_once<T>(&self, work: impl FnOnce() -> T) -> T {
        let patience = self.patience.replace(Duration::ZERO);
        let result = work();
        self.patience.set(patience);
        result
    }
    /// Room in the shared pool for `bytes` more than the query uses, taken now if it is free.
    pub(super) fn has_room(&self, bytes: usize) -> bool {
        self.reservation.as_deref().is_none_or(|reservation| {
            reservation
                .try_grow(self.held().saturating_add(bytes))
                .is_ok()
        })
    }
    /// While the caller is blocked on its workers, its memory cannot be released.
    pub(super) fn park(&self) -> Option<Parked> {
        self.reservation.as_deref().map(Reservation::park)
    }
    /// Optional raw-row caching must not reject a query that needs only IDs.
    /// Admit growth and replacement overlap together, before changing accounting.
    pub fn try_retain_cache(&self, growth: usize, overlap: usize) -> Result<bool, ExecError> {
        self.check_deadline()?;
        let retained = self.retained.get().checked_add(growth);
        let attempted = retained
            .and_then(|retained| self.used.get().checked_add(retained))
            .and_then(|used| used.checked_add(overlap));
        let output = self
            .reservation
            .as_deref()
            .map_or(0, Reservation::output_bytes);
        let Some(attempted) = attempted.filter(|attempted| {
            attempted
                .checked_add(output)
                .is_some_and(|total| total <= self.limit)
        }) else {
            return Ok(false);
        };
        if let Some(reservation) = self.reservation.as_deref() {
            match reservation.grow_to(attempted.saturating_add(self.aside.get())) {
                Ok(()) => {}
                Err(
                    ExecError::MemoryPoolExhausted { .. } | ExecError::ProcessMemoryLimit { .. },
                ) => return Ok(false),
                Err(error) => return Err(error),
            }
        }
        self.retained.set(retained.expect("checked above"));
        self.cached.set(self.cached.get().saturating_add(growth));
        self.peak.set(self.peak.get().max(attempted));
        Ok(true)
    }

    /// Takes `bytes` from the pool, for the rest of the RUN, for something whose size depends on
    /// data the reader may not see. `false` when they are not free.
    pub fn set_aside(&self, bytes: usize) -> bool {
        let aside = self.aside.get().saturating_add(bytes);
        let free = self.reservation.as_deref().is_none_or(|reservation| {
            let held = self.held().saturating_add(aside);
            reservation.try_grow(held).is_ok()
        });
        if free {
            self.aside.set(aside);
        }
        free
    }

    /// Deadline check for hot paths: reads the clock on every 32nd call, once.
    #[inline]
    pub fn tick(&self) -> Result<(), ExecError> {
        if self.cancelled() {
            return Err(ExecError::TimedOut);
        }
        if self.deadline.get().is_none() {
            return Ok(());
        }
        let ticks = self.ticks.get().wrapping_add(1);
        self.ticks.set(ticks);
        if ticks % 32 == 1 {
            return self.look_at_the_clock();
        }
        Ok(())
    }
    #[inline(never)]
    fn look_at_the_clock(&self) -> Result<(), ExecError> {
        #[cfg(test)]
        tests::LOOKS.set(tests::LOOKS.get() + 1);
        let now = Instant::now();
        if self.deadline().is_some_and(|deadline| now >= deadline) {
            return Err(ExecError::TimedOut);
        }
        self.make_room(now);
        Ok(())
    }
    /// A long read pays for the CPU time it used, and pauses while short statements need it.
    fn make_room(&self, now: Instant) {
        let Some(turn) = self.reservation.as_deref().map(|own| &own.turn) else {
            return;
        };
        let fair = &turn.pool.fair;
        let now = fair.at(now);
        if !turn.reads.load(Ordering::Relaxed) || turn.ran(now) < fair::LONG {
            return;
        }
        let (at, before) = self.paid.get();
        if now.saturating_sub(at) < fair::nanos(fair::SLICE) {
            return;
        }
        let cpu = fair::thread_cpu();
        self.paid.set((now, cpu));
        // The first look only says where this thread's clock stands.
        if at == 0 {
            return;
        }
        let pause = fair.pause(now, cpu.saturating_sub(before));
        if !pause.is_zero() {
            std::thread::sleep(pause);
            // Workers pause side by side, so each adds its part.
            turn.paused
                .fetch_add(fair::nanos(pause) / self.workers, Ordering::Relaxed);
            self.paid.set((fair.now(), cpu));
        }
    }
    /// The session gave this RUN up, or its client left or sent RESET.
    fn cancelled(&self) -> bool {
        self.cancellation
            .borrow()
            .as_ref()
            .is_some_and(|cancel| cancel.load(Ordering::Acquire))
            || self
                .reservation
                .as_deref()
                .is_some_and(Reservation::is_gone)
    }
    pub fn check_deadline(&self) -> Result<(), ExecError> {
        if self.cancelled()
            || self
                .deadline()
                .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(ExecError::TimedOut);
        }
        Ok(())
    }
    /// Gives the pool back what a finished operator held. Only while no worker runs.
    pub(super) fn trim(&self) {
        if let Some(reservation) = self.reservation.as_deref() {
            let bytes = reservation.bytes.load(Ordering::Relaxed);
            reservation.give_back(bytes.saturating_sub(self.held()));
        }
    }
    /// After a spill: the query is heavy, however little it holds now, or many that spill early
    /// would fill the pool together. While others wait, what it freed goes to them instead of
    /// being kept for later growth.
    pub(super) fn spilled(&self) -> Result<(), ExecError> {
        if let Some(own) = self.reservation.as_deref() {
            own.turn
                .needs_slot(own.turn.bytes.load(Ordering::Relaxed))?;
        }
        let wanted = |own: &Reservation| {
            let line = &own.pool.line;
            line.waiting.load(Ordering::Acquire) > 0
                || line
                    .heavy
                    .lock()
                    .expect("heavy queries")
                    .places
                    .iter()
                    .any(|places| !places.is_empty())
        };
        if self.reservation.as_deref().is_some_and(wanted) {
            self.trim();
        }
        Ok(())
    }
    /// Moves the deadline by time the query spent waiting on its consumer (a lazy
    /// result blocked until the client PULLs), so only execution time counts.
    pub fn extend_deadline(&self, by: Duration) {
        if let Some(deadline) = self.deadline.get() {
            self.deadline
                .set(deadline.checked_add(by).or(Some(deadline)));
        }
    }
    pub fn retain(&self, bytes: usize) -> Result<(), ExecError> {
        self.charge(bytes)?;
        self.used.set(self.used.get().saturating_sub(bytes));
        self.retained.set(self.retained.get().saturating_add(bytes));
        Ok(())
    }
    /// Gives back bytes an earlier `retain` kept (a hybrid batch's buffer, stripped arena
    /// properties).
    pub fn release(&self, bytes: usize) {
        self.retained.set(self.retained.get().saturating_sub(bytes));
    }
    /// [`Self::release`] for bytes [`Self::try_retain_cache`] admitted.
    pub fn release_cache(&self, bytes: usize) {
        self.cached.set(self.cached.get().saturating_sub(bytes));
        self.release(bytes);
    }
    /// Bytes operators retained, without the caches.
    pub(super) fn working(&self) -> usize {
        self.retained.get().saturating_sub(self.cached.get())
    }
    /// Restore only temporary accounting when this row leaves the pipeline.
    /// Output rows and eager collections use `retain` and survive this scope.
    pub fn scope(&self) -> Scope<'_> {
        Scope {
            budget: self,
            mark: self.used.get(),
        }
    }
    /// Independent lease for one parallel worker; keep it until results are merged.
    pub fn worker_reservation(&self) -> Option<Reservation> {
        self.reservation.as_deref().map(|parent| parent.fork())
    }
    /// A worker gets an equal share of the remaining query allowance and its own
    /// pool lease, so charging workers never concurrently mutate one reservation.
    pub fn fork<'b>(&self, parts: usize, reservation: Option<&'b Reservation>) -> Budget<'b> {
        Budget {
            limit: self.remaining() / parts.max(1),
            used: Cell::new(0),
            retained: Cell::new(0),
            cached: Cell::new(0),
            aside: Cell::new(0),
            peak: Cell::new(0),
            reservation: reservation.map(std::borrow::Cow::Borrowed),
            deadline: Cell::new(self.deadline.get()),
            ticks: Cell::new(0),
            paid: Cell::new((0, 0)),
            workers: parts.max(1) as u64,
            regex_cache: RefCell::new(RegexCache::Empty),
            search_regex: RefCell::new(None),
            list_sets: Default::default(),
            cancellation: RefCell::new(self.cancellation.borrow().clone()),
            patience: Cell::new(self.patience.get()),
            clock: self.clock,
        }
    }
    /// Whether this is one worker's share.
    pub(super) fn shared(&self) -> bool {
        self.workers > 1
    }
    /// Bytes retained so far (kept beyond the current row).
    pub(super) fn retained(&self) -> usize {
        self.retained.get()
    }
    /// Bytes this budget still holds: what coexists with a finished worker's result.
    pub fn held(&self) -> usize {
        self.used.get().saturating_add(self.retained.get())
    }
    /// The query's memory limit in bytes.
    pub(super) fn limit(&self) -> usize {
        self.limit
    }
    #[cfg(test)]
    pub fn high_water(&self) -> usize {
        self.peak.get()
    }
    /// Retain worker high-water accounting while partials and merged data coexist.
    /// On failure, leases stay with the caller until it drops the partial results.
    pub fn absorb_worker_reservations(
        &self,
        reservations: &mut [Option<Reservation>],
        high_waters: impl IntoIterator<Item = usize>,
    ) -> Result<(), ExecError> {
        self.check_deadline()?;
        let bytes = high_waters.into_iter().try_fold(0usize, usize::checked_add);
        let retained = bytes.and_then(|bytes| self.retained.get().checked_add(bytes));
        let attempted = retained.and_then(|retained| self.used.get().checked_add(retained));
        let output = self
            .reservation
            .as_deref()
            .map_or(0, Reservation::output_bytes);
        let Some(attempted) = attempted.filter(|attempted| {
            attempted
                .checked_add(output)
                .is_some_and(|total| total <= self.limit)
        }) else {
            return Err(ExecError::MemoryLimit {
                limit: self.limit,
                attempted: attempted.unwrap_or(usize::MAX),
            });
        };
        if let Some(parent) = self.reservation.as_deref() {
            for reservation in reservations.iter_mut().filter_map(Option::take) {
                parent.absorb(reservation);
            }
        }
        self.retained.set(attempted - self.used.get());
        self.peak.set(self.peak.get().max(attempted));
        Ok(())
    }
    pub fn pool_usage(&self) -> Option<QueryMemoryUsage> {
        self.reservation
            .as_deref()
            .filter(|reservation| reservation.pool.observable)
            .map(|reservation| reservation.pool.usage())
    }
    pub fn remaining(&self) -> usize {
        self.limit
            .saturating_sub(self.used.get())
            .saturating_sub(self.retained.get())
            .saturating_sub(
                self.reservation
                    .as_deref()
                    .map_or(0, Reservation::output_bytes),
            )
    }
    /// Transient charge for one slot row.
    pub fn row(&self, row: &[super::val::Val]) -> Result<(), ExecError> {
        self.charge(Self::row_bytes(row))
    }
    pub fn retain_row(&self, row: &[super::val::Val]) -> Result<(), ExecError> {
        self.retain(Self::row_bytes(row))
    }
    /// Admit the worker's owned bindings before deep-cloning strings or lists.
    pub fn clone_row(&self, row: &[super::val::Val]) -> Result<Vec<super::val::Val>, ExecError> {
        self.retain_row(row)?;
        Ok(row.to_vec())
    }
    pub(super) fn row_bytes(row: &[super::val::Val]) -> usize {
        row.iter()
            .fold(size_of::<Vec<super::val::Val>>() + 32, |sum, value| {
                sum.saturating_add(value.bytes())
            })
    }
    pub fn output(&self, row: &[Out]) -> Result<(), ExecError> {
        // The outer result vector separately retains storage for Vec headers.
        self.retain(Self::output_bytes(row).saturating_sub(size_of::<Vec<Out>>()))
    }
    pub(super) fn output_bytes(row: &[Out]) -> usize {
        size_of::<Vec<Out>>()
            + row
                .iter()
                .fold(0usize, |sum, out| sum.saturating_add(Self::out_bytes(out)))
    }
    fn node_payload_bytes(node: &NodeOut) -> usize {
        node.label
            .len()
            .saturating_add(node.element_id.as_ref().map_or(0, String::len))
            .saturating_add(map_bytes(&node.props))
    }
    fn relationship_payload_bytes(relationship: &RelationshipOut) -> usize {
        relationship
            .rel_type
            .len()
            .saturating_add(relationship.element_id.len())
            .saturating_add(
                relationship
                    .start_element_id
                    .as_ref()
                    .map_or(0, String::len),
            )
            .saturating_add(relationship.end_element_id.as_ref().map_or(0, String::len))
            .saturating_add(map_bytes(&relationship.props))
    }
    fn out_bytes(out: &Out) -> usize {
        size_of::<Out>().saturating_add(match out {
            Out::Value(v) => value_bytes(v),
            Out::Node(n) => Self::node_payload_bytes(n),
            Out::Relationship(r) => Self::relationship_payload_bytes(r),
            Out::Path(p) => {
                p.nodes
                    .iter()
                    .map(|n| size_of::<Out>().saturating_add(Self::node_payload_bytes(n)))
                    .chain(p.rels.iter().map(|r| {
                        size_of::<Out>().saturating_add(Self::relationship_payload_bytes(r))
                    }))
                    .fold(0usize, usize::saturating_add)
            }
            Out::List(items) => items
                .iter()
                .map(Self::out_bytes)
                .fold(0usize, usize::saturating_add),
            Out::Map(map) => map
                .iter()
                .map(|(k, v)| {
                    k.len()
                        .saturating_add(64)
                        .saturating_add(Self::out_bytes(v))
                })
                .fold(0usize, usize::saturating_add),
        })
    }
}
pub(super) struct Scope<'a> {
    budget: &'a Budget<'a>,
    mark: usize,
}
impl Drop for Scope<'_> {
    fn drop(&mut self) {
        self.budget.used.set(self.mark);
    }
}
pub(super) fn map_bytes(map: &BTreeMap<String, Value>) -> usize {
    map.iter()
        .fold(size_of::<BTreeMap<String, Value>>(), |sum, (key, value)| {
            sum.saturating_add(128)
                .saturating_add(key.len())
                .saturating_add(value_bytes(value))
        })
}
pub(super) fn value_bytes(value: &Value) -> usize {
    size_of::<Value>().saturating_add(match value {
        Value::Str(s) => s.len(),
        Value::Bytes(b) => b.len(),
        Value::List(items) => items
            .iter()
            .fold(0usize, |sum, v| sum.saturating_add(value_bytes(v))),
        Value::Map(items) => map_bytes(items),
        _ => 0,
    })
}

/// Charges work done outside the Cypher executor (a virtual-graph engine) against
/// the same query memory pool, deadline and cancellation as a native RUN.
/// Dropping it releases its pool reservation.
pub struct ExternalQueryBudget {
    budget: Budget<'static>,
    limits: ExecutionLimits,
    pool: Arc<QueryMemoryPool>,
    cancellation: Arc<AtomicBool>,
}
impl ExternalQueryBudget {
    pub fn begin(
        limits: &ExecutionLimits,
        pool: &Arc<QueryMemoryPool>,
        cancellation: Arc<AtomicBool>,
    ) -> Result<Self, ExecError> {
        let budget = Budget::owned(*limits, Reservation::new(Arc::clone(pool)));
        budget.set_cancellation(Arc::clone(&cancellation));
        budget.check_deadline()?;
        Ok(Self {
            budget,
            limits: *limits,
            pool: Arc::clone(pool),
            cancellation,
        })
    }
    /// What a native RUN under this budget gets: its limits, pool and cancellation flag.
    pub(super) fn limits(&self) -> ExecutionLimits {
        self.limits
    }
    pub(super) fn pool(&self) -> Arc<QueryMemoryPool> {
        Arc::clone(&self.pool)
    }
    pub fn cancellation(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancellation)
    }
    pub fn charge(&self, bytes: usize) -> Result<(), ExecError> {
        self.budget.charge(bytes)
    }
    /// [`super::QueryTransaction::parse`] under this budget.
    pub fn parse(&self, text: &str) -> Result<super::Parsed, ExecError> {
        super::parse_admitted(text, &self.budget, false)
    }
    pub fn check(&self) -> Result<(), ExecError> {
        if self.budget.cancelled() {
            return Err(ExecError::TimedOut);
        }
        self.budget.check_deadline()
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.budget.deadline()
    }
    /// Moves the deadline by time spent waiting on the consumer; see [`Budget::extend_deadline`].
    pub fn extend_deadline(&self, by: Duration) {
        self.budget.extend_deadline(by)
    }
    /// Reserves `bytes` a warehouse scan holds (its buffered rows, or its DuckDB temp table) until
    /// the lease drops. Like [`Self::retain_output`] it outlives this budget.
    pub fn lease(&self, bytes: usize) -> Result<QueryOutputLease, ExecError> {
        self.budget.lease(bytes)
    }
    /// Reserves the materialised result from the same pool and returns the lease that keeps it
    /// reserved. It outlives this budget; the owner of the rows drops it once they are consumed.
    pub fn retain_output(
        &self,
        output: &super::QueryOutput,
    ) -> Result<QueryOutputLease, ExecError> {
        let bytes = output.rows.iter().fold(0usize, |sum, row| {
            sum.saturating_add(Budget::output_bytes(row))
        });
        self.budget.output_lease(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};

    thread_local! {
        static ACCOUNTING_ALLOCATED: Cell<Option<usize>> = const { Cell::new(None) };
        /// Calls of [`Budget::grow`] and [`Budget::look_at_the_clock`].
        pub(super) static GROWS: Cell<usize> = const { Cell::new(0) };
        pub(super) static LOOKS: Cell<usize> = const { Cell::new(0) };
    }

    struct AccountingAllocator;

    fn track_allocation(bytes: usize) {
        // Const TLS needs no allocation; teardown can make it unavailable.
        let _ = ACCOUNTING_ALLOCATED.try_with(|counter| {
            if let Some(total) = counter.get() {
                counter.set(Some(total.saturating_add(bytes)));
            }
        });
    }

    unsafe impl GlobalAlloc for AccountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            track_allocation(layout.size());
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            track_allocation(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            track_allocation(size);
            unsafe { System.realloc(ptr, layout, size) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static ACCOUNTING_ALLOCATOR: AccountingAllocator = AccountingAllocator;

    #[test]
    fn shared_admission_tracks_worker_transfer_and_output_lifetime() {
        let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(|| 1000));
        let pool = Arc::new(QueryMemoryPool::new(1000));
        pool.set_shared_admission(Arc::clone(&ledger));
        let parent = Reservation::new(Arc::clone(&pool));
        let worker = Reservation::new(Arc::clone(&pool));
        parent.grow_to(100).unwrap();
        worker.grow_to(200).unwrap();
        parent.absorb(worker);
        assert_eq!(ledger.reserved(), 300);
        let output = parent.reserve_output(50, 1000).unwrap();
        drop(parent);
        assert_eq!(ledger.reserved(), 50);
        drop(output);
        assert_eq!(ledger.reserved(), 0);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }
    #[test]
    fn shared_admission_refusal_and_local_failure_release_provisional_credit() {
        let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(|| 100));
        let pool = Arc::new(QueryMemoryPool::new(50));
        pool.set_shared_admission(Arc::clone(&ledger));
        let query = Reservation::new(Arc::clone(&pool));
        assert!(query.grow_to(60).is_err());
        assert_eq!(ledger.reserved(), 0);
        let ingress = ledger.reserve(60).unwrap();
        assert!(matches!(
            query.grow_to(50),
            Err(ExecError::ProcessMemoryLimit { .. })
        ));
        assert_eq!(pool.usage().reserved_bytes, 0);
        drop(ingress);
        query.grow_to(50).unwrap();
        assert_eq!(ledger.reserved(), 50);
        drop(query);
        assert_eq!(ledger.reserved(), 0);
    }
    /// A scan charges several times for each node: a row that fits in what the query already has
    /// must not go to the pool again, nor read the clock on every call.
    #[test]
    fn charges_within_what_the_query_has_stay_off_the_pool_and_the_clock() {
        let own = Reservation::new(Arc::new(QueryMemoryPool::new(10_000)));
        let limits = ExecutionLimits {
            memory_bytes: 10_000,
            timeout: Some(Duration::from_secs(3600)),
        };
        let budget = Budget::new(limits, Some(&own));
        let gone = Arc::new(AtomicBool::new(false));
        own.watch_client(Arc::clone(&gone));
        for _ in 0..320 {
            let _row = budget.scope();
            budget.charge(100).unwrap();
        }
        assert_eq!((GROWS.get(), LOOKS.get()), (1, 10));
        // Every call still sees at once that the client left.
        gone.store(true, Ordering::Release);
        assert!(matches!(budget.charge(100), Err(ExecError::TimedOut)));
    }
    /// What a query collects a row at a time takes room in steps, but only while there is plenty,
    /// and it is refused at the same byte as ever.
    #[test]
    fn a_large_query_grows_by_steps_while_the_pool_is_half_empty() {
        let (row, limit) = (100, 4 * GROWS_BY_STEPS);
        let pool = Arc::new(QueryMemoryPool::new(limit));
        let own = Reservation::new(Arc::clone(&pool));
        let limits = ExecutionLimits {
            memory_bytes: 2 * limit,
            timeout: None,
        };
        let budget = Budget::new(limits, Some(&own));
        let held = || pool.usage().reserved_bytes;
        budget.charge(GROWS_BY_STEPS).unwrap();
        assert_eq!(held(), GROWS_BY_STEPS);
        let before = GROWS.get();
        (0..1000).for_each(|_| budget.charge(row).unwrap());
        assert_eq!(GROWS.get() - before, 2);
        let mut used = GROWS_BY_STEPS + 1000 * row;
        while budget.charge(row).is_ok() {
            used += row;
            assert!(held() >= used && held() - used <= WAIT_STEP);
            assert!(used <= limit / 2 + WAIT_STEP || held() == used);
        }
        assert!(used <= limit && limit - used < row);
    }
    #[test]
    fn ledger_installation_does_not_retroactively_charge_existing_lease() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        let old = Reservation::new(Arc::clone(&pool));
        old.grow_to(10).unwrap();
        let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(|| 100));
        pool.set_shared_admission(Arc::clone(&ledger));
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 100,
                timeout: None,
            },
            Some(&old),
        );
        let worker = budget.worker_reservation().unwrap();
        worker.grow_to(10).unwrap();
        old.absorb(worker);
        let output = old.reserve_output(10, 100).unwrap();
        drop(budget);
        drop(old);
        drop(output);
        assert_eq!(ledger.reserved(), 0);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }
    #[test]
    fn output_vector_growth_is_admitted_before_allocating() {
        use brainwire_store::db::{Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let vars = plan::Vars::default();
        let params = BTreeMap::new();
        for rows in [vec![vec![val::Val::Null; 8192]], vec![vec![]; 8192]] {
            let input_bytes = rows.iter().map(|row| Budget::row_bytes(row)).sum::<usize>();
            let budget = Budget::new(
                ExecutionLimits {
                    memory_bytes: input_bytes + (64 << 10),
                    timeout: None,
                },
                None,
            );
            budget.charge(input_bytes).unwrap();
            let ctx = Context {
                txn: &txn,
                catalog: &catalog,
                params: &params,
                budget: &budget,
                visibility: None,
                checkpoint_dir: None,
                vars: &vars,
                cache: None,
                param_vals: None,
                in_sets: None,
                partition: None,
                hybrid: None,
            };
            ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
            let result = run::output_rows(&ctx, &budget, vec![], rows);
            let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
            assert!(matches!(result, Err(ExecError::MemoryLimit { .. })));
            assert!(
                allocated < 8192,
                "allocated {allocated} bytes before rejecting output storage"
            );
        }
    }

    #[test]
    fn nested_output_storage_is_admitted_before_materializing() {
        use brainwire_store::db::{Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let vars = plan::Vars::default();
        let params = BTreeMap::new();
        for value in [
            val::Val::List(vec![val::Val::Null; 8192].into()),
            val::Val::List(vec![val::Val::Node(NodeId(1)); 8192].into()),
            val::Val::Map((0..8192).map(|i| (i.to_string(), val::Val::Null)).collect()),
            val::Val::Map(
                (0..8192)
                    .map(|i| (i.to_string(), val::Val::Node(NodeId(1))))
                    .collect(),
            ),
            val::Val::Path(Box::new(val::PathVal {
                nodes: vec![NodeId(1); 8192],
                rels: vec![],
            })),
        ] {
            let input_bytes = value.bytes();
            let budget = Budget::new(
                ExecutionLimits {
                    memory_bytes: input_bytes + (64 << 10),
                    timeout: None,
                },
                None,
            );
            budget.charge(input_bytes).unwrap();
            let ctx = Context {
                txn: &txn,
                catalog: &catalog,
                params: &params,
                budget: &budget,
                visibility: None,
                checkpoint_dir: None,
                vars: &vars,
                cache: None,
                param_vals: None,
                in_sets: None,
                partition: None,
                hybrid: None,
            };
            ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
            let result = graph::out(&ctx, value);
            let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
            assert!(matches!(result, Err(ExecError::MemoryLimit { .. })));
            assert!(
                allocated < 8192,
                "allocated {allocated} bytes before rejecting nested storage"
            );
        }
    }

    #[test]
    fn output_temporary_credit_is_reused_and_outer_headers_are_retained_once() {
        use brainwire_store::db::{Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let vars = plan::Vars::default();
        let params = BTreeMap::new();
        let limit = 64 << 10;
        let pool = Arc::new(QueryMemoryPool::new(limit));
        let reservation = Reservation::new(Arc::clone(&pool));
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: limit,
                timeout: None,
            },
            Some(&reservation),
        );
        let ctx = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        for _ in 0..1000 {
            let output =
                graph::output_row(&ctx, vec![val::Val::List(vec![val::Val::Null; 64].into())])
                    .unwrap();
            assert_eq!(budget.remaining(), limit);
            drop(output);
        }
        assert!(matches!(
            graph::output_row(
                &ctx,
                vec![val::Val::List(vec![val::Val::Null; 8192].into())]
            ),
            Err(ExecError::MemoryLimit { .. })
        ));
        assert_eq!(budget.remaining(), limit);
        let rows = (0..5).map(|_| vec![val::Val::Null]).filter(|_| true);
        let output = run::output_rows(&ctx, &budget, vec![], rows).unwrap();
        let expected = output.rows.capacity() * size_of::<Vec<Out>>()
            + output
                .rows
                .iter()
                .map(|row| Budget::output_bytes(row) - size_of::<Vec<Out>>())
                .sum::<usize>();
        assert_eq!(budget.remaining(), limit - expected);
        drop(output);
        drop(budget);
        assert!(pool.usage().reserved_bytes > 0);
        drop(reservation);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn functions_do_not_copy_their_already_admitted_argument() {
        use brainwire_store::db::{Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let vars = plan::Vars::default();
        let nested = || {
            Value::Map(BTreeMap::from([(
                "body".into(),
                Value::List(vec![Value::Str("x".repeat(1 << 20))]),
            )]))
        };
        for (name, argument, expected) in [
            (
                "size",
                Value::Str("x".repeat(1 << 20)),
                val::Val::Int(1 << 20),
            ),
            (
                "size",
                Value::List(vec![Value::Str("x".repeat(1 << 20))]),
                val::Val::Int(1),
            ),
            (
                "isempty",
                Value::List(vec![Value::Str("x".repeat(1 << 20))]),
                val::Val::Bool(false),
            ),
            (
                "isempty",
                Value::Map(BTreeMap::from([(
                    "body".into(),
                    Value::Str("x".repeat(1 << 20)),
                )])),
                val::Val::Bool(false),
            ),
            (
                "exists",
                Value::Map(BTreeMap::from([(
                    "body".into(),
                    Value::Str("x".repeat(1 << 20)),
                )])),
                val::Val::Bool(true),
            ),
            (
                "valuetype",
                Value::List(vec![Value::Str("x".repeat(1 << 20))]),
                val::Val::Str("LIST<ANY> NOT NULL".into()),
            ),
            ("valuetype", nested(), val::Val::Str("MAP NOT NULL".into())),
            (
                "head",
                Value::List(vec![nested(), Value::Null]),
                val::Val::from(&nested()),
            ),
            (
                "last",
                Value::List(vec![Value::Null, nested()]),
                val::Val::from(&nested()),
            ),
            (
                "tail",
                Value::List(vec![Value::Null, nested()]),
                val::Val::List(vec![val::Val::from(&nested())].into()),
            ),
            (
                "reverse",
                Value::List(vec![Value::Null, nested()]),
                val::Val::List(vec![val::Val::from(&nested()), val::Val::Null].into()),
            ),
        ] {
            let param_vals = BTreeMap::from([("argument".into(), val::Val::from(&argument))]);
            let params = BTreeMap::from([("argument".into(), argument)]);
            let budget = Budget::new(
                ExecutionLimits {
                    memory_bytes: if matches!(name, "head" | "last" | "tail" | "reverse") {
                        4 << 20
                    } else {
                        (1 << 20) + (64 << 10)
                    },
                    timeout: None,
                },
                None,
            );
            let ctx = Context {
                txn: &txn,
                catalog: &catalog,
                params: &params,
                budget: &budget,
                visibility: None,
                checkpoint_dir: None,
                vars: &vars,
                cache: None,
                param_vals: Some(&param_vals),
                in_sets: None,
                partition: None,
                hybrid: None,
            };
            let expr = Expr::Call {
                name: name.into(),
                distinct: false,
                args: vec![Expr::Param("argument".into())],
            };
            ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
            let result = eval::eval(&expr, &[], &ctx);
            let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
            assert_eq!(result.unwrap(), expected);
            assert!(
                allocated < (1 << 20) + (64 << 10),
                "{name} copied a large argument beyond its admitted allocation: {allocated}"
            );
        }
    }

    #[test]
    fn moved_function_arguments_preserve_unicode_nulls_and_shared_parameters() {
        use brainwire_store::db::{Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let params = BTreeMap::from([(
            "items".into(),
            Value::List(vec![Value::Str("é".into()), Value::Str("🦀".into())]),
        )]);
        let output = execute(
            &db,
            "RETURN reverse($items), head($items), last($items), tail($items), $items, reverse('é🦀'), head([]), last([]), tail([]), reverse(null), head(null), last(null), tail(null), valueType(null)",
            &params,
        ).unwrap();
        let list = |values: &[&str]| {
            Out::Value(Value::List(
                values.iter().map(|s| Value::Str((*s).into())).collect(),
            ))
        };
        assert_eq!(
            output.rows,
            vec![vec![
                list(&["🦀", "é"]),
                Out::Value(Value::Str("é".into())),
                Out::Value(Value::Str("🦀".into())),
                list(&["🦀"]),
                list(&["é", "🦀"]),
                Out::Value(Value::Str("🦀é".into())),
                Out::Value(Value::Null),
                Out::Value(Value::Null),
                list(&[]),
                Out::Value(Value::Null),
                Out::Value(Value::Null),
                Out::Value(Value::Null),
                Out::Value(Value::Null),
                Out::Value(Value::Str("NULL".into())),
            ]]
        );
        for function in ["head", "last", "tail", "reverse"] {
            assert!(matches!(
                execute(&db, &format!("RETURN {function}(1)"), &BTreeMap::new()),
                Err(ExecError::Statement { .. })
            ));
        }
    }

    #[test]
    fn map_projection_does_not_clone_unselected_payloads() {
        use brainwire_store::db::{Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let params = BTreeMap::new();
        let vars = plan::Vars::default();
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 64 << 10,
                timeout: None,
            },
            None,
        );
        let ctx = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        let plan = plan::plan(&parse("WITH {} AS doc RETURN doc{.title}").unwrap(), &ctx).unwrap();
        let ctx = Context {
            vars: &plan.vars,
            ..ctx
        };
        let row = vec![val::Val::Map(BTreeMap::from([
            ("title".into(), val::Val::Str("small".into())),
            ("body".into(), val::Val::Str("x".repeat(1 << 20))),
        ]))];
        let expr = Expr::MapProjection {
            var: "doc".into(),
            items: vec![MapItem::Prop("title".into())],
        };
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let value = eval::eval(&expr, &row, &ctx).unwrap();
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        assert_eq!(
            value,
            val::Val::Map(BTreeMap::from([(
                "title".into(),
                val::Val::Str("small".into())
            )]))
        );
        assert!(
            allocated < 64 << 10,
            "small projection allocated {allocated} bytes from an unrelated 1 MiB property"
        );
        let expr = Expr::Index(
            Box::new(Expr::Var("doc".into())),
            Box::new(Expr::Literal(Value::Str("title".into()))),
        );
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let result = eval::eval(&expr, &row, &ctx);
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        assert_eq!(result.unwrap(), val::Val::Str("small".into()));
        assert!(
            allocated < 64 << 10,
            "dynamic map access copied {allocated} bytes"
        );
        let list_row = vec![val::Val::List(
            vec![
                val::Val::Str("small".into()),
                val::Val::Str("x".repeat(1 << 20)),
            ]
            .into(),
        )];
        for index in [0, -2] {
            let expr = Expr::Index(
                Box::new(Expr::Var("doc".into())),
                Box::new(Expr::Literal(Value::Int(index))),
            );
            ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
            let result = eval::eval(&expr, &list_row, &ctx);
            let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
            assert_eq!(result.unwrap(), val::Val::Str("small".into()));
            assert!(
                allocated < 64 << 10,
                "dynamic list access copied {allocated} bytes"
            );
        }
        for index in [Value::Int(2), Value::Int(-3), Value::Null] {
            let expr = Expr::Index(
                Box::new(Expr::Var("doc".into())),
                Box::new(Expr::Literal(index)),
            );
            assert_eq!(eval::eval(&expr, &list_row, &ctx).unwrap(), val::Val::Null);
        }
        let invalid = Expr::Index(
            Box::new(Expr::Var("doc".into())),
            Box::new(Expr::Literal(Value::Bool(true))),
        );
        assert!(matches!(
            eval::eval(&invalid, &list_row, &ctx),
            Err(ExecError::Statement { .. })
        ));
        let large = Expr::Index(
            Box::new(Expr::Var("doc".into())),
            Box::new(Expr::Literal(Value::Int(-1))),
        );
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let denied = eval::eval(&large, &list_row, &ctx);
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        assert!(matches!(denied, Err(ExecError::MemoryLimit { .. })));
        assert!(
            allocated < 64 << 10,
            "denied list item allocated {allocated} bytes"
        );
        for expr in [
            Expr::Prop(Box::new(Expr::Var("doc".into())), "body".into()),
            Expr::MapProjection {
                var: "doc".into(),
                items: vec![MapItem::Prop("body".into())],
            },
        ] {
            ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
            let result = eval::eval(&expr, &row, &ctx);
            let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
            assert!(matches!(result, Err(ExecError::MemoryLimit { .. })));
            assert!(
                allocated < 64 << 10,
                "denied property allocated {allocated} bytes before admission"
            );
        }
        let large_budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 8 << 20,
                timeout: None,
            },
            None,
        );
        let ctx = Context {
            budget: &large_budget,
            ..ctx
        };
        let expr = Expr::Slice(
            Box::new(Expr::Literal(Value::List(vec![Value::Str(
                "x".repeat(1 << 20),
            )]))),
            Some(Box::new(Expr::Literal(Value::Int(0)))),
            None,
        );
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let result = eval::eval(&expr, &[], &ctx);
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        let val::Val::List(items) = result.unwrap() else {
            panic!("expected a sliced list")
        };
        assert_eq!(items.len(), 1);
        let val::Val::Str(payload) = &items[0] else {
            panic!("expected string payload")
        };
        assert_eq!(payload.len(), 1 << 20);
        assert!(
            allocated < (1 << 20) + (64 << 10),
            "owned slice recopied selected payload: {allocated}"
        );
        let narrow = Expr::Slice(
            Box::new(Expr::Literal(Value::List(vec![Value::Null; 10000]))),
            Some(Box::new(Expr::Literal(Value::Int(0)))),
            Some(Box::new(Expr::Literal(Value::Int(1)))),
        );
        let val::Val::List(items) = eval::eval(&narrow, &[], &ctx).unwrap() else {
            panic!("expected list")
        };
        assert_eq!(items.len(), 1);
        assert!(
            items.capacity() <= 2,
            "narrow slice retained source capacity {}",
            items.capacity()
        );
        for (from, to, expected) in [
            (Some(-2), Some(-1), vec![2]),
            (Some(3), Some(1), vec![]),
            (None, None, vec![1, 2, 3]),
            (Some(-99), Some(99), vec![1, 2, 3]),
        ] {
            let bound = |value: Option<i64>| value.map(|n| Box::new(Expr::Literal(Value::Int(n))));
            let expr = Expr::Slice(
                Box::new(Expr::Literal(Value::List(vec![
                    Value::Int(1),
                    Value::Int(2),
                    Value::Int(3),
                ]))),
                bound(from),
                bound(to),
            );
            assert_eq!(
                eval::eval(&expr, &[], &ctx).unwrap(),
                val::Val::List(expected.into_iter().map(val::Val::Int).collect())
            );
        }
        for bound in [Value::Null, Value::Bool(true)] {
            let expr = Expr::Slice(
                Box::new(Expr::Literal(Value::List(vec![Value::Int(1)]))),
                Some(Box::new(Expr::Literal(bound.clone()))),
                None,
            );
            let result = eval::eval(&expr, &[], &ctx);
            if bound == Value::Null {
                assert_eq!(result.unwrap(), val::Val::Null);
            } else {
                assert!(matches!(result, Err(ExecError::Statement { .. })));
            }
        }
    }

    #[test]
    fn map_projection_admits_selected_fields_cumulatively() {
        use brainwire_store::db::{Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let params = BTreeMap::new();
        let vars = plan::Vars::default();
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 64 << 10,
                timeout: None,
            },
            None,
        );
        let ctx = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        let plan = plan::plan(&parse("WITH {} AS doc RETURN doc{.a,.b}").unwrap(), &ctx).unwrap();
        let ctx = Context {
            vars: &plan.vars,
            ..ctx
        };
        let row = vec![val::Val::Map(BTreeMap::from([
            ("a".into(), val::Val::Str("x".repeat(40 << 10))),
            ("b".into(), val::Val::Str("y".repeat(40 << 10))),
        ]))];
        let expr = Expr::MapProjection {
            var: "doc".into(),
            items: vec![MapItem::Prop("a".into()), MapItem::Prop("b".into())],
        };
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let result = eval::eval(&expr, &row, &ctx);
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        assert!(matches!(result, Err(ExecError::MemoryLimit { .. })));
        assert!(
            allocated < 64 << 10,
            "projection copied more selected fields than admitted: {allocated}"
        );
    }

    #[test]
    fn path_output_accounting_borrows_properties_without_allocating() {
        let node = NodeOut {
            id: NodeId(1),
            label: "Document".into(),
            props: BTreeMap::from([("body".into(), Value::Str("n".repeat(64 << 10)))]),
            element_id: None,
        };
        let rel = RelationshipOut {
            id: 2,
            element_id: "relationship-2".into(),
            start: NodeId(1),
            end: NodeId(1),
            start_element_id: None,
            end_element_id: None,
            rel_type: "REFERENCES".into(),
            props: BTreeMap::from([("body".into(), Value::Str("r".repeat(64 << 10)))]),
        };
        let expected = size_of::<Vec<Out>>()
            + size_of::<Out>()
            + Budget::out_bytes(&Out::Node(node.clone()))
            + Budget::out_bytes(&Out::Relationship(rel.clone()));
        let row = [Out::Path(PathOut {
            nodes: vec![node],
            rels: vec![rel],
        })];
        ACCOUNTING_ALLOCATED.with(|counter| counter.set(Some(0)));
        let estimated = Budget::output_bytes(&row);
        let allocated = ACCOUNTING_ALLOCATED.with(|counter| counter.replace(None).unwrap());
        assert_eq!(
            estimated, expected,
            "path accounting must preserve its byte estimate"
        );
        assert_eq!(
            allocated, 0,
            "estimating path output must not clone its properties"
        );
    }

    #[test]
    fn regex_cache_credit_is_exact_and_worker_starts_empty() {
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 4096,
                timeout: None,
            },
            None,
        );
        parent.retain(77).unwrap();
        assert!(parent.try_retain_cache(128, 0).unwrap());
        let regex = regex_automata::meta::Regex::new(r"\Aa\z").unwrap();
        parent.store_regex("a".into(), regex, 128);
        assert_eq!(parent.cached_regex_match("a", "a"), Some(true));
        let worker = parent.fork(1, None);
        assert!(worker.regex_cache_empty());
        assert_eq!(worker.cached_regex_match("a", "a"), None);
        assert_eq!(parent.cached_regex_match("b", "a"), None);
        assert!(!parent.regex_cache_empty());
        assert_eq!(parent.remaining(), 4096 - 77);
        assert_eq!(parent.cached_regex_match("a", "a"), None);
    }

    #[test]
    fn optional_cache_admission_skips_pool_pressure_without_partial_charge() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let parent_reservation = Reservation::new(Arc::clone(&pool));
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 1000,
                timeout: None,
            },
            Some(&parent_reservation),
        );
        parent.charge(100).unwrap();
        let competing = Reservation::new(Arc::clone(&pool));
        competing.grow_to(800).unwrap();
        assert!(!parent.try_retain_cache(200, 0).unwrap());
        assert_eq!(parent.remaining(), 900);
        assert_eq!(parent.high_water(), 100);
        assert_eq!(pool.usage().reserved_bytes, 900);
        drop(competing);
        assert!(!parent.try_retain_cache(1000, 0).unwrap());
        assert_eq!(parent.remaining(), 900);
        assert_eq!(pool.usage().reserved_bytes, 100);
        assert!(parent.try_retain_cache(200, 100).unwrap());
        assert_eq!(parent.remaining(), 700);
        assert_eq!(parent.high_water(), 400);
        assert_eq!(pool.usage().reserved_bytes, 400);
        parent
            .deadline
            .set(Some(Instant::now() - Duration::from_secs(1)));
        assert!(matches!(
            parent.try_retain_cache(1, 0),
            Err(ExecError::TimedOut)
        ));
    }

    #[test]
    fn parallel_worker_allocations_reserve_shared_pool_capacity() {
        let pool = Arc::new(QueryMemoryPool::new(700));
        let parent_reservation = Reservation::new(Arc::clone(&pool));
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 1000,
                timeout: None,
            },
            Some(&parent_reservation),
        );
        parent.charge(100).unwrap();
        let worker_reservation = parent.worker_reservation();
        let worker = parent.fork(2, worker_reservation.as_ref());
        worker.charge(400).unwrap();
        assert_eq!(pool.usage().reserved_bytes, 500);
        let competing = Reservation::new(Arc::clone(&pool));
        assert!(matches!(
            competing.grow_to(300),
            Err(ExecError::MemoryPoolExhausted { .. })
        ));
    }

    #[test]
    fn joining_workers_transfers_accounting_without_double_reserving_or_leaking() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        {
            let parent_reservation = Reservation::new(Arc::clone(&pool));
            let parent = Budget::new(
                ExecutionLimits {
                    memory_bytes: 1000,
                    timeout: None,
                },
                Some(&parent_reservation),
            );
            parent.charge(100).unwrap();
            let mut leases: Vec<_> = (0..2).map(|_| parent.worker_reservation()).collect();
            for lease in &leases {
                parent.fork(2, lease.as_ref()).retain(200).unwrap();
            }
            assert_eq!(pool.usage().reserved_bytes, 500);
            parent
                .absorb_worker_reservations(&mut leases, [200, 200])
                .unwrap();
            assert_eq!(pool.usage().reserved_bytes, 500);
            assert_eq!(parent.remaining(), 500);
            {
                let _scope = parent.scope();
                parent.charge(100).unwrap();
            }
            assert_eq!(parent.remaining(), 500);
            assert_eq!(pool.usage().reserved_bytes, 600);
        }
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn oversized_worker_input_is_rejected_before_clone() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        let reservation = Reservation::new(Arc::clone(&pool));
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 4096,
                timeout: None,
            },
            Some(&reservation),
        );
        let lease = parent.worker_reservation();
        let worker = parent.fork(2, lease.as_ref());
        let row = vec![super::super::val::Val::Str("x".repeat(1024))];
        assert!(matches!(
            worker.clone_row(&row),
            Err(ExecError::MemoryPoolExhausted { .. })
        ));
        assert_eq!(worker.high_water(), 0);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn worker_high_water_is_adopted_without_a_shared_pool() {
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 1000,
                timeout: None,
            },
            None,
        );
        parent.charge(100).unwrap();
        let worker = parent.fork(2, None);
        {
            let _scope = worker.scope();
            worker.charge(400).unwrap();
        }
        assert_eq!(worker.high_water(), 400);
        let mut leases = vec![None];
        parent
            .absorb_worker_reservations(&mut leases, [worker.high_water()])
            .unwrap();
        assert_eq!(parent.remaining(), 500);
        assert!(matches!(
            parent.charge(501),
            Err(ExecError::MemoryLimit { .. })
        ));
    }

    #[test]
    fn rejected_adoption_and_panicking_worker_release_their_leases() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let parent_reservation = Reservation::new(Arc::clone(&pool));
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 300,
                timeout: None,
            },
            Some(&parent_reservation),
        );
        parent.charge(100).unwrap();
        let worker = parent.worker_reservation().unwrap();
        worker.grow_to(250).unwrap();
        let mut leases = vec![Some(worker)];
        assert!(matches!(
            parent.absorb_worker_reservations(&mut leases, [250]),
            Err(ExecError::MemoryLimit {
                limit: 300,
                attempted: 350
            })
        ));
        assert_eq!(pool.usage().reserved_bytes, 350);
        assert!(leases[0].is_some());
        drop(leases);
        assert_eq!(pool.usage().reserved_bytes, 100);
        assert_eq!(parent.remaining(), 200);
        let pool_for_panic = Arc::clone(&pool);
        assert!(std::panic::catch_unwind(move || {
            let worker = Reservation::new(pool_for_panic);
            worker.grow_to(200).unwrap();
            panic!("synthetic worker panic");
        })
        .is_err());
        assert_eq!(pool.usage().reserved_bytes, 100);
        drop(parent_reservation);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn deadline_failure_keeps_worker_leases_until_caller_releases_results() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let reservation = Reservation::new(Arc::clone(&pool));
        let parent = Budget::new(
            ExecutionLimits {
                memory_bytes: 1000,
                timeout: None,
            },
            Some(&reservation),
        );
        let mut leases = vec![parent.worker_reservation()];
        parent.fork(1, leases[0].as_ref()).retain(400).unwrap();
        parent
            .deadline
            .set(Some(Instant::now() - Duration::from_secs(1)));
        assert!(matches!(
            parent.absorb_worker_reservations(&mut leases, [400]),
            Err(ExecError::TimedOut)
        ));
        assert_eq!(pool.usage().reserved_bytes, 400);
        assert!(leases[0].is_some());
        drop(leases);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn racing_reservations_never_exceed_capacity_or_leak() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let barrier = Arc::new(std::sync::Barrier::new(17));
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let pool = Arc::clone(&pool);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    let reservation = Reservation::new(pool);
                    barrier.wait();
                    let result = reservation.grow_to(160);
                    barrier.wait();
                    barrier.wait();
                    if result.is_ok() {
                        assert_eq!(reservation.bytes.load(Ordering::Relaxed), 160);
                    }
                });
            }
            barrier.wait();
            barrier.wait();
            assert_eq!(pool.usage().reserved_bytes, 960);
            assert_eq!(pool.usage().peak_bytes, 960);
            assert_eq!(pool.usage().rejections, 10);
            barrier.wait();
        });
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn sampled_process_headroom_is_shared_by_all_live_reservations() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let headroom = Arc::new(AtomicUsize::new(100));
        let sampled = Arc::clone(&headroom);
        pool.set_process_headroom(move || sampled.load(Ordering::Relaxed));
        let first = Reservation::new(Arc::clone(&pool));
        let second = Reservation::new(Arc::clone(&pool));
        first.grow_to(60).unwrap();
        assert!(matches!(
            first.grow_to(120),
            Err(ExecError::ProcessMemoryLimit {
                requested: 60,
                available: 40
            })
        ));
        assert!(matches!(
            second.grow_to(60),
            Err(ExecError::ProcessMemoryLimit {
                requested: 60,
                available: 40
            })
        ));
        assert_eq!(pool.usage().reserved_bytes, 60);
        drop(first);
        second.grow_to(60).unwrap();
        headroom.store(160, Ordering::Relaxed);
        second.grow_to(120).unwrap();
        headroom.store(100, Ordering::Relaxed);
        assert!(matches!(
            second.grow_to(121),
            Err(ExecError::ProcessMemoryLimit {
                requested: 1,
                available: 0
            })
        ));
        drop(second);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn racing_reservations_cannot_reuse_the_same_process_headroom() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        pool.set_process_headroom(|| 100);
        let barrier = Arc::new(std::sync::Barrier::new(17));
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let pool = Arc::clone(&pool);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    let reservation = Reservation::new(pool);
                    barrier.wait();
                    let result = reservation.grow_to(60);
                    barrier.wait();
                    barrier.wait();
                    if result.is_ok() {
                        assert_eq!(reservation.bytes.load(Ordering::Relaxed), 60);
                    }
                });
            }
            barrier.wait();
            barrier.wait();
            assert_eq!(pool.usage().reserved_bytes, 60);
            assert_eq!(pool.usage().peak_bytes, 60);
            assert_eq!(pool.usage().rejections, 15);
            barrier.wait();
        });
        assert_eq!(pool.usage().reserved_bytes, 0);
    }
    #[test]
    fn retained_output_counts_against_execution_and_releases_on_drop() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let reservation = Reservation::new(Arc::clone(&pool));
        reservation.grow_to(20).unwrap();
        let output = reservation.reserve_output(60, 100).unwrap();
        assert_eq!(pool.usage().reserved_bytes, 80);
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 100,
                timeout: None,
            },
            Some(&reservation),
        );
        assert!(matches!(
            budget.charge(50),
            Err(ExecError::MemoryLimit { .. })
        ));
        assert!(reservation.reserve_output(21, 100).is_err());
        drop(output);
        budget.charge(50).unwrap();
        assert_eq!(pool.usage().reserved_bytes, 50);
        drop(budget);
        drop(reservation);
        assert_eq!(pool.usage().reserved_bytes, 0);
    }

    #[test]
    fn racing_output_leases_share_the_statement_and_pool_capacity() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        let reservation = Reservation::new(Arc::clone(&pool));
        reservation.grow_to(50).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(9));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let reservation = reservation.clone();
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    let output = reservation.reserve_output(100, 500);
                    barrier.wait();
                    barrier.wait();
                    drop(output);
                });
            }
            barrier.wait();
            barrier.wait();
            assert_eq!(reservation.output_bytes(), 400);
            assert_eq!(pool.usage().reserved_bytes, 450);
            barrier.wait();
        });
        assert_eq!(reservation.output_bytes(), 0);
        assert_eq!(pool.usage().reserved_bytes, 50);
        // A global-pool refusal must return the statement credit immediately.
        let tiny = Arc::new(QueryMemoryPool::new(10));
        let other = Reservation::new(tiny);
        assert!(other.reserve_output(20, 100).is_err());
        assert_eq!(other.output_bytes(), 0);
    }

    fn patient(pool: &Arc<QueryMemoryPool>, timeout: Option<Duration>) -> Budget<'static> {
        Budget::owned(
            ExecutionLimits {
                memory_bytes: 100,
                timeout,
            },
            Reservation::new(Arc::clone(pool)),
        )
    }
    fn until(what: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(10);
        while !what() {
            assert!(Instant::now() < end, "timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn new_queries_wait_in_order_and_are_served_by_a_release() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let holder = patient(&pool, None);
        holder.charge(90).unwrap();
        let order = Mutex::new(vec![]);
        std::thread::scope(|scope| {
            for (index, bytes) in [60, 60, 5].into_iter().enumerate() {
                let (pool, order) = (&pool, &order);
                scope.spawn(move || {
                    let budget = patient(pool, None);
                    budget.charge(bytes).unwrap();
                    order.lock().unwrap().push(index);
                });
                until(|| pool.line.waiting.load(Ordering::Acquire) == index + 1);
            }
            // The last one needs only 5 of the 10 free bytes, and still does not pass.
            std::thread::sleep(Duration::from_millis(100));
            assert!(order.lock().unwrap().is_empty());
            drop(holder);
        });
        assert_eq!(order.lock().unwrap()[0], 0);
        let usage = pool.usage();
        assert_eq!(
            (usage.waits, usage.waits_refused, usage.rejections),
            (3, 0, 0)
        );
        assert_eq!(usage.reserved_bytes, 0);
    }

    impl Reservation {
        /// A RUN of query `text` that is parsed and may start again.
        fn begin(&self, text: u64) {
            self.begin_run(text);
            self.parsed(true, true);
        }
        /// Its turn before it is parsed, waited for as long as `patience`.
        fn takes_turn(&self, patience: Duration) -> Result<(), ExecError> {
            let budget = Budget::new(ExecutionLimits::default(), Some(self));
            budget.wait_until(Instant::now() + patience);
            budget.admit_text(0, 0, true)?;
            self.parsed(true, true);
            Ok(())
        }
    }

    #[test]
    fn when_every_query_waits_the_youngest_gives_way_and_the_oldest_goes_on() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let (old, middle, young) = (
            patient(&pool, None),
            patient(&pool, None),
            patient(&pool, None),
        );
        for budget in [&old, &middle, &young] {
            budget.charge(30).unwrap();
        }
        let started = Instant::now();
        std::thread::scope(|scope| {
            // The youngest asks first: arrival does not protect it.
            let young = scope.spawn(move || young.charge(40).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            let middle = scope.spawn(move || middle.charge(40).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 2);
            old.charge(40).unwrap();
            drop(old);
            assert!(!young.join().unwrap());
            assert!(middle.join().unwrap());
        });
        assert!(started.elapsed() < Duration::from_secs(10));
        let usage = pool.usage();
        assert_eq!(
            (usage.waits, usage.waits_refused, usage.rejections),
            (3, 1, 1)
        );
        assert_eq!(pool.line.parked.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_light_query_is_not_refused_for_the_heavy_ones_that_wait_beside_it() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let [old, heavy, light] = [48, 48, 4].map(|bytes| {
            let budget = patient(&pool, None);
            budget.charge(bytes).unwrap();
            budget
        });
        std::thread::scope(|scope| {
            let light = scope.spawn(move || light.charge(4).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            let heavy = scope.spawn(move || heavy.charge(20).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 2);
            old.charge(20).unwrap();
            assert!(!heavy.join().unwrap());
            assert!(light.join().unwrap());
        });
        assert_eq!(pool.usage().rejections, 1);
        // One that can start again loses nothing the client sees, however little it holds.
        let of = |places: &[(Place, usize)]| gives_way(&places.iter().copied().collect());
        let (big, small) = ((RUNNING, 1, 1), (RUNNING, 2, 2));
        assert_eq!(of(&[(big, 80), (small, 9)]), Some(big));
        assert_eq!(of(&[(big, 80), (small, 10)]), Some(small));
        assert_eq!(
            of(&[(big, 80), ((YIELDING, 0, 0), 1)]),
            Some((YIELDING, 0, 0))
        );
        assert_eq!(of(&[((NEW, 0, 0), 0)]), None);
    }

    #[test]
    fn the_workers_of_one_query_take_one_place_of_the_line() {
        let places = (0..MAX_WAITERS as u64).map(|n| ((RUNNING, n / 8, n), 1));
        assert_eq!(queries(&places.collect()), MAX_WAITERS / 8);
        let pool = Arc::new(QueryMemoryPool::new(1_000));
        pool.set_admission_wait(Duration::from_secs(30));
        let holder = patient(&pool, None);
        holder.charge(90).unwrap();
        for n in 0..MAX_WAITERS as u64 {
            let mut places = pool.line.places.lock().unwrap();
            places.insert((RUNNING, u64::MAX, u64::MAX - n), 900);
        }
        let filler = Reservation::new(Arc::clone(&pool));
        filler.grow_to(910).unwrap();
        std::thread::scope(|scope| {
            let light = scope.spawn(move || holder.charge(5).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) > MAX_WAITERS);
            drop(filler);
            assert!(light.join().unwrap());
        });
    }

    #[test]
    fn one_that_can_start_again_does_not_hold_up_the_others_while_process_memory_is_short() {
        let pool = Arc::new(QueryMemoryPool::new(1_000));
        pool.set_admission_wait(Duration::from_secs(30));
        pool.set_process_headroom(|| 100);
        let (write, read) = (patient(&pool, None), patient(&pool, None));
        read.reservation.as_deref().unwrap().begin(7);
        write.charge(40).unwrap();
        read.charge(40).unwrap();
        std::thread::scope(|scope| {
            let grows = scope.spawn(move || write.charge(40).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            let started = Instant::now();
            assert!(read.charge(40).is_err());
            assert!(started.elapsed() < PROCESS_GRACE / 2);
            let own = read.reservation.as_deref().unwrap();
            assert!(own.start_again(Instant::now() + Duration::from_secs(30)));
            assert!(grows.join().unwrap());
        });
    }

    #[test]
    fn a_read_that_gave_way_for_memory_waits_for_most_of_the_pool_before_it_runs_again() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let (other, read) = (patient(&pool, None), patient(&pool, None));
        let own = read.reservation.as_deref().unwrap();
        own.begin(7);
        other.charge(70).unwrap();
        read.charge(15).unwrap();
        std::thread::scope(|scope| {
            let grows = scope.spawn(move || other.charge(20).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            assert!(read.charge(20).is_err());
            let soon = Instant::now() + Duration::from_secs(30);
            assert!(own.start_again(soon));
            assert!(grows.join().unwrap());
        });
        // The 35 bytes it wanted would fit now. It would only meet this query again later.
        let rest = patient(&pool, None);
        rest.charge(40).unwrap();
        let wait = |millis| own.takes_turn(Duration::from_millis(millis)).is_ok();
        assert!(!wait(200));
        drop(rest);
        assert!(wait(200));
    }

    #[test]
    fn heavy_slots_follow_the_memory_and_the_cpus() {
        for (mib, cpus, want) in [
            (128, 8, 2),
            (1024, 2, 2),
            (1024, 8, 4),
            (8192, 8, 4),
            (8192, 64, 8),
        ] {
            assert_eq!(heavy_slots(mib << 20, cpus), want, "{mib} MiB, {cpus} CPUs");
        }
    }

    #[test]
    fn a_read_that_spills_needs_a_heavy_slot_however_little_it_holds() {
        let pool = Arc::new(QueryMemoryPool::new(1000));
        pool.set_admission_wait(Duration::from_secs(30));
        let reads = [0; HEAVY_SLOTS + 1].map(|_| patient(&pool, None));
        for read in &reads {
            let own = read.reservation.as_deref().unwrap();
            own.begin(7);
            read.charge(10).unwrap();
        }
        let (last, first) = reads.split_last().unwrap();
        assert!(first.iter().all(|read| read.spilled().is_ok()));
        assert!(last.spilled().is_err());
        let own = last.reservation.as_deref().unwrap();
        assert!(own.start_again(Instant::now() + Duration::from_secs(30)));
        // One that sent a row is past its blocking work and frees its slot.
        assert!(first[0].reservation.as_deref().unwrap().settle());
        own.takes_turn(Duration::from_secs(30)).unwrap();
        last.spilled().unwrap();
    }

    #[test]
    fn a_later_read_of_a_transaction_waits_for_a_slot_holding_nothing() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let heavy = [0; HEAVY_SLOTS].map(|_| patient(&pool, None));
        for read in &heavy {
            let own = read.reservation.as_deref().unwrap();
            own.begin(7);
            read.spilled().unwrap();
        }
        let open = Reservation::new(Arc::clone(&pool));
        let gone = Arc::new(AtomicBool::new(false));
        open.watch_client(Arc::clone(&gone));
        open.begin(8);
        open.grow_to(10).unwrap();
        open.end_run(true).unwrap();
        // It keeps that until its owner says the result is gone.
        open.begin(7);
        assert_eq!(pool.usage().reserved_bytes, 10);
        open.release_kept();
        open.begin(7);
        assert_eq!(pool.usage().reserved_bytes, 0);
        let wait = || open.takes_turn(Duration::from_secs(30));
        std::thread::scope(|scope| {
            let waits = scope.spawn(wait);
            until(|| pool.usage().waiting == 1);
            gone.store(true, Ordering::Release);
            assert!(waits.join().unwrap().is_err());
        });
        assert_eq!(pool.usage().waiting, 0);
        // A result of an earlier RUN that the client still reads: this one runs once.
        let result = open.reserve_output(10, 100).unwrap();
        open.begin(7);
        wait().unwrap();
        assert!(!open.start_again(Instant::now() + Duration::from_secs(30)));
        drop(result);
    }

    #[test]
    fn an_old_heavy_text_without_room_holds_up_light_ones_but_one_without_a_slot_does_not() {
        for no_slot in [false, true] {
            let pool = Arc::new(QueryMemoryPool::new(100));
            let holder = patient(&pool, None);
            holder.charge(60).unwrap();
            pool.line.heavy.lock().unwrap().running = if no_slot { pool.heavy_slots } else { 0 };
            let (old, young) = (
                Reservation::new(pool.clone()),
                Reservation::new(pool.clone()),
            );
            let stand = |need, waited| Stand {
                since: Instant::now() - Duration::from_secs(waited),
                need,
                kept: 0,
            };
            let soon = || Instant::now() + Duration::from_secs(60);
            let stop = AtomicBool::new(false);
            let stopped = || stop.load(Ordering::Acquire);
            std::thread::scope(|scope| {
                // 20 s in line: past the turns in which it lets others pass.
                let waits = scope
                    .spawn(|| old.stand(true, stand(50, 20), soon(), &stopped, || Ok(Some(()))));
                until(|| pool.usage().waiting == 1);
                let end = Instant::now() + Duration::from_millis(300);
                let light = young.stand(false, stand(10, 0), end, &|| false, || Ok(Some(())));
                assert_eq!(light.is_ok(), no_slot);
                stop.store(true, Ordering::Release);
                assert!(waits.join().unwrap().is_err());
            });
        }
    }

    #[test]
    fn a_light_read_that_gave_way_does_not_wait_for_a_heavy_slot() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(2));
        let heavy = [0; HEAVY_SLOTS].map(|_| patient(&pool, None));
        for read in &heavy {
            let own = read.reservation.as_deref().unwrap();
            own.begin(7);
            read.spilled().unwrap();
        }
        let slow = patient(&pool, None);
        slow.charge(90).unwrap();
        let light = patient(&pool, None);
        let own = light.reservation.as_deref().unwrap();
        own.begin(8);
        light.charge(5).unwrap();
        std::thread::scope(|scope| {
            let next = patient(&pool, None);
            scope.spawn(move || next.charge(8).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            assert!(light.charge(6).is_err());
        });
        assert!(own.start_again(Instant::now() + Duration::from_secs(2)));
        // Both slots are still taken.
        own.takes_turn(Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn of_two_reads_that_wait_behind_a_slow_one_only_the_youngest_gives_way() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(2));
        // It holds memory and does not wait, so the line is not stalled.
        let slow = patient(&pool, None);
        slow.charge(40).unwrap();
        let (old, young) = (patient(&pool, None), patient(&pool, None));
        for budget in [&old, &young] {
            budget.reservation.as_deref().unwrap().begin(7);
            budget.charge(12).unwrap();
        }
        std::thread::scope(|scope| {
            // The oldest waits longest, and still keeps its work.
            let old = scope.spawn(move || old.charge(45).is_ok());
            until(|| pool.line.waiting.load(Ordering::Acquire) == 1);
            std::thread::sleep(Duration::from_millis(100));
            let young = scope.spawn(move || young.charge(45).is_ok());
            assert!(!young.join().unwrap());
            assert!(old.join().unwrap());
        });
    }

    #[test]
    fn a_wait_ends_at_the_clients_deadline_or_when_the_client_is_gone() {
        let pool = Arc::new(QueryMemoryPool::new(100));
        pool.set_admission_wait(Duration::from_secs(30));
        let holder = patient(&pool, None);
        holder.charge(90).unwrap();
        let started = Instant::now();
        let late = patient(&pool, None);
        let own = late.reservation.as_deref().unwrap();
        own.begin_run(0);
        own.ends_at(started + Duration::from_millis(50));
        assert!(late.charge(60).is_err());
        let left = patient(&pool, None);
        left.reservation
            .as_deref()
            .unwrap()
            .watch_client(Arc::new(AtomicBool::new(true)));
        assert!(matches!(
            left.grow(left.reservation.as_deref().unwrap(), 60, 0),
            Err(ExecError::MemoryPoolExhausted { .. })
        ));
        // Working or waiting, its RUN ends as an interrupted one.
        assert!(matches!(left.charge(60), Err(ExecError::TimedOut)));
        // Larger than the pool: no wait can help.
        assert!(left
            .grow(left.reservation.as_deref().unwrap(), 101, 0)
            .is_err());
        // The gate of a new RUN uses the same line.
        assert_eq!(
            pool.wait_to_start(Some(started), &|| false, || Err::<(), _>("shut")),
            Err("shut")
        );
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!(pool.usage().waits, 3);
    }
}
