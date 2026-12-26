//! Shared admission for assembled input capacity and decoded storage.
//! Socket buffers, allocator slack and downstream engine copies are separate.
use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

/// Sampled process growth allowance. Called synchronously; keep it bounded and nonblocking.
pub type ProcessHeadroom = Arc<dyn Fn() -> usize + Send + Sync>;

/// First bytes of every message outside the shared accounting, so RUN, COMMIT, ROLLBACK and RESET
/// are read whatever the memory pressure. They come out of the pool's own limit, for every
/// connection there can be: see [`IngressPool::exempting`].
const EXEMPT_BYTES: usize = 16 << 10;

pub(crate) struct IngressPool {
    limit: usize,
    exempt: usize,
    line: Mutex<Line>,
    reserved: AtomicUsize,
    waiting: AtomicUsize,
    process_headroom: Option<ProcessHeadroom>,
    ledger: Option<Arc<brainwire_core::admission::MemoryAdmission>>,
}
impl std::fmt::Debug for IngressPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngressPool")
            .field("limit", &self.limit)
            .field("reserved", &self.reserved)
            .field(
                "process_headroom_configured",
                &self.process_headroom.is_some(),
            )
            .finish()
    }
}
/// Messages waiting for memory by arrival, with the pool bytes each one holds meanwhile.
#[derive(Default)]
struct Line {
    places: BTreeMap<u64, usize>,
    joined: u64,
    refused: u64,
    longest: Duration,
    logged: Option<Instant>,
}
/// A message's place in that line, until it is read or refused.
pub(crate) struct Waiting {
    pool: Arc<IngressPool>,
    ticket: u64,
    since: Instant,
    /// Signs of life its client got.
    beats: u32,
    pub(crate) refused: bool,
}
impl Waiting {
    /// Whether the client should get another sign of life, one after each `every`.
    pub(crate) fn beat(&mut self, every: Duration) -> bool {
        let due = self.since.elapsed() >= every * (self.beats + 1);
        self.beats += u32::from(due);
        due
    }

    /// Whether the message should stop waiting. One that holds memory waits half as long, since
    /// queries may wait for what it holds; and when every byte of the pool is held by waiting
    /// messages, the youngest of those that hold some gives way at once.
    pub(crate) fn over(&self, patience: Duration) -> bool {
        let line = self.pool.line.lock().expect("ingress line");
        let holds = line.places.get(&self.ticket).copied().unwrap_or(0);
        let patience = if holds > 0 { patience / 2 } else { patience };
        let parked: usize = line.places.values().sum();
        let mut holders = line.places.iter().filter(|(_, held)| **held > 0);
        let stalled = holds > 0
            && parked > holds
            && parked >= self.pool.reserved.load(Ordering::Acquire)
            && holders.next_back().map(|(ticket, _)| ticket) == Some(&self.ticket);
        stalled || self.since.elapsed() >= patience
    }
}
impl Drop for Waiting {
    fn drop(&mut self) {
        let mut line = self.pool.line.lock().expect("ingress line");
        line.places.remove(&self.ticket);
        crate::metrics::messages_waiting(0, 1);
        self.pool
            .waiting
            .store(line.places.len(), Ordering::Release);
        line.refused += u64::from(self.refused);
        line.longest = line.longest.max(self.since.elapsed());
        let quiet = self.since.elapsed() < Duration::from_secs(1) && !self.refused;
        if quiet
            || line
                .logged
                .is_some_and(|at| at.elapsed() < Duration::from_secs(10))
        {
            return;
        }
        line.logged = Some(Instant::now());
        eprintln!(
            "brainwire memory: messages wait for memory since start: waited={} refused={} \
             longest_ms={} reason=ingress; more memory, smaller batches or fewer clients \
             shorten the line",
            line.joined,
            line.refused,
            line.longest.as_millis(),
        );
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Exhausted;
#[derive(Debug)]
pub(crate) struct IngressLease {
    pool: Arc<IngressPool>,
    /// All of the message's bytes, the exempt ones included.
    bytes: usize,
    ticket: Option<u64>,
    hopeless: bool,
}
impl IngressPool {
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Self::with_process_headroom(limit, None)
    }
    pub(crate) fn with_process_headroom(
        limit: usize,
        process_headroom: Option<ProcessHeadroom>,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit,
            exempt: 0,
            line: Mutex::default(),
            waiting: AtomicUsize::new(0),
            reserved: AtomicUsize::new(0),
            process_headroom,
            ledger: None,
        })
    }
    pub(crate) fn with_ledger(
        limit: usize,
        ledger: Arc<brainwire_core::admission::MemoryAdmission>,
    ) -> Arc<Self> {
        Arc::new(Self {
            limit,
            exempt: 0,
            line: Mutex::default(),
            waiting: AtomicUsize::new(0),
            reserved: AtomicUsize::new(0),
            process_headroom: None,
            ledger: Some(ledger),
        })
    }
    /// Frees the first bytes of each message from the accounting. A connection reads one message
    /// at a time, so `connections` of them hold at most `connections * exempt` bytes, and the
    /// limit is lowered by exactly that: pool and exempt bytes together stay inside it.
    pub(crate) fn exempting(self: Arc<Self>, connections: usize) -> Arc<Self> {
        let mut pool = Arc::into_inner(self).expect("a new pool");
        pool.exempt = EXEMPT_BYTES.min(pool.limit / (2 * connections));
        pool.limit -= pool.exempt * connections;
        Arc::new(pool)
    }
    fn capacity(&self) -> usize {
        self.process_headroom
            .as_ref()
            .map_or(self.limit, |headroom| self.limit.min(headroom()))
    }
    pub(crate) fn lease(self: &Arc<Self>) -> IngressLease {
        IngressLease {
            pool: Arc::clone(self),
            bytes: 0,
            ticket: None,
            hopeless: false,
        }
    }
    #[cfg(test)]
    pub(crate) fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Acquire)
    }
}
impl IngressLease {
    fn charged(&self, bytes: usize) -> usize {
        bytes.saturating_sub(self.pool.exempt)
    }
    /// The message is larger than the whole pool: neither a wait nor another try can help.
    pub(crate) fn hopeless(&self) -> bool {
        self.hopeless
    }
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
    /// Takes a place in line for this message, or renews what it holds there.
    pub(crate) fn stand_in_line(&mut self, waiting: &mut Option<Waiting>) {
        let mut line = self.pool.line.lock().expect("ingress line");
        let ticket = match waiting {
            Some(waiting) => waiting.ticket,
            None => {
                line.joined += 1;
                crate::metrics::messages_waiting(1, 0);
                line.joined
            }
        };
        line.places.insert(ticket, self.charged(self.bytes));
        self.pool
            .waiting
            .store(line.places.len(), Ordering::Release);
        drop(line);
        self.ticket = Some(ticket);
        waiting.get_or_insert_with(|| Waiting {
            pool: Arc::clone(&self.pool),
            ticket,
            since: Instant::now(),
            beats: 0,
            refused: false,
        });
    }
    /// Messages that already wait go first.
    fn in_turn(&self) -> bool {
        self.pool.waiting.load(Ordering::Acquire) == 0
            || self
                .pool
                .line
                .lock()
                .expect("ingress line")
                .places
                .keys()
                .next()
                .is_none_or(|first| Some(*first) == self.ticket)
    }
    pub(crate) fn grow(&mut self, extra: usize) -> Result<(), Exhausted> {
        // A zero-field recovery message allocates nothing during decoding.
        if extra == 0 {
            return Ok(());
        }
        let bytes = self.bytes.checked_add(extra).ok_or(Exhausted)?;
        let extra = self.charged(bytes) - self.charged(self.bytes);
        if extra == 0 {
            self.bytes = bytes;
            return Ok(());
        }
        if self.charged(bytes) > self.pool.limit {
            self.hopeless = true;
            return Err(Exhausted);
        }
        if !self.in_turn() {
            return Err(Exhausted);
        }
        let credit = self
            .pool
            .ledger
            .as_ref()
            .map(|ledger| ledger.reserve(extra).ok_or(Exhausted))
            .transpose()?;
        let capacity = self.pool.capacity();
        self.pool
            .reserved
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(extra).filter(|next| *next <= capacity)
            })
            .map_err(|_| Exhausted)?;
        crate::metrics::message_bytes(extra, 0);
        if let Some(credit) = credit {
            credit.commit();
        }
        self.bytes = bytes;
        Ok(())
    }
    pub(crate) fn release(&mut self, bytes: usize) {
        assert!(bytes <= self.bytes);
        let before = self.charged(self.bytes);
        self.bytes -= bytes;
        let bytes = before - self.charged(self.bytes);
        self.pool.reserved.fetch_sub(bytes, Ordering::AcqRel);
        crate::metrics::message_bytes(0, bytes);
        if let Some(ledger) = &self.pool.ledger {
            ledger.release(bytes);
        }
    }
    /// Size hint for a refusal: bytes this message asked for in total, and how many
    /// the shared pool could give it right now (its own share plus what is free).
    pub(crate) fn hint(&self, extra: usize) -> (u64, u64) {
        if self.hopeless {
            let most = self.pool.limit.saturating_add(self.pool.exempt);
            return (self.bytes.saturating_add(extra) as u64, most as u64);
        }
        let reserved = self.pool.reserved.load(Ordering::Acquire);
        let available = self
            .pool
            .capacity()
            .saturating_sub(reserved)
            .saturating_add(self.bytes);
        let available = self.pool.ledger.as_ref().map_or(available, |ledger| {
            available.min(ledger.available().saturating_add(self.bytes))
        });
        (self.bytes.saturating_add(extra) as u64, available as u64)
    }
}
impl Drop for IngressLease {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn actual_query_and_ingress_pools_share_one_ledger() {
        use brainwire_cypher::{ExecutionLimits, QueryMemoryPool, QueryTransaction};
        use brainwire_store::db::{Database, Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let available = Arc::new(AtomicUsize::new(1 << 20));
        let observed = Arc::clone(&available);
        let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(move || {
            observed.load(Ordering::Acquire)
        }));
        let queries = Arc::new(QueryMemoryPool::new(1 << 20));
        queries.set_shared_admission(Arc::clone(&ledger));
        let ingress = IngressPool::with_ledger(1 << 20, Arc::clone(&ledger));
        let mut query = QueryTransaction::begin_with_pool(
            &db,
            ExecutionLimits {
                memory_bytes: 1 << 20,
                timeout: None,
            },
            Arc::clone(&queries),
        )
        .unwrap();
        let output = query
            .run("RETURN 1", &std::collections::BTreeMap::new())
            .unwrap();
        let query_bytes = queries.usage().reserved_bytes;
        assert!(query_bytes > 0);
        assert_eq!(ledger.reserved(), query_bytes);
        available.store(query_bytes + 60, Ordering::Release);
        let mut input = ingress.lease();
        input.grow(60).unwrap();
        assert_eq!(ledger.reserved(), query_bytes + 60);
        assert_eq!(input.grow(1), Err(Exhausted));
        assert!(matches!(
            query.run("RETURN range(1,1000)", &std::collections::BTreeMap::new()),
            Err(brainwire_cypher::ExecError::ProcessMemoryLimit { .. })
        ));
        drop(output);
        drop(query);
        assert_eq!(queries.usage().reserved_bytes, 0);
        assert_eq!(ledger.reserved(), 60);
        drop(input);
        assert_eq!(ledger.reserved(), 0);
    }
    #[test]
    fn shared_admission_rolls_back_local_failure_and_releases_at_zero_headroom() {
        let available = Arc::new(AtomicUsize::new(100));
        let observed = Arc::clone(&available);
        let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(move || {
            observed.load(Ordering::Acquire)
        }));
        let pool = IngressPool::with_ledger(50, Arc::clone(&ledger));
        let mut lease = pool.lease();
        assert_eq!(lease.grow(60), Err(Exhausted));
        assert_eq!(ledger.reserved(), 0);
        let query = ledger.reserve(60).unwrap();
        assert_eq!(lease.grow(50), Err(Exhausted));
        drop(query);
        lease.grow(50).unwrap();
        available.store(0, Ordering::Release);
        assert_eq!(lease.grow(0), Ok(()));
        assert_eq!(lease.grow(1), Err(Exhausted));
        lease.release(20);
        assert_eq!(ledger.reserved(), 30);
        drop(lease);
        assert_eq!(ledger.reserved(), 0);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn falling_process_headroom_refuses_growth_but_preserves_release() {
        let available = Arc::new(AtomicUsize::new(10));
        let observed = Arc::clone(&available);
        let pool = IngressPool::with_process_headroom(
            100,
            Some(Arc::new(move || observed.load(Ordering::Acquire))),
        );
        let mut a = pool.lease();
        let mut b = pool.lease();
        a.grow(6).unwrap();
        assert_eq!(b.grow(5), Err(Exhausted));
        b.grow(4).unwrap();
        available.store(0, Ordering::Release);
        assert_eq!(a.grow(0), Ok(()));
        assert_eq!(a.grow(1), Err(Exhausted));
        assert_eq!(a.hint(1), (7, 6));
        drop(a);
        drop(b);
        assert_eq!(pool.reserved(), 0);
        available.store(10, Ordering::Release);
        pool.lease().grow(10).unwrap();
    }
    /// Unauthenticated connections get the exempt bytes too: all of them together, with the pool
    /// full, stay inside `memory.ingress`.
    #[test]
    fn exempt_bytes_of_every_connection_fit_the_configured_limit() {
        for limit in [512 << 20, 64 << 20, 1 << 20, 4096] {
            let connections = crate::server::DEFAULT_MAX_CONNECTIONS;
            let pool = IngressPool::new(limit).exempting(connections);
            assert!(pool.exempt <= 16 << 10 && pool.exempt > 0);
            let mut leases: Vec<_> = (0..connections).map(|_| pool.lease()).collect();
            for lease in &mut leases {
                lease.grow(pool.exempt).unwrap();
            }
            assert_eq!(pool.reserved(), 0);
            let mut held: usize = leases.iter().map(IngressLease::bytes).sum();
            while leases[0].grow(1024.min(limit / 64)).is_ok() {
                held += 1024.min(limit / 64);
            }
            assert!(held <= limit && held > limit - 2048, "{held} of {limit}");
            leases.clear();
            assert_eq!(pool.reserved(), 0);
        }
    }
    /// Two messages hold the whole pool and a third came later with nothing: it cannot release
    /// anything, so the younger of the two gives way now and not after the whole wait.
    #[test]
    fn a_later_message_that_holds_nothing_does_not_hide_a_stall() {
        let pool = IngressPool::new(100);
        let mut all = [60, 40, 0].map(|bytes| {
            let mut lease = pool.lease();
            lease.grow(bytes).unwrap();
            (lease, None)
        });
        for (lease, waiting) in &mut all {
            lease.stand_in_line(waiting);
        }
        let hour = Duration::from_secs(3600);
        let over = |at: usize| all[at].1.as_ref().unwrap().over(hour);
        assert_eq!([over(0), over(1), over(2)], [false, true, false]);
    }
    #[test]
    fn concurrent_leases_respect_exact_cap_and_release_once() {
        let pool = IngressPool::new(10);
        let mut a = pool.lease();
        let mut b = pool.lease();
        a.grow(6).unwrap();
        b.grow(4).unwrap();
        assert_eq!(b.grow(1), Err(Exhausted));
        assert_eq!(pool.reserved(), 10);
        drop(a);
        assert_eq!(pool.reserved(), 4);
        b.grow(6).unwrap();
        drop(b);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn overflow_does_not_change_accounting() {
        let pool = IngressPool::new(usize::MAX);
        let mut lease = pool.lease();
        lease.grow(usize::MAX).unwrap();
        assert_eq!(lease.grow(1), Err(Exhausted));
        assert_eq!(pool.reserved(), usize::MAX);
        drop(lease);
        assert_eq!(pool.reserved(), 0);
    }
    #[test]
    fn contention_never_overbooks() {
        let pool = IngressPool::with_process_headroom(1000, Some(Arc::new(|| 100)));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let pool = Arc::clone(&pool);
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        let mut lease = pool.lease();
                        if lease.grow(51).is_ok() {
                            assert!(pool.reserved() <= 100);
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(pool.reserved(), 0);
    }
}
