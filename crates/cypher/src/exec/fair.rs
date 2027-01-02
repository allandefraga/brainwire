//! Short statements stay fast while long reads run.
//!
//! A long read scans with several threads, so a few of them take every CPU and a point read
//! waits behind them. Here a read that has run for [`LONG`] pays for the CPU time it uses: while
//! short statements keep arriving, all long reads together get the CPUs those leave free, never
//! less than half. With no short statement around they pay nothing.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// A read becomes long after this much time.
pub(super) const LONG: Duration = Duration::from_millis(50);
/// CPU time between two payments.
pub(super) const SLICE: Duration = Duration::from_millis(2);
/// How often the short statements' load is measured.
const WINDOW: u64 = 100_000_000;
/// Debt a long read may run with: it hides the grain of the slices.
const CREDIT: u64 = 5_000_000;
/// The longest pause, so that a cancelled query notices.
const PAUSE: u64 = 100_000_000;

/// All times are nanoseconds since `epoch`.
pub(super) struct Fair {
    epoch: Instant,
    cpus: u64,
    /// Time short statements ran in this window, when it opened, and what the last one measured
    /// in thousandths of a CPU.
    short: AtomicU64,
    opened: AtomicU64,
    load: AtomicU64,
    /// When what the long reads used so far is paid.
    paid_at: AtomicU64,
}
impl Fair {
    pub fn new(cpus: usize) -> Self {
        Self {
            epoch: Instant::now(),
            cpus: cpus.max(1) as u64,
            short: AtomicU64::new(0),
            opened: AtomicU64::new(0),
            load: AtomicU64::new(0),
            paid_at: AtomicU64::new(0),
        }
    }
    pub fn now(&self) -> u64 {
        self.at(Instant::now())
    }
    pub fn at(&self, instant: Instant) -> u64 {
        nanos(instant.saturating_duration_since(self.epoch))
    }
    /// A statement that never became a long read ended.
    pub fn short_ran(&self, ran: Duration) {
        self.short.fetch_add(nanos(ran.min(LONG)), Relaxed);
    }
    /// How long a long read that used `cpu` nanoseconds pauses now.
    pub fn pause(&self, now: u64, cpu: u64) -> Duration {
        let opened = self.opened.load(Relaxed);
        let open = now.saturating_sub(opened);
        if open >= WINDOW
            && self
                .opened
                .compare_exchange(opened, now, Relaxed, Relaxed)
                .is_ok()
        {
            let ran = self.short.swap(0, Relaxed);
            self.load.store(ran.saturating_mul(1000) / open, Relaxed);
        }
        let load = self.load.load(Relaxed);
        if load == 0 {
            return Duration::ZERO;
        }
        // Twice what the short ones used: they may be slow only because the CPUs are busy.
        let cpus = self.cpus * 1000;
        let share = cpus.saturating_sub(load.saturating_mul(2)).max(cpus / 2);
        let cost = cpu.saturating_mul(1000) / share;
        self.paid_at.fetch_max(now, Relaxed);
        let paid_at = self.paid_at.fetch_add(cost, Relaxed) + cost;
        match paid_at.saturating_sub(now) {
            debt if debt <= CREDIT => Duration::ZERO,
            debt => Duration::from_nanos(debt.min(PAUSE)),
        }
    }
}

/// CPU time of the calling thread.
pub(super) fn thread_cpu() -> u64 {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64
}

pub(super) fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CPUs that `threads` long reads get in one second, each paying after every slice.
    fn share(fair: &Fair, threads: usize, short: Duration) -> f64 {
        let slice = nanos(SLICE);
        let (start, end) = (WINDOW, 11 * WINDOW);
        let mut next = vec![start; threads];
        let (mut used, mut told) = (0, start);
        loop {
            let at = (0..threads).min_by_key(|&i| next[i]).expect("a thread");
            if next[at] >= end {
                return used as f64 / (end - start) as f64;
            }
            let now = next[at] + slice;
            while told < now {
                fair.short_ran(short);
                told += slice;
            }
            used += slice;
            next[at] = now + nanos(fair.pause(now, slice));
        }
    }

    #[test]
    fn long_reads_leave_room_only_while_short_statements_arrive() {
        // Alone they are never slowed: eight threads get all they ask for.
        assert!(share(&Fair::new(4), 8, Duration::ZERO) > 7.9);
        // Busy short statements: half the CPUs, whatever the number of long threads.
        for threads in [4, 8, 32] {
            let got = share(&Fair::new(4), threads, Duration::from_millis(4));
            assert!((1.8..2.4).contains(&got), "{threads} threads got {got}");
        }
        // Few short statements take little: 0.1 CPU used leaves 3.8.
        let got = share(&Fair::new(4), 8, Duration::from_micros(200));
        assert!((3.5..4.2).contains(&got), "got {got}");
        // One long thread fits in its share and never pauses.
        assert!(share(&Fair::new(4), 1, Duration::from_millis(4)) > 0.99);
    }
}
