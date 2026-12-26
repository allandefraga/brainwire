//! Who is about to write what, so that writers of the same node take turns.
//!
//! The committer alone decides which commits stand (`txn.rs`); nothing here is needed
//! for that. A transaction whose first statement ran claims the keys it wrote and
//! depends on, and keeps them until it ends. Another one that wants a claimed key
//! waits for its turn and then runs its statement on a fresh snapshot, instead of
//! finding out at COMMIT that it lost.
//!
//! No deadlock: a transaction takes its places in all queues at once, under one lock,
//! so every queue has the same order, and it never waits while it holds a claim.
//! No endless wait: a waiter gives up at a time of its own, and a holder whose
//! statement was answered loses its claim after [`IDLE`].

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::thread::Thread;
use std::time::{Duration, Instant};

/// How long a transaction keeps others waiting after its statement was answered. A
/// client that takes longer to commit competes as if it had claimed nothing.
pub(crate) const IDLE: Duration = Duration::from_millis(500);
/// A waiter looks this often whether its client is still there; its turn wakes it at once.
const POLL: Duration = Duration::from_millis(10);

/// Hashes of what a transaction claims, and whether for itself alone (it writes the key)
/// or with others (it only depends on it). Two keys of one hash cost a needless wait.
pub(crate) type Wanted = Hashed<bool>;
/// The keys are hashes already.
type Hashed<T> = HashMap<u64, T, std::hash::BuildHasherDefault<Same>>;

#[derive(Default)]
pub(crate) struct Same(u64);

impl std::hash::Hasher for Same {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only u64 keys")
    }
    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

#[derive(Default)]
pub(crate) struct Intents(Mutex<Table>);

#[derive(Default)]
struct Table {
    tickets: u64,
    /// In order of arrival. Those in front that go together hold the key.
    queues: Hashed<Vec<Place>>,
    claims: HashMap<u64, Entry>,
}

#[derive(Clone, Copy)]
struct Place {
    ticket: u64,
    alone: bool,
}

#[derive(Default)]
struct Entry {
    keys: Vec<u64>,
    /// Set once the statement was answered: from then on the claim may be taken away.
    until: Option<Instant>,
    waiter: Option<Thread>,
}

/// The places of one transaction; dropping it lets the next ones through.
pub(crate) struct Claim<'db> {
    intents: &'db Intents,
    ticket: u64,
    wanted: Wanted,
    /// The keys that others still hold.
    blocked: Vec<u64>,
}

impl Intents {
    fn lock(&self) -> MutexGuard<'_, Table> {
        // Claims only order writers: a table left half changed cannot do harm.
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn join(&self, wanted: Wanted) -> Claim<'_> {
        let mut table = self.lock();
        table.tickets += 1;
        let ticket = table.tickets;
        table.claims.insert(ticket, Entry::default());
        let blocked = table.enter(ticket, wanted.iter().map(|(key, alone)| (*key, *alone)));
        drop(table);
        Claim {
            intents: self,
            ticket,
            wanted,
            blocked,
        }
    }
}

impl Table {
    /// Joins the queues of `wanted`. Those where it must wait.
    fn enter(&mut self, ticket: u64, wanted: impl Iterator<Item = (u64, bool)>) -> Vec<u64> {
        let mut blocked = vec![];
        let entry = self.claims.get_mut(&ticket).expect("a claim of this table");
        for (key, alone) in wanted {
            let queue = self.queues.entry(key).or_default();
            if queue
                .iter()
                .any(|place| place.ticket != ticket && (alone || place.alone))
            {
                blocked.push(key);
            }
            queue.push(Place { ticket, alone });
            entry.keys.push(key);
        }
        blocked
    }

    /// Whether nobody before `ticket` keeps it from `key`. Once true it stays true.
    fn reached(&self, key: u64, ticket: u64) -> bool {
        let queue = self.queues.get(&key).map_or(&[][..], Vec::as_slice);
        let ahead = queue.iter().take_while(|place| place.ticket != ticket);
        let mine = queue.iter().find(|place| place.ticket == ticket);
        ahead
            .zip(std::iter::repeat(mine))
            .all(|(place, mine)| !place.alone && mine.is_some_and(|mine| !mine.alone))
    }

    fn leave(&mut self, ticket: u64) {
        let Some(entry) = self.claims.remove(&ticket) else {
            return;
        };
        for key in entry.keys {
            let Some(queue) = self.queues.get_mut(&key) else {
                continue;
            };
            queue.retain(|place| place.ticket != ticket);
            if queue.is_empty() {
                self.queues.remove(&key);
                continue;
            }
            // Nobody waits: the usual case of the catalog, on which every writer depends.
            if !queue.iter().any(|place| place.alone) {
                continue;
            }
            for (at, place) in queue.iter().enumerate() {
                if place.alone && at > 0 {
                    break;
                }
                let waiter = self.claims.get(&place.ticket);
                if let Some(thread) = waiter.and_then(|entry| entry.waiter.as_ref()) {
                    thread.unpark();
                }
                if place.alone {
                    break;
                }
            }
        }
    }

    /// Takes the claims away that stand before `ticket` on `key` and are over.
    fn expire(&mut self, key: u64, ticket: u64, now: Instant) {
        let over = |place: &Place| {
            let entry = self.claims.get(&place.ticket)?;
            entry.until.filter(|until| *until <= now)?;
            Some(place.ticket)
        };
        let queue = self.queues.get(&key).map_or(&[][..], Vec::as_slice);
        let late: Vec<u64> = queue
            .iter()
            .take_while(|place| place.ticket != ticket)
            .filter_map(over)
            .collect();
        late.into_iter().for_each(|ticket| self.leave(ticket));
    }
}

impl Claim<'_> {
    /// Whether every key is this transaction's now.
    pub(crate) fn holds(&self) -> bool {
        self.blocked.is_empty()
    }

    /// Claims `wanted` too, for a holder whose statement ran again and wrote other keys.
    /// False, and nothing changes, if it would have to wait for one of them.
    pub(crate) fn extend(&mut self, wanted: &Wanted) -> bool {
        let more: Vec<(u64, bool)> = wanted
            .iter()
            .filter(|(key, alone)| self.wanted.get(key).is_none_or(|had| **alone && !had))
            .map(|(key, alone)| (*key, *alone))
            .collect();
        if !self.holds() {
            return false;
        }
        let mut table = self.intents.lock();
        // Looked at before joining: a claim that fails must leave nothing behind.
        let free = more.iter().all(|(key, alone)| {
            let queue = table.queues.get(key).map_or(&[][..], Vec::as_slice);
            queue
                .iter()
                .all(|place| place.ticket == self.ticket || !(place.alone || *alone))
        });
        if free {
            table.enter(self.ticket, more.iter().copied());
            self.wanted.extend(more);
        }
        free
    }

    /// Waits until every key is this transaction's. False if `end` came first or `gone`
    /// turned true: the caller must drop the claim, others stand behind it.
    pub(crate) fn wait(&mut self, end: Instant, gone: &dyn Fn() -> bool) -> bool {
        loop {
            let now = Instant::now();
            let mut table = self.intents.lock();
            for key in &self.blocked {
                table.expire(*key, self.ticket, now);
            }
            self.blocked.retain(|key| !table.reached(*key, self.ticket));
            let entry = table.claims.get_mut(&self.ticket).expect("own claim");
            entry.waiter = (!self.blocked.is_empty()).then(std::thread::current);
            drop(table);
            if self.blocked.is_empty() {
                return true;
            }
            if now >= end || gone() {
                return false;
            }
            std::thread::park_timeout(POLL.min(end - now));
        }
    }

    /// The statement was answered: from [`IDLE`] on, others need not wait for this one.
    pub(crate) fn idle(&self) {
        if let Some(entry) = self.intents.lock().claims.get_mut(&self.ticket) {
            entry.until = Some(Instant::now() + IDLE);
        }
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.intents.lock().leave(self.ticket);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn keys<const N: usize>(keys: [(u64, bool); N]) -> Wanted {
        keys.into_iter().collect()
    }

    /// A wait that may only look once.
    fn now(claim: &mut Claim<'_>) -> bool {
        claim.wait(Instant::now(), &|| false)
    }

    #[test]
    fn writers_of_one_key_go_in_order_and_dependents_together() {
        let table = Intents::default();
        let readers = [
            table.join(keys([(1, false)])),
            table.join(keys([(1, false)])),
        ];
        assert!(readers.iter().all(Claim::holds));
        let mut writer = table.join(keys([(1, true), (2, true)]));
        // Behind a waiting writer, also on a key nobody holds yet: no starvation.
        let mut late = table.join(keys([(1, false)]));
        let mut other = table.join(keys([(2, true)]));
        assert!(!now(&mut writer) && !now(&mut late) && !now(&mut other));
        drop(readers);
        assert!(now(&mut writer) && !now(&mut late) && !now(&mut other));
        drop(writer);
        assert!(now(&mut late) && now(&mut other));
        drop((late, other));
        let left = table.lock();
        assert!(left.queues.is_empty() && left.claims.is_empty());
    }

    #[test]
    fn opposite_orders_cannot_block_each_other() {
        let table = Intents::default();
        std::thread::scope(|scope| {
            for writer in 0..8_u64 {
                let table = &table;
                scope.spawn(move || {
                    for round in 0..200_u64 {
                        let (a, b) = ((writer + round) % 3, round % 3);
                        let mut claim = table.join(keys([(a, true), (b, true)]));
                        assert!(claim.wait(soon(), &|| false));
                        // Asking for more while holding never waits.
                        claim.extend(&keys([((a + 1) % 3, true)]));
                    }
                });
            }
        });
        assert!(table.lock().queues.is_empty());
    }

    #[test]
    fn a_holder_extends_only_to_free_keys() {
        let table = Intents::default();
        let mut one = table.join(keys([(1, false)]));
        let two = table.join(keys([(1, false), (2, true)]));
        assert!(!one.extend(&keys([(2, false)])));
        assert!(!one.extend(&keys([(1, true)])));
        assert!(one.extend(&keys([(1, false), (3, true)])));
        drop(two);
        assert!(one.extend(&keys([(1, true), (2, true)])));
        assert!(!table.join(keys([(1, false)])).holds());
        drop(one);
        assert!(table.lock().queues.is_empty());
    }

    #[test]
    fn an_idle_holder_loses_its_claim_and_a_working_one_does_not() {
        let table = Intents::default();
        let holder = table.join(keys([(1, true)]));
        let mut next = table.join(keys([(1, true)]));
        assert!(!next.wait(Instant::now() + 2 * POLL, &|| false));
        holder.idle();
        assert!(!now(&mut next));
        assert!(next.wait(soon(), &|| false));
        // The late owner's end does not end the new claim.
        drop(holder);
        assert!(!table.join(keys([(1, true)])).holds());
    }

    #[test]
    fn a_waiter_leaves_when_its_client_does() {
        let table = Intents::default();
        let holder = table.join(keys([(1, true)]));
        let mut waiter = table.join(keys([(1, true), (2, true)]));
        assert!(!waiter.wait(soon(), &|| true));
        drop(waiter);
        assert!(table.join(keys([(2, true)])).holds());
        drop(holder);
        assert!(table.lock().queues.is_empty());
    }
}
