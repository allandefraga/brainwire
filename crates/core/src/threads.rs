//! Threads that work for a request. The system can refuse one: the container or user has a limit,
//! or there is no memory for its stack. That fails the request, never the server.
use std::cell::Cell;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Mutex};
use std::thread::{Builder, JoinHandle, Scope, ScopedJoinHandle};

/// What Neo4j answers when it has no thread; drivers try again.
pub const NO_THREADS: &str = "Neo.TransientError.Request.NoThreadsAvailable";

static REFUSED: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static LEFT: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// The system did not start a thread.
#[derive(Debug)]
pub struct Refused(std::io::Error);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the server cannot start another thread ({}); try again, and look at the limit of \
             processes or threads of its container or user",
            self.0
        )
    }
}

/// Threads refused since the process began.
pub fn refused_total() -> u64 {
    REFUSED.load(Ordering::Relaxed)
}

/// For tests: this thread, and those that it starts, start only `count` more.
#[doc(hidden)]
pub fn allow_only(count: usize) {
    LEFT.set(count);
}

/// Runs `start` with what it must call first on the new thread.
fn start<H>(start: impl FnOnce(Builder, usize) -> std::io::Result<H>) -> Result<H, Refused> {
    let started = match LEFT.get() {
        0 => Err(std::io::ErrorKind::WouldBlock.into()),
        usize::MAX => start(Builder::new(), usize::MAX),
        left => {
            LEFT.set(left - 1);
            start(Builder::new(), left - 1)
        }
    };
    started.map_err(|error| {
        REFUSED.fetch_add(1, Ordering::Relaxed);
        Refused(error)
    })
}

/// [`std::thread::spawn`] with a name, and without its panic.
pub fn spawn<T: Send + 'static>(
    name: &str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<JoinHandle<T>, Refused> {
    start(|builder, left| {
        builder.name(name.into()).spawn(move || {
            LEFT.set(left);
            work()
        })
    })
}

type Job = Box<dyn FnOnce() + Send>;
type Jobs = mpsc::Sender<(Job, Helper)>;

/// Helpers with nothing to do that are kept for the next request.
const IDLE: usize = 64;
static HELPERS: Mutex<Vec<Helper>> = Mutex::new(Vec::new());

/// A thread for one job that outlives it: a new one for each short request costs more than the
/// request. Dropped without a job, its thread ends.
pub struct Helper(Jobs);

/// An idle helper, or a new one.
pub fn helper() -> Result<Helper, Refused> {
    if LEFT.get() == usize::MAX {
        if let Some(idle) = HELPERS.lock().unwrap_or_else(|e| e.into_inner()).pop() {
            return Ok(idle);
        }
    }
    let (jobs, given) = mpsc::channel::<(Job, Helper)>();
    spawn("brainwire-helper", move || {
        // It has its own sender only while it works, so one that is dropped ends it.
        while let Ok((job, own)) = given.recv() {
            job();
            let mut idle = HELPERS.lock().unwrap_or_else(|e| e.into_inner());
            if LEFT.get() == usize::MAX && idle.len() < IDLE {
                idle.push(own);
            }
        }
    })?;
    Ok(Helper(jobs))
}

impl Helper {
    pub fn run(self, job: impl FnOnce() + Send + 'static) {
        let jobs = self.0.clone();
        // The thread waits for it: it has not had a job since it was idle.
        let _ = jobs.send((Box::new(job), self));
    }
}

/// [`Scope::spawn`] without its panic.
pub fn spawn_scoped<'scope, T: Send + 'scope>(
    scope: &'scope Scope<'scope, '_>,
    work: impl FnOnce() -> T + Send + 'scope,
) -> Result<ScopedJoinHandle<'scope, T>, Refused> {
    start(|builder, left| {
        builder.spawn_scoped(scope, move || {
            LEFT.set(left);
            work()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_helper_works_again_and_one_that_panics_does_not() {
        let (told, who) = mpsc::channel();
        let ask = || {
            let told = told.clone();
            let job = move || told.send(std::thread::current().id()).unwrap();
            helper().unwrap().run(job);
            who.recv().unwrap()
        };
        let first = ask();
        let again = (0..200).any(|_| {
            std::thread::sleep(std::time::Duration::from_millis(1));
            ask() == first
        });
        assert!(again, "it was not kept");
        helper().unwrap().run(|| panic!("one job"));
        std::thread::sleep(std::time::Duration::from_millis(20));
        ask();
        drop(helper().unwrap());
        ask();
    }

    #[test]
    fn a_refused_thread_is_an_error_and_counted() {
        let before = refused_total();
        allow_only(1);
        let nested = spawn("test", || spawn("test", || ()).is_err()).unwrap();
        assert!(nested.join().unwrap(), "a thread hands its limit on");
        let refused = std::thread::scope(|scope| spawn_scoped(scope, || ()).err()).unwrap();
        assert!(refused.to_string().contains("cannot start another thread"));
        assert!(refused_total() >= before + 2);
        allow_only(usize::MAX);
        assert_eq!(spawn("test", || 7).unwrap().join().unwrap(), 7);
    }
}
