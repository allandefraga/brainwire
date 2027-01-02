//! Accepts TCP connections, negotiates the version, then feeds messages to a
//! Session and writes its responses back.

use std::collections::BTreeMap;
use std::sync::{atomic::Ordering, Arc, Mutex};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;

#[cfg(test)]
use crate::chunk::encode_message;
use crate::chunk::{queue_packstream_message, write_packstream_message, ChunkReader, ReadError};
use crate::handshake::{negotiate, response, MAGIC};
pub use crate::ingress::ProcessHeadroom;
use crate::ingress::{IngressLease, IngressPool, Waiting};
use crate::message::{parse_request, Request, Response};
use crate::metrics::{Closed, Throttle};
#[cfg(test)]
use crate::packstream::{pack, unpack};
use crate::packstream::{unpack_admitted, PackError};
use crate::proxy::{Network, PerPeer};
use crate::session::{
    of_a_probe, AuthMode, EngineError, QueryEngine, Session, State, MEMORY_LIMIT,
};

/// Default cap on assembled PackStream payload bytes per Bolt message,
/// excluding chunk framing and NOOPs. Announced chunks are checked even if
/// the client never sends their body or the message terminator.
/// The platform's own bulk writes set the realistic
/// ceiling: a 250,000-row batch reaches about 200 MB in a single parameter,
/// so 256 MiB leaves headroom above that while still bounding memory. Use
/// [`serve_with_limit`] to override it.
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
/// Default quota for PackStream owned payloads and container backing storage.
pub const DEFAULT_MAX_DECODED_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_INGRESS_MEMORY_BYTES: usize = 256 * 1024 * 1024;
/// Connections open at the same time when [`ConnectionLimits`] does not say.
pub const DEFAULT_MAX_CONNECTIONS: usize = 64;
/// Clients over the limit that are being told so, and how long that may take.
const MAX_REFUSALS: usize = 16;
const REFUSAL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
/// Places on top of `max_connections` for the health probes of this computer or container, and
/// how long one may stay. See [`crate::session::of_a_probe`] for what it may ask.
const PROBE_PLACES: usize = 8;
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Cap on each message before login. HELLO and LOGON are small; a client that proved nothing
/// must not fill the input memory that logged-on sessions share.
const MAX_UNAUTHENTICATED_MESSAGE_BYTES: usize = 64 * 1024;
/// Absolute deadline for reading the handshake and writing its version reply.
pub const DEFAULT_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Absolute IO budget until successful authentication, renewed after LOGOFF.
/// Synchronous parsing and engine work can postpone enforcement.
pub const DEFAULT_AUTHENTICATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Complete request and response IO budgets; synchronous query work is excluded.
#[derive(Debug, Clone, Copy)]
pub struct ConnectionLimits {
    pub max_message_bytes: usize,
    pub max_decoded_message_bytes: usize,
    pub io_timeout: std::time::Duration,
    /// Shared assembled-input capacity and decoded-storage quota for this listener.
    pub ingress_memory_bytes: usize,
    /// Connections open at the same time; at least 1.
    pub max_connections: usize,
    /// How long a client waits without a word before it gets an empty chunk (a Bolt NOOP), while
    /// its request runs or waits. Idle connections get none.
    pub keep_alive: std::time::Duration,
}

/// A load balancer or firewall closes a connection that is silent for a minute or more (HAProxy's
/// usual setting, the shortest of the common ones); this leaves room for a few lost ones.
const DEFAULT_KEEP_ALIVE: std::time::Duration = std::time::Duration::from_secs(10);

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            max_decoded_message_bytes: DEFAULT_MAX_DECODED_MESSAGE_BYTES,
            io_timeout: std::time::Duration::from_secs(300),
            ingress_memory_bytes: DEFAULT_INGRESS_MEMORY_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            keep_alive: DEFAULT_KEEP_ALIVE,
        }
    }
}

pub async fn serve<E, F>(listener: TcpListener, make_engine: F) -> std::io::Result<()>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_with_limit(listener, make_engine, DEFAULT_MAX_MESSAGE_BYTES).await
}

/// Same as [`serve`], but with an explicit cap on a single message's size
/// instead of [`DEFAULT_MAX_MESSAGE_BYTES`]. Mainly for tests, which use a
/// small limit so they do not need to allocate or transmit hundreds of MiB
/// to prove the cap works.
pub async fn serve_with_limit<E, F>(
    listener: TcpListener,
    make_engine: F,
    max_message_bytes: usize,
) -> std::io::Result<()>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_with_auth_and_limit(listener, make_engine, max_message_bytes, AuthMode::AllowAll).await
}

/// Serve with an explicit authentication policy. Protected engines must accept
/// authenticated access contexts. Use [`serve_with_listener_options`] for TLS.
pub async fn serve_with_auth_and_limit<E, F>(
    listener: TcpListener,
    make_engine: F,
    max_message_bytes: usize,
    auth: AuthMode,
) -> std::io::Result<()>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_with_auth_and_limits(
        listener,
        make_engine,
        max_message_bytes,
        DEFAULT_MAX_DECODED_MESSAGE_BYTES,
        auth,
    )
    .await
}

/// Serve with independent encoded-message and decoded-storage caps.
pub async fn serve_with_auth_and_limits<E, F>(
    listener: TcpListener,
    make_engine: F,
    max_message_bytes: usize,
    max_decoded_message_bytes: usize,
    auth: AuthMode,
) -> std::io::Result<()>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_with_connection_limits(
        listener,
        make_engine,
        ConnectionLimits {
            max_message_bytes,
            max_decoded_message_bytes,
            ..ConnectionLimits::default()
        },
        auth,
    )
    .await
}

/// Serve with encoded/decoded caps and absolute authenticated IO budgets.
pub async fn serve_with_connection_limits<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
) -> std::io::Result<()>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_until(
        listener,
        make_engine,
        limits,
        auth,
        std::future::pending(),
        std::time::Duration::ZERO,
    )
    .await
    .map(|_| ())
}

/// Serve until `shutdown` completes, then drain: stop accepting, close each
/// session at its next idle message boundary (outside a transaction or result
/// stream), refuse new work with a transient FAILURE, and wait at most `grace`
/// for open transactions/streams to finish. Then the rest is ended: running
/// queries are cancelled, open transactions roll back, a COMMIT that began goes
/// to its end and is answered, and each client gets a transient FAILURE.
/// Returns the number of sessions that did not end within [`LAST_CALL`]; their
/// unacknowledged work is abandoned when the caller stops the runtime.
pub async fn serve_until<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
    shutdown: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
) -> std::io::Result<usize>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_until_with_ingress_headroom(listener, make_engine, limits, auth, shutdown, grace, None)
        .await
}

/// Serve with optional sampled process headroom for positive input-buffer growth.
/// This limits the ingress pool, independently of query reservations and other allocations.
pub async fn serve_until_with_ingress_headroom<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
    shutdown: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
    process_headroom: Option<ProcessHeadroom>,
) -> std::io::Result<usize>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_admitted(
        listener,
        make_engine,
        limits,
        auth,
        shutdown,
        grace,
        (process_headroom, ListenerOptions::default()),
    )
    .await
}

/// Use one process reservation ledger shared with the query pool.
pub async fn serve_until_with_shared_admission<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
    shutdown: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
    ledger: Option<Arc<brainwire_core::admission::MemoryAdmission>>,
) -> std::io::Result<usize>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_with_listener_options(
        listener,
        make_engine,
        limits,
        auth,
        shutdown,
        grace,
        ListenerOptions {
            ledger,
            ..ListenerOptions::default()
        },
    )
    .await
}

/// Optional transport and shared ingress admission for the Bolt listener.
#[derive(Default)]
pub struct ListenerOptions {
    pub ledger: Option<Arc<brainwire_core::admission::MemoryAdmission>>,
    pub tls: Option<TlsAcceptor>,
    /// How long a message may wait for input memory before it is refused; zero refuses at once.
    pub ingress_wait: std::time::Duration,
    /// The audit log, when it is on.
    pub audit: Option<Arc<crate::audit::Log>>,
    /// The proxies that say whose connection they pass on, with a PROXY protocol v2 header at
    /// its start. From these it is required; from others it is an error like any other bytes.
    pub proxies: Vec<Network>,
    /// The most connections one client address may have; zero is no limit. This computer has none.
    pub max_connections_per_peer: usize,
}

pub async fn serve_with_listener_options<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
    shutdown: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
    options: ListenerOptions,
) -> std::io::Result<usize>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    serve_admitted(
        listener,
        make_engine,
        limits,
        auth,
        shutdown,
        grace,
        (None, options),
    )
    .await
}

/// How far a shutdown went.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd)]
enum Drain {
    No,
    /// Idle sessions close; open transactions and results go on.
    Started,
    /// The grace period is over: everything ends.
    Over,
}
/// How long the sessions have to end once the grace period is over.
pub const LAST_CALL: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a client has to take its last answer then.
const LAST_ANSWER: std::time::Duration = std::time::Duration::from_secs(1);
/// How long a page that is on its way may take to its next record boundary, where the client can be
/// told. The system takes more only when some hundred KB were read: 1.4 s for a client that reads
/// 200 KB a second. Not longer, since `docker stop` kills 2 seconds after the default grace period.
const LAST_RECORD: std::time::Duration = std::time::Duration::from_millis(1_500);

/// Bytes of short records that go out in one call.
const TOGETHER: usize = 16 * 1024;

/// Connections that may lose their place to a new one, in the order they lose it: `false` goes
/// before `true`, then the oldest first.
/// Of the ordinary places these are the connections that did not log on yet, with `true` for
/// one from this computer: silent sockets cannot keep real clients out, and strangers cannot
/// push out a health probe that is logging on. Of the probes' places `true` said it is a probe.
/// ponytail: a peer that opens 64 connections within one login still wins; limit it upstream.
#[derive(Clone, Default)]
struct Unproven(Arc<Mutex<Waitlist>>);
type Waitlist = BTreeMap<(bool, u64), oneshot::Sender<()>>;

/// A connection's place in [`Unproven`], given up at login or when the connection ends.
struct Place(Unproven, (bool, u64));

impl Unproven {
    fn enter(&self, last: bool, id: u64) -> (Place, oneshot::Receiver<()>) {
        let (sender, evicted) = oneshot::channel();
        self.0.lock().expect("unproven").insert((last, id), sender);
        (Place(self.clone(), (last, id)), evicted)
    }
    /// `any`: also those that go last.
    fn evict_oldest(&self, any: bool) -> bool {
        let mut waiting = self.0.lock().expect("unproven");
        let first = waiting.first_entry().filter(|first| any || !first.key().0);
        first.is_some_and(|first| first.remove().send(()).is_ok())
    }
    /// One of `places`, of which these connections hold some.
    async fn make_room(&self, places: &Arc<Semaphore>, any: bool) -> Option<OwnedSemaphorePermit> {
        if let Ok(place) = Arc::clone(places).try_acquire_owned() {
            return Some(place);
        }
        if !self.evict_oldest(any) {
            return None;
        }
        // The evicted connection frees its place as soon as its task is polled.
        let freed = Arc::clone(places).acquire_owned();
        let freed = tokio::time::timeout(std::time::Duration::from_secs(1), freed).await;
        freed.ok().and_then(Result::ok)
    }
}

impl Place {
    /// From now on this one goes last.
    fn goes_last(&mut self) {
        let mut waiting = self.0 .0.lock().expect("unproven");
        if let Some(sender) = waiting.remove(&self.1) {
            self.1 .0 = true;
            waiting.insert(self.1, sender);
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0 .0.lock().expect("unproven").remove(&self.1);
    }
}

/// What a connection in a probe's place holds: every ordinary one was taken.
struct Probe {
    _permit: OwnedSemaphorePermit,
    place: Place,
    /// For a client that turns out not to be a probe.
    refusals: Arc<Semaphore>,
}

/// From this computer or container, where its health probe runs.
fn is_local(peer: std::net::SocketAddr) -> bool {
    peer.ip().to_canonical().is_loopback()
}

/// The audit log, when it is on, and the client of a connection.
type Audited = Option<(Arc<crate::audit::Log>, std::net::SocketAddr)>;

/// What one connection shares with the others, and where it came from.
struct Shared {
    ingress_pool: Arc<IngressPool>,
    ingress_wait: std::time::Duration,
    place: Option<Place>,
    probe: Option<Probe>,
    local: Option<std::net::SocketAddr>,
    audit: Audited,
}

impl Shared {
    fn new(ingress_pool: Arc<IngressPool>) -> Self {
        Self {
            ingress_pool,
            ingress_wait: std::time::Duration::ZERO,
            place: None,
            probe: None,
            local: None,
            audit: None,
        }
    }
}

async fn serve_admitted<E, F>(
    listener: TcpListener,
    make_engine: F,
    limits: ConnectionLimits,
    auth: AuthMode,
    shutdown: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
    (process_headroom, options): (Option<ProcessHeadroom>, ListenerOptions),
) -> std::io::Result<usize>
where
    E: QueryEngine + Send + 'static,
    F: Fn() -> E + Send + Sync + 'static,
{
    let ListenerOptions {
        ledger,
        tls,
        ingress_wait,
        audit,
        proxies,
        max_connections_per_peer,
    } = options;
    if limits.ingress_memory_bytes == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "ingress memory budget must be positive",
        ));
    }
    if limits.max_connections == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the number of connections must be positive",
        ));
    }
    let ingress_pool = if let Some(ledger) = ledger {
        IngressPool::with_ledger(limits.ingress_memory_bytes, ledger)
    } else {
        match process_headroom {
            Some(headroom) => {
                IngressPool::with_process_headroom(limits.ingress_memory_bytes, Some(headroom))
            }
            None => IngressPool::new(limits.ingress_memory_bytes),
        }
    }
    .exempting(limits.max_connections);
    let make_engine = Arc::new(make_engine);
    let permits = Arc::new(Semaphore::new(limits.max_connections));
    let refusals = Arc::new(Semaphore::new(MAX_REFUSALS));
    let unproven = Unproven::default();
    let probe_places = Arc::new(Semaphore::new(PROBE_PLACES));
    let probing = Unproven::default();
    let peers = PerPeer::default();
    // Of an address; none is no limit, and `Err` too many.
    let seat = move |client: std::net::IpAddr, local: bool| match max_connections_per_peer {
        limit if limit > 0 && !local => peers.sit(client, limit).map(Some).ok_or(()),
        _ => Ok(None),
    };
    let too_many = format!(
        "this address has {max_connections_per_peer} connections to the server open, the most \
         one may have; close idle ones or try again"
    );
    let all_in_use = all_in_use(limits.max_connections);
    let mut accepted_count = 0u64;
    let (drain, draining) = watch::channel(Drain::No);
    // Requests run on Tokio's blocking threads. If the system gives no more, one waits for a
    // thread that is there; with none there, its connection would be lost. Tokio ends them after
    // 10 idle seconds, so use one more often.
    let mut keep_one_thread = tokio::time::interval(std::time::Duration::from_secs(5));
    keep_one_thread.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut shutdown => break,
            _ = keep_one_thread.tick() => {
                drop(tokio::task::spawn_blocking(|| ()));
                continue;
            }
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(err) => {
                // A single bad `accept()` must never end the process: with a
                // low file-descriptor ulimit and enough idle connections that
                // never send the handshake, this was previously reached
                // (EMFILE) and the `?` below took the whole server down,
                // refusing every new client from then on. Log and keep
                // serving instead.
                static LINES: Throttle = Throttle::new();
                if let Some(more) = LINES.pass() {
                    eprintln!("brainwire-bolt: accept() failed: {err}{more}");
                }
                if is_resource_exhausted(&err) {
                    // The shortage will not clear itself between this
                    // `accept()` and the next: spinning the loop as fast as
                    // possible only burns CPU (and floods this log) while
                    // existing connections close and free the resource up.
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                continue;
            }
        };
        if let Err(err) = prepare(&stream) {
            static LINES: Throttle = Throttle::new();
            if let Some(more) = LINES.pass() {
                eprintln!("brainwire-bolt: cannot set the options of a socket: {err}{more}");
            }
            continue;
        }
        accepted_count += 1;
        // Until its header is read, a proxy speaks for somebody else.
        let proxied = proxies.iter().any(|proxy| proxy.contains(peer.ip()));
        let local_peer = is_local(peer) && !proxied;
        let seated = match proxied {
            false => seat(peer.ip(), local_peer),
            true => Ok(None),
        };
        let permit = match seated {
            Ok(_) => unproven.make_room(&permits, local_peer).await,
            Err(()) => None,
        };
        let probe = match permit {
            // A full server is a healthy one: its probes have places of their own.
            None if is_local(peer) && seated.is_ok() => {
                probing.make_room(&probe_places, true).await
            }
            _ => None,
        };
        if permit.is_none() && probe.is_none() {
            let message = match seated {
                Ok(_) => {
                    crate::metrics::refused();
                    all_in_use.clone()
                }
                Err(()) => {
                    crate::metrics::Open::new().ended(Closed::PeerLimit, peer.ip().to_canonical());
                    too_many.clone()
                }
            };
            // Few at a time and not for long; the others are closed without a word.
            if let Ok(refusal) = Arc::clone(&refusals).try_acquire_owned() {
                let tls = tls.clone();
                tokio::spawn(async move {
                    let _refusal = refusal;
                    let header = proxied.then_some(peer);
                    let _ = tokio::time::timeout(
                        REFUSAL_TIMEOUT,
                        refuse(stream, header, tls, &message),
                    )
                    .await;
                });
            }
            continue;
        };
        let (place, probe, evicted) = match probe {
            None => {
                let (place, evicted) = unproven.enter(local_peer, accepted_count);
                (Some(place), None, evicted)
            }
            Some(permit) => {
                let (place, evicted) = probing.enter(false, accepted_count);
                let probe = Probe {
                    _permit: permit,
                    place,
                    refusals: Arc::clone(&refusals),
                };
                (None, Some(probe), evicted)
            }
        };
        let timeout = probe.is_some().then_some(PROBE_TIMEOUT);
        let make = Arc::clone(&make_engine);
        let auth = auth.clone();
        let mut draining = draining.clone();
        let tls = tls.clone();
        let deadline = tokio::time::Instant::now() + DEFAULT_HANDSHAKE_TIMEOUT;
        let mut shared = Shared {
            ingress_wait,
            place,
            probe,
            local: stream.local_addr().ok(),
            audit: audit.clone().map(|log| (log, peer)),
            ..Shared::new(Arc::clone(&ingress_pool))
        };
        let named = Arc::new(std::sync::OnceLock::new());
        let client = Arc::clone(&named);
        let (seat, refusals) = (seat.clone(), Arc::clone(&refusals));
        let (too_many, all_in_use) = (too_many.clone(), all_in_use.clone());
        let connection = async move {
            let mut stream = stream;
            // Held as long as the connection.
            let mut _seat = seated;
            if proxied {
                let header = tokio::select! {
                    biased;
                    () = reached(&mut draining, Drain::Started) => return Closed::Shutdown,
                    header = tokio::time::timeout_at(
                        deadline,
                        crate::proxy::client(&mut stream, peer),
                    ) => header,
                };
                let address = match header {
                    Ok(Ok(address)) => address,
                    Ok(Err(error)) => return Closed::of(&error),
                    Err(_) => return Closed::HandshakeTimeout,
                };
                let _ = named.set(address.ip());
                if let Some((_, client)) = &mut shared.audit {
                    *client = address;
                }
                // Both: a proxy elsewhere has clients on its own loopback address.
                let local = is_local(peer) && is_local(address);
                _seat = seat(address.ip(), local);
                let refusal = if _seat.is_err() {
                    Some((Closed::PeerLimit, too_many))
                } else if shared.probe.is_some() && !local {
                    crate::metrics::refused();
                    Some((Closed::Evicted, all_in_use))
                } else {
                    None
                };
                if let Some((reason, message)) = refusal {
                    drop(shared.probe.take());
                    if let Ok(_refusal) = refusals.try_acquire_owned() {
                        let answer = refuse(stream, None, tls, &message);
                        let _ = tokio::time::timeout(REFUSAL_TIMEOUT, answer).await;
                    }
                    return reason;
                }
                // A client of the proxy cannot say this, and from here on it cannot push it out.
                let probe = shared.probe.as_mut().map(|probe| &mut probe.place);
                if let (true, Some(place)) = (local, shared.place.as_mut().or(probe)) {
                    place.goes_last();
                }
            }
            if let Some(tls) = tls {
                let accepted = tokio::select! {
                    biased;
                    () = reached(&mut draining, Drain::Started) => return Closed::Shutdown,
                    accepted = tokio::time::timeout_at(deadline, tls.accept(stream)) => accepted,
                };
                let mut stream = match accepted {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(error)) if Closed::of(&error) == Closed::Client => {
                        return Closed::Client;
                    }
                    Ok(Err(_)) => return Closed::TlsFailed,
                    Err(_) => return Closed::TlsTimeout,
                };
                let engine = make();
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Closed::TlsTimeout;
                }
                let result = handle_connection_with_ingress(
                    &mut stream,
                    engine,
                    limits,
                    auth,
                    (remaining, DEFAULT_AUTHENTICATION_TIMEOUT),
                    draining,
                    shared,
                )
                .await;
                if result.is_ok() {
                    // Send TLS close_notify on clean Bolt shutdown.
                    let _ =
                        tokio::time::timeout(std::time::Duration::from_secs(1), stream.shutdown())
                            .await;
                }
                return result.unwrap_or_else(|error| Closed::of(&error));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            handle_connection_with_ingress(
                stream,
                make(),
                limits,
                auth,
                (remaining, DEFAULT_AUTHENTICATION_TIMEOUT),
                draining,
                shared,
            )
            .await
            .unwrap_or_else(|error| Closed::of(&error))
        };
        tokio::spawn(async move {
            // `connections_open` counts what `max_connections` limits.
            let mut permit = permit.map(|permit| (permit, crate::metrics::Open::new()));
            let connection = async {
                match timeout {
                    Some(timeout) => tokio::time::timeout(timeout, connection)
                        .await
                        .unwrap_or(Closed::IoTimeout),
                    None => connection.await,
                }
            };
            let reason = tokio::select! {
                reason = connection => reason,
                // An error means the place was given up: the client logged on.
                Ok(()) = evicted => Closed::Evicted,
            };
            if let Some((_, open)) = &mut permit {
                open.ended(reason, *client.get_or_init(|| peer.ip().to_canonical()));
            }
        });
    }
    drop(listener);
    let _ = drain.send(Drain::Started);
    let open = || limits.max_connections - permits.available_permits();
    let all = u32::try_from(limits.max_connections).unwrap_or(u32::MAX);
    if tokio::time::timeout(grace, permits.acquire_many(all))
        .await
        .is_err()
    {
        eprintln!(
            "brainwire: the shutdown grace of {} ms is over with {} session(s) open; cancelling \
             their queries and rolling back what they did not commit",
            grace.as_millis(),
            open()
        );
        let _ = drain.send(Drain::Over);
        let _ = tokio::time::timeout(LAST_CALL, permits.acquire_many(all)).await;
    }
    Ok(open())
}

/// Sessions that can close without losing acknowledged or in-flight work.
fn idle(state: State) -> bool {
    matches!(
        state,
        State::Connected | State::Authentication | State::Ready | State::Failed
    )
}

/// Completes once the shutdown went this far; never, if the server has no drain signal.
async fn reached(draining: &mut watch::Receiver<Drain>, stage: Drain) {
    if draining.wait_for(|now| *now >= stage).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// What a session that was not done hears when the grace period is over. Drivers try again,
/// unless its transaction `lasts`: did something that the rollback did not undo.
async fn say_stopped(mut output: impl AsyncWrite + Unpin, lasts: bool) -> std::io::Result<()> {
    let (code, message) = if lasts {
        (
            "Neo.ClientError.Transaction.CommitOutcomeUnknown",
            "the server is shutting down and stopped this work. What had taken effect stays: \
             administrative statements, checkpoints, and the batches that \
             CALL { } IN TRANSACTIONS committed. The rest was rolled back. \
             Look at the graph before you run it again",
        )
    } else {
        (
            "Neo.TransientError.General.DatabaseUnavailable",
            "the server is shutting down; what was not committed was rolled back",
        )
    };
    let answer = async {
        write_failure(&mut output, code, message).await?;
        output.shutdown().await
    };
    tokio::time::timeout(LAST_ANSWER, answer).await?
}

/// The options of an accepted socket.
fn prepare(stream: &tokio::net::TcpStream) -> std::io::Result<()> {
    // Bolt exchanges several small request/response frames. Disable Nagle's
    // algorithm so a response is not delayed while waiting for another
    // small packet to fill a TCP segment.
    stream.set_nodelay(true)?;
    // A client that lost its power or its network says nothing. The system asks after a silent
    // minute, and ends the connection after another without an answer.
    let ask = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(60))
        .with_interval(std::time::Duration::from_secs(10))
        .with_retries(6);
    socket2::SockRef::from(stream).set_tcp_keepalive(&ask)
}

/// True when an `accept()` error means the process (or the whole system) is
/// out of some finite resource -- file descriptors, the socket backlog, or
/// kernel memory -- rather than a problem specific to one connection
/// attempt (for example `ECONNABORTED` from a peer that reset before the
/// handshake finished). [`serve_with_limit`] backs off briefly for these
/// instead of spinning the accept loop as fast as the kernel will let it
/// fail, which only burns CPU while the shortage persists; anything else is
/// safe, and better, to retry at once.
fn is_resource_exhausted(err: &std::io::Error) -> bool {
    // `ENOMEM` has a portable `ErrorKind` (stable since Rust 1.68). EMFILE,
    // ENFILE and ENOBUFS do not, so those are matched by raw errno instead,
    // which is why the numeric values need `cfg`: ENOBUFS differs between
    // macOS (55) and Linux (105) even though EMFILE/ENFILE/ENOMEM agree.
    if err.kind() == std::io::ErrorKind::OutOfMemory {
        return true;
    }
    #[cfg(target_os = "macos")]
    const EXHAUSTED: [i32; 3] = [
        24, /* EMFILE */
        23, /* ENFILE */
        55, /* ENOBUFS */
    ];
    #[cfg(target_os = "linux")]
    const EXHAUSTED: [i32; 3] = [
        24,  /* EMFILE */
        23,  /* ENFILE */
        105, /* ENOBUFS */
    ];
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    const EXHAUSTED: [i32; 0] = [];

    matches!(err.raw_os_error(), Some(code) if EXHAUSTED.contains(&code))
}

#[cfg(test)]
async fn handle_connection<E: QueryEngine + Send + 'static, S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    engine: E,
    max_message_bytes: usize,
    auth: AuthMode,
) -> std::io::Result<()> {
    handle_connection_with_timeouts(
        stream,
        engine,
        max_message_bytes,
        auth,
        DEFAULT_HANDSHAKE_TIMEOUT,
        DEFAULT_AUTHENTICATION_TIMEOUT,
    )
    .await
}

#[cfg(test)]
async fn handle_connection_with_timeouts<
    E: QueryEngine + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin,
>(
    stream: S,
    engine: E,
    max_message_bytes: usize,
    auth: AuthMode,
    handshake_timeout: std::time::Duration,
    authentication_timeout: std::time::Duration,
) -> std::io::Result<()> {
    handle_connection_with_limits_and_timeouts(
        stream,
        engine,
        max_message_bytes,
        DEFAULT_MAX_DECODED_MESSAGE_BYTES,
        auth,
        handshake_timeout,
        authentication_timeout,
    )
    .await
}

#[cfg(test)]
async fn handle_connection_with_limits_and_timeouts<
    E: QueryEngine + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin,
>(
    stream: S,
    engine: E,
    max_message_bytes: usize,
    max_decoded_message_bytes: usize,
    auth: AuthMode,
    handshake_timeout: std::time::Duration,
    authentication_timeout: std::time::Duration,
) -> std::io::Result<()> {
    handle_connection_with_connection_timeouts(
        stream,
        engine,
        ConnectionLimits {
            max_message_bytes,
            max_decoded_message_bytes,
            ..ConnectionLimits::default()
        },
        auth,
        handshake_timeout,
        authentication_timeout,
        watch::channel(Drain::No).1,
    )
    .await
}

#[cfg(test)]
async fn handle_connection_with_drain<
    E: QueryEngine + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin,
>(
    stream: S,
    engine: E,
    draining: watch::Receiver<Drain>,
) -> std::io::Result<()> {
    handle_connection_with_connection_timeouts(
        stream,
        engine,
        ConnectionLimits::default(),
        AuthMode::AllowAll,
        DEFAULT_HANDSHAKE_TIMEOUT,
        DEFAULT_AUTHENTICATION_TIMEOUT,
        draining,
    )
    .await
}

#[cfg(test)]
async fn handle_connection_with_connection_timeouts<
    E: QueryEngine + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin,
>(
    stream: S,
    engine: E,
    limits: ConnectionLimits,
    auth: AuthMode,
    handshake_timeout: std::time::Duration,
    authentication_timeout: std::time::Duration,
    draining: watch::Receiver<Drain>,
) -> std::io::Result<()> {
    let pool = IngressPool::new(limits.ingress_memory_bytes);
    handle_connection_with_ingress(
        stream,
        engine,
        limits,
        auth,
        (handshake_timeout, authentication_timeout),
        draining,
        Shared::new(pool),
    )
    .await
    .map(drop)
}

const INGRESS_POLL: std::time::Duration = std::time::Duration::from_millis(50);
/// Bytes kept unread before the server stops reading ahead; one more read may go on top.
/// ponytail: a RESET behind more pipelined bytes than this is seen when the reader gets there.
const READ_AHEAD_BYTES: usize = 64 * 1024;

/// What the client asked for behind the request in hand.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Signal {
    Reset,
    /// GOODBYE, a closed socket or a broken one.
    Leave,
}

/// The reading half of a connection. The server keeps reading it while a request runs and while
/// records go out, so a RESET, a GOODBYE or a closed socket interrupts them.
struct Input<R> {
    stream: R,
    reader: ChunkReader,
    buf: Vec<u8>,
    closed: bool,
}

impl<R: AsyncRead + Unpin> Input<R> {
    /// One read. Dropping the future loses nothing.
    async fn read(&mut self) -> std::io::Result<usize> {
        let n = self.stream.read(&mut self.buf).await?;
        self.reader.push(&self.buf[..n]);
        self.closed = n == 0;
        Ok(n)
    }

    fn signal(&self) -> Option<Signal> {
        if self.closed || self.reader.goodbye_ahead() {
            Some(Signal::Leave)
        } else {
            self.reader.reset_ahead().then_some(Signal::Reset)
        }
    }

    /// Reads ahead, up to [`READ_AHEAD_BYTES`], until there is a signal.
    async fn watch(&mut self) -> Signal {
        loop {
            if let Some(signal) = self.signal() {
                return signal;
            }
            if self.reader.unread() >= READ_AHEAD_BYTES {
                std::future::pending::<()>().await;
            }
            if self.read().await.is_err() {
                self.closed = true;
            }
        }
    }

    /// Runs a write to its end, unless the client leaves first. A RESET waits for it: half a
    /// message on the wire would end the connection.
    async fn watch_write(
        &mut self,
        write: impl std::future::Future<Output = std::io::Result<()>>,
    ) -> std::io::Result<()> {
        tokio::pin!(write);
        tokio::select! {
            biased;
            signal = self.watch() => match signal {
                Signal::Reset => write.await,
                Signal::Leave => Err(std::io::ErrorKind::ConnectionAborted.into()),
            },
            written = &mut write => written,
        }
    }
}

fn logged_on(state: State) -> bool {
    matches!(
        state,
        State::Ready | State::Streaming | State::TxReady | State::TxStreaming | State::Failed
    )
}

fn ingress_refusal(ingress: &IngressLease, requested: u64, available: u64) -> EngineError {
    if ingress.hopeless() {
        return size_refusal(
            "ingress",
            requested,
            available,
            "message larger than the whole Bolt input memory; request not executed",
        );
    }
    EngineError::memory_refused(
        "ingress",
        requested,
        available,
        "shared Bolt input memory budget exhausted; request not executed",
    )
}

/// The same message is refused every time, so drivers must not repeat it.
fn size_refusal(reason: &str, requested: u64, available: u64, detail: &str) -> EngineError {
    EngineError {
        code: MEMORY_LIMIT.into(),
        ..EngineError::memory_refused(reason, requested, available, detail)
    }
}

/// Why a whole message that arrived cannot become a request, when that is no protocol violation.
fn decode_refusal(error: PackError, limit: usize) -> Option<EngineError> {
    match error {
        PackError::DecodedLimit { needed } => Some(size_refusal(
            "message_limit",
            needed as u64,
            limit as u64,
            &format!(
                "the message needs at least {needed} bytes once decoded, over the \
                 server.max_decoded_message limit of {limit} bytes; request not executed"
            ),
        )),
        PackError::TooDeep => Some(EngineError {
            code: "Neo.ClientError.Statement.ArgumentError".into(),
            message: format!("{error}; request not executed"),
        }),
        _ => None,
    }
}

async fn write_refusal<S: AsyncWrite + Unpin, E: QueryEngine>(
    stream: &mut S,
    session: &mut Session<E>,
    refusal: EngineError,
    io_timeout: std::time::Duration,
) -> std::io::Result<()> {
    let deadline = Some(tokio::time::Instant::now() + io_timeout);
    for response in session.refuse(refusal) {
        let value = response.into_value();
        io_with_deadline(session, deadline, write_packstream_message(stream, &value)).await?;
    }
    Ok(())
}

/// An empty chunk. Bolt allows it between messages since 4.1, and clients skip it.
const NOOP: [u8; 2] = [0, 0];

/// Runs `work` to its end; its client gets a NOOP after `first` and then after each `every`. No message is being written
/// meanwhile. An error means that half a NOOP is out and the rest cannot follow.
async fn keeping_alive<T>(
    output: &mut (impl AsyncWrite + Unpin),
    (first, every): (std::time::Duration, std::time::Duration),
    io_timeout: std::time::Duration,
    work: impl std::future::Future<Output = T>,
) -> std::io::Result<T> {
    tokio::pin!(work);
    let mut silence = first;
    loop {
        tokio::select! {
            biased;
            done = &mut work => return Ok(done),
            () = tokio::time::sleep(silence) => silence = every,
        }
        let mut sent = 0;
        let beat = async {
            while sent < NOOP.len() {
                match output.write(&NOOP[sent..]).await {
                    Ok(n) if n > 0 => sent += n,
                    // Who reads from this connection finds out why.
                    _ => return false,
                }
            }
            output.flush().await.is_ok()
        };
        let done = tokio::select! {
            biased;
            alive = beat => {
                if alive {
                    continue;
                }
                work.await
            }
            // The client does not read. Nothing of the NOOP is out, or all of it, or half.
            done = &mut work => done,
        };
        if sent == 1 {
            tokio::time::timeout(io_timeout, output.write_all(&NOOP[1..])).await??;
        }
        return Ok(done);
    }
}

/// Waits a moment for input memory. False: refuse the message now (its time is up, every message
/// waits and this is the youngest, or its client left or sent RESET).
async fn wait_for_ingress<S: AsyncRead + Unpin>(
    input: &mut Input<S>,
    output: &mut (impl AsyncWrite + Unpin),
    limits: &ConnectionLimits,
    ingress: &mut IngressLease,
    waiting: &mut Option<Waiting>,
    patience: std::time::Duration,
    request_deadline: &mut Option<tokio::time::Instant>,
) -> bool {
    if patience.is_zero() {
        return false;
    }
    ingress.stand_in_line(waiting);
    let place = waiting.as_mut().expect("in line");
    let mut gone = false;
    if !ingress.hopeless() && !place.over(patience) {
        let began = tokio::time::Instant::now();
        let every = limits.keep_alive;
        let first = if place.beat(every) {
            std::time::Duration::ZERO
        } else {
            every
        };
        // ponytail: polls, since process memory notifies nobody.
        let moment = async {
            tokio::select! {
                () = tokio::time::sleep(INGRESS_POLL) => {}
                _ = input.watch() => gone = true,
            }
        };
        if keeping_alive(output, (first, every), limits.io_timeout, moment)
            .await
            .is_err()
        {
            gone = true;
        }
        if let Some(deadline) = request_deadline {
            *deadline += began.elapsed();
        }
        if !gone {
            return true;
        }
    }
    place.refused = true;
    false
}

/// Reads the client's proposals and answers with the version chosen. False: there is none.
async fn shake_hands<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> std::io::Result<bool> {
    let mut hello = [0u8; 20];
    stream.read_exact(&mut hello).await?;
    if hello[..4] != MAGIC {
        return Ok(false);
    }
    let proposals: [u8; 16] = hello[4..].try_into().expect("16 bytes");
    let version = negotiate(&proposals);
    stream.write_all(&response(version)).await?;
    stream.flush().await?;
    Ok(version.is_some())
}

/// Tells a client over the connection limit why it is turned away.
async fn turn_away<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    message: &str,
) -> std::io::Result<()> {
    if shake_hands(&mut stream).await? {
        let (input, output) = tokio::io::split(stream);
        say_full(input, output, message).await?;
    }
    Ok(())
}

/// [`turn_away`] a connection as it was accepted; `proxy` is the peer if it sends a header first.
async fn refuse(
    mut stream: tokio::net::TcpStream,
    proxy: Option<std::net::SocketAddr>,
    tls: Option<TlsAcceptor>,
    message: &str,
) -> std::io::Result<()> {
    if let Some(peer) = proxy {
        crate::proxy::client(&mut stream, peer).await?;
    }
    match tls {
        Some(tls) => turn_away(tls.accept(stream).await?, message).await,
        None => turn_away(stream, message).await,
    }
}

fn all_in_use(connections: usize) -> String {
    format!(
        "all {connections} connections of this server are in use; \
         close idle ones or try again"
    )
}

/// What a client gets instead of a place. Its messages are thrown away unread, until it closes:
/// closing first could lose the answer on its way.
async fn say_full(
    input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
    message: &str,
) -> std::io::Result<()> {
    // As Neo4j answers when it has no thread for a connection; drivers try again.
    let code = "Neo.TransientError.Request.NoThreadsAvailable";
    write_failure(&mut output, code, message).await?;
    output.shutdown().await?;
    let mut unread = input.take(MAX_UNAUTHENTICATED_MESSAGE_BYTES as u64);
    while unread.read(&mut [0u8; 1024]).await? > 0 {}
    Ok(())
}

async fn handle_connection_with_ingress<
    E: QueryEngine + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin,
>(
    mut stream: S,
    engine: E,
    limits: ConnectionLimits,
    auth: AuthMode,
    (handshake_timeout, authentication_timeout): (std::time::Duration, std::time::Duration),
    mut draining: watch::Receiver<Drain>,
    Shared {
        ingress_pool,
        ingress_wait,
        mut place,
        mut probe,
        local,
        audit,
    }: Shared,
) -> std::io::Result<Closed> {
    let handshake = tokio::time::timeout(handshake_timeout, shake_hands(&mut stream));
    let negotiated = tokio::select! {
        negotiated = handshake => negotiated,
        () = reached(&mut draining, Drain::Started) => return Ok(Closed::Shutdown),
    }
    .map_err(|_| Closed::HandshakeTimeout.timed_out())??;
    if !negotiated {
        return Ok(Closed::HandshakeFailed);
    }
    let mut session = Session::new(engine, auth);
    session.listens_on(local);
    if let Some((log, peer)) = audit {
        session.audited(log, peer);
    }
    let mut authentication_deadline = Some(tokio::time::Instant::now() + authentication_timeout);
    let mut request_deadline = None;
    let mut ingress = ingress_pool.lease();
    let (stream, mut output) = tokio::io::split(stream);
    let mut input = Input {
        stream,
        reader: ChunkReader::default(),
        buf: vec![0u8; 64 * 1024],
        closed: false,
    };
    // The place in line of the message being read.
    let mut waiting: Option<Waiting> = None;
    // Until when the client may still ask for the result of a statement that took effect.
    let mut ask_until = None;
    loop {
        loop {
            // Also one that waits for memory, or whose client sends without a pause. An idle one
            // only closes, below.
            if *draining.borrow() == Drain::Over && !idle(session.state()) {
                let now = tokio::time::Instant::now();
                if !session.done() || *ask_until.get_or_insert(now + LAST_ANSWER) <= now {
                    drop(input);
                    drop(ingress);
                    let lasts = session.lasts();
                    session.close();
                    let _ = say_stopped(output, lasts).await;
                    return Ok(Closed::Shutdown);
                }
            }
            input.reader.patient = !ingress_wait.is_zero()
                && logged_on(session.state())
                && !waiting.as_ref().is_some_and(|place| place.refused);
            check_io_deadline(&mut session, authentication_deadline.or(request_deadline))?;
            let max_message_bytes = if logged_on(session.state()) && probe.is_none() {
                limits.max_message_bytes
            } else {
                limits
                    .max_message_bytes
                    .min(MAX_UNAUTHENTICATED_MESSAGE_BYTES)
            };
            let payload = match input
                .reader
                .next_message_admitted(max_message_bytes, Some(&mut ingress))
            {
                Ok(Some(payload)) => payload,
                Ok(None) => break,
                Err(ReadError::IngressExhausted { .. }) if input.reader.patient => {
                    wait_for_ingress(
                        &mut input,
                        &mut output,
                        &limits,
                        &mut ingress,
                        &mut waiting,
                        ingress_wait,
                        &mut request_deadline,
                    )
                    .await;
                    continue;
                }
                Err(ReadError::IngressExhausted {
                    requested,
                    available,
                }) if logged_on(session.state()) => {
                    // The reader skips the rest of this message; the session stays usable.
                    waiting = None;
                    let refusal = ingress_refusal(&ingress, requested, available);
                    drop(std::mem::replace(&mut ingress, ingress_pool.lease()));
                    if input.signal() == Some(Signal::Reset) {
                        session.interrupt();
                    }
                    write_refusal(&mut output, &mut session, refusal, limits.io_timeout).await?;
                    continue;
                }
                Err(error) => {
                    let (refusal, reason) = match error {
                        ReadError::IngressExhausted {
                            requested,
                            available,
                        } => (
                            ingress_refusal(&ingress, requested, available),
                            Closed::Error,
                        ),
                        _ => (
                            EngineError {
                                code: "Neo.ClientError.Request.Invalid".into(),
                                message: format!("message larger than {max_message_bytes} bytes"),
                            },
                            Closed::Protocol,
                        ),
                    };
                    drop(input);
                    drop(ingress);
                    session.close();
                    io_with_deadline(
                        &mut session,
                        authentication_deadline
                            .or_else(|| Some(tokio::time::Instant::now() + limits.io_timeout)),
                        write_failure(&mut output, &refusal.code, &refusal.message),
                    )
                    .await?;
                    return Ok(reason);
                }
            };
            let assembled = ingress.bytes();
            let (decoded, complete, (requested, available)) = loop {
                let mut bytes = payload.as_slice();
                let decoded =
                    unpack_admitted(&mut bytes, limits.max_decoded_message_bytes, &mut ingress);
                let hint = ingress.hint(payload.len());
                if !matches!(decoded, Err(PackError::IngressLimit)) || !logged_on(session.state()) {
                    break (decoded, bytes.is_empty(), hint);
                }
                // Decoding starts again from the assembled message.
                ingress.release(ingress.bytes() - assembled);
                if !wait_for_ingress(
                    &mut input,
                    &mut output,
                    &limits,
                    &mut ingress,
                    &mut waiting,
                    ingress_wait,
                    &mut request_deadline,
                )
                .await
                    || *draining.borrow() == Drain::Over
                {
                    break (decoded, false, hint);
                }
            };
            waiting = None;
            let full = matches!(decoded, Err(PackError::IngressLimit));
            let refusal = match &decoded {
                Err(PackError::IngressLimit) => {
                    Some(ingress_refusal(&ingress, requested, available))
                }
                Err(error) => decode_refusal(*error, limits.max_decoded_message_bytes),
                Ok(_) => None,
            };
            if let Some(refusal) = refusal.filter(|_| logged_on(session.state())) {
                // The message was read to its end, so the next one can follow.
                if full {
                    input.reader.allow_recovery_message();
                }
                drop(payload);
                drop(std::mem::replace(&mut ingress, ingress_pool.lease()));
                if input.signal() == Some(Signal::Reset) {
                    session.interrupt();
                }
                write_refusal(&mut output, &mut session, refusal, limits.io_timeout).await?;
                continue;
            }
            if full {
                let refusal = ingress_refusal(&ingress, requested, available);
                drop(payload);
                drop(input);
                drop(ingress);
                session.close();
                io_with_deadline(
                    &mut session,
                    authentication_deadline
                        .or_else(|| Some(tokio::time::Instant::now() + limits.io_timeout)),
                    write_failure(&mut output, &refusal.code, &refusal.message),
                )
                .await?;
                return Ok(Closed::Error);
            }
            let request = decoded
                .ok()
                .filter(|_| complete)
                .and_then(|value| parse_request(value).ok());
            drop(payload);
            if let (Some(asked), Some(mut held)) = (&request, probe.take()) {
                if !of_a_probe(asked) {
                    // An ordinary client: no place for it, and it must not keep a probe's.
                    crate::metrics::refused();
                    session.close();
                    let refusal = Arc::clone(&held.refusals).try_acquire_owned();
                    drop(held);
                    if refusal.is_ok() {
                        let message = all_in_use(limits.max_connections);
                        let full = say_full(input.stream, output, &message);
                        tokio::time::timeout(REFUSAL_TIMEOUT, full).await??;
                    }
                    return Ok(Closed::Evicted);
                }
                held.place.goes_last();
                probe = Some(held);
            }
            match request {
                Some(rejected_request)
                    if *draining.borrow() != Drain::No && idle(session.state()) =>
                {
                    drop(rejected_request);
                    drop(input);
                    drop(ingress);
                    session.close();
                    io_with_deadline(
                        &mut session,
                        authentication_deadline
                            .or_else(|| Some(tokio::time::Instant::now() + limits.io_timeout)),
                        write_failure(
                            &mut output,
                            "Neo.TransientError.General.DatabaseUnavailable",
                            "server is shutting down; request not executed",
                        ),
                    )
                    .await?;
                    return Ok(Closed::Shutdown);
                }
                Some(req) => {
                    let response_deadline = authentication_deadline;
                    check_io_deadline(&mut session, response_deadline.or(request_deadline))?;
                    // Write each bounded page before asking the engine for more. A
                    // client PULL -1 must not accumulate its entire result in memory.
                    let mut admission = Some(std::mem::replace(&mut ingress, ingress_pool.lease()));
                    // Why the session ends, if this request ends it.
                    let if_defunct = match &req {
                        Request::Goodbye => Closed::Client,
                        Request::Logon { .. } => Closed::LoginFailed,
                        Request::Hello { .. } | Request::Reset | Request::Logoff => {
                            Closed::Protocol
                        }
                        _ if logged_on(session.state()) => Closed::Error,
                        _ => Closed::Protocol,
                    };
                    let mut request = Some(req);
                    let mut write_deadline = None;
                    let gone = session.client_gone();
                    // LOGOFF and LOGON change who the client is: they are never skipped.
                    let interruptible = logged_on(session.state())
                        && !matches!(
                            request,
                            Some(
                                Request::Reset
                                    | Request::Goodbye
                                    | Request::Logoff
                                    | Request::Logon { .. }
                            )
                        );
                    while let Some(req) = request {
                        let signal = input.signal().filter(|_| interruptible);
                        // A COMMIT that arrived is carried out, whoever is left to hear it.
                        let commit = matches!(req, Request::Commit);
                        if signal == Some(Signal::Leave) && !commit {
                            session.close();
                            return Ok(Closed::Client);
                        }
                        // Nor is the end of a statement that took effect.
                        let stoppable = interruptible && !commit && !session.done();
                        // RocksDB calls are synchronous. Keep them off Tokio's IO workers.
                        let lease = admission.take();
                        let worker_started = tokio::time::Instant::now();
                        let (next, responses, continuation) =
                            if signal.is_none() && session.at_hand(&req) {
                                // Two threads that wait for each other cost more than these rows.
                                let _admission = lease;
                                let (responses, continuation) = session.handle_page(req);
                                (session, responses, continuation)
                            } else {
                                let mut work = tokio::task::spawn_blocking(move || {
                                    let _admission = lease;
                                    let mut session = session;
                                    if signal == Some(Signal::Reset) && !commit {
                                        session.interrupt();
                                    }
                                    let (responses, continuation) = session.handle_page(req);
                                    (session, responses, continuation)
                                });
                                // The engine stops waiting and working for a client that left or sent
                                // RESET, and when the server must go. A COMMIT goes to its end.
                                let worked = async {
                                    tokio::select! {
                                        biased;
                                        worked = &mut work => worked,
                                        () = async {
                                            tokio::select! {
                                                _ = input.watch() => {}
                                                () = reached(&mut draining, Drain::Over) => {}
                                            }
                                        }, if stoppable => {
                                            if let Some(gone) = &gone {
                                                gone.store(true, Ordering::Release);
                                            }
                                            work.await
                                        }
                                    }
                                };
                                let worked = keeping_alive(
                                    &mut output,
                                    (limits.keep_alive, limits.keep_alive),
                                    limits.io_timeout,
                                    worked,
                                )
                                .await?;
                                worked.map_err(|err| {
                                    std::io::Error::other(format!("query worker failed: {err}"))
                                })?
                            };
                        // Authenticated engine work is excluded from the IO budget,
                        // including work between pages of the same PULL.
                        if response_deadline.is_none() {
                            if let Some(deadline) = write_deadline.as_mut() {
                                *deadline += worker_started.elapsed();
                            }
                        }
                        session = next;
                        if let Some(gone) = &gone {
                            gone.store(false, Ordering::Release);
                        }
                        request = continuation;
                        check_io_deadline(&mut session, response_deadline)?;
                        // LOGOFF starts a fresh budget before its SUCCESS is written.
                        if response_deadline.is_none() && session.state() == State::Authentication {
                            authentication_deadline =
                                Some(tokio::time::Instant::now() + authentication_timeout);
                        }
                        let deadline = *write_deadline.get_or_insert_with(|| {
                            authentication_deadline
                                .unwrap_or_else(|| tokio::time::Instant::now() + limits.io_timeout)
                        });
                        // The client must learn how a commit ended; the rest a RESET drops.
                        let droppable = interruptible && !responses.settled;
                        // For the whole page, and not for each record of it. The answer to a commit
                        // has until LAST_CALL: a session that ends before means its client knows.
                        let mut over = draining.clone();
                        let too_late = async {
                            reached(&mut over, Drain::Over).await;
                            tokio::time::sleep(LAST_RECORD).await;
                        };
                        tokio::pin!(too_late);
                        // Short records go out together. What is in the buffer may be the end of
                        // one that has begun, so it is always sent before anything else is.
                        let mut out = tokio::io::BufWriter::with_capacity(TOGETHER, &mut output);
                        // Holds the memory of the rows until the last of them is sent.
                        let mut responses = responses.into_iter();
                        for r in responses.by_ref().map(Some).chain([None]) {
                            if droppable && *draining.borrow() == Drain::Over {
                                let _ = tokio::time::timeout(LAST_ANSWER, out.flush()).await;
                                let lasts = session.lasts();
                                session.close();
                                let _ = say_stopped(output, lasts).await;
                                return Ok(Closed::Shutdown);
                            }
                            check_io_deadline(&mut session, Some(deadline))?;
                            let dropped = droppable && input.signal() == Some(Signal::Reset);
                            let last = r.is_none();
                            let value = match r {
                                Some(_) if dropped => Some(Response::Ignored.into_value()),
                                r => r.map(Response::into_value),
                            };
                            let write = async {
                                if let Some(value) = &value {
                                    queue_packstream_message(&mut out, value).await?;
                                }
                                if last || dropped {
                                    out.flush().await?;
                                }
                                Ok(())
                            };
                            let write = async {
                                if droppable {
                                    input.watch_write(write).await
                                } else {
                                    write.await
                                }
                            };
                            let written = tokio::select! {
                                biased;
                                written = io_with_deadline(&mut session, Some(deadline), write) => written,
                                // It does not read: half a message is on its way, so no more is said.
                                () = &mut too_late, if droppable => return Err(Closed::Shutdown.timed_out()),
                            };
                            if written.is_err() && input.signal() == Some(Signal::Leave) {
                                return Ok(Closed::Client);
                            }
                            written?;
                            if dropped && !last {
                                request = None;
                                break;
                            }
                        }
                        check_io_deadline(&mut session, Some(deadline))?;
                    }
                    if session.state() == State::Defunct {
                        return Ok(if_defunct);
                    }
                    if !matches!(session.state(), State::Connected | State::Authentication) {
                        drop(place.take());
                        authentication_deadline = None;
                        request_deadline = Some(tokio::time::Instant::now() + limits.io_timeout);
                    } else {
                        request_deadline = None;
                    }
                }
                None => {
                    // A message the server cannot even parse is a protocol
                    // violation, which is fatal (research/bolt.md section 3:
                    // the server goes to DEFUNCT and closes the connection).
                    // Tell the client why, then close instead of carrying on
                    // with a session that never saw the failure.
                    drop(input);
                    drop(ingress);
                    session.close();
                    io_with_deadline(
                        &mut session,
                        authentication_deadline
                            .or_else(|| Some(tokio::time::Instant::now() + limits.io_timeout)),
                        write_failure(
                            &mut output,
                            "Neo.ClientError.Request.Invalid",
                            "malformed message",
                        ),
                    )
                    .await?;
                    return Ok(Closed::Protocol);
                }
            }
        }
        if input.closed {
            session.close();
            return Ok(if input.closed {
                Closed::Client
            } else {
                Closed::Shutdown
            });
        }
        let wait_for = if idle(session.state()) {
            Drain::Started
        } else {
            Drain::Over
        };
        let n = tokio::select! {
            biased;
            n = io_with_deadline(
                &mut session,
                authentication_deadline.or(request_deadline),
                input.read(),
            ) => n?,
            () = async {
                reached(&mut draining, wait_for).await;
                if let Some(ask_until) = ask_until {
                    tokio::time::sleep_until(ask_until).await;
                }
            } => {
                if wait_for == Drain::Over {
                    continue;
                }
                0
            }
        };
        if n == 0 {
            session.close();
            return Ok(if input.closed {
                Closed::Client
            } else {
                Closed::Shutdown
            });
        }
    }
}

fn check_io_deadline<E: QueryEngine>(
    session: &mut Session<E>,
    deadline: Option<tokio::time::Instant>,
) -> std::io::Result<()> {
    if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
        return Err(out_of_time(session));
    }
    Ok(())
}

/// Ends a session that was too slow.
fn out_of_time<E: QueryEngine>(session: &mut Session<E>) -> std::io::Error {
    let reason = match session.state() {
        State::Connected | State::Authentication => Closed::LoginTimeout,
        _ => Closed::IoTimeout,
    };
    session.close();
    reason.timed_out()
}

async fn io_with_deadline<E: QueryEngine, T>(
    session: &mut Session<E>,
    deadline: Option<tokio::time::Instant>,
    operation: impl std::future::Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
    check_io_deadline(session, deadline)?;
    let result = match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, operation).await {
            Ok(result) => result,
            Err(_) => return Err(out_of_time(session)),
        },
        None => operation.await,
    };
    check_io_deadline(session, deadline)?;
    if result.is_err() {
        session.close();
    }
    result
}

/// Packs a FAILURE, chunk-encodes it and writes it to `stream`.
async fn write_failure<S: AsyncWrite + Unpin>(
    stream: &mut S,
    code: &str,
    message: &str,
) -> std::io::Result<()> {
    let value = Response::Failure {
        code: code.to_string(),
        message: message.to_string(),
    }
    .into_value();
    write_packstream_message(stream, &value).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packstream::PackValue;
    use crate::session::StubEngine;
    use tokio::net::TcpStream;

    fn pooled_connection<E: QueryEngine + Send + 'static>(
        server: tokio::io::DuplexStream,
        engine: E,
        pool: Arc<IngressPool>,
        timeout: std::time::Duration,
    ) -> tokio::task::JoinHandle<std::io::Result<Closed>> {
        waiting_connection(server, engine, pool, timeout, std::time::Duration::ZERO)
    }

    fn waiting_connection<E: QueryEngine + Send + 'static>(
        server: tokio::io::DuplexStream,
        engine: E,
        pool: Arc<IngressPool>,
        timeout: std::time::Duration,
        wait: std::time::Duration,
    ) -> tokio::task::JoinHandle<std::io::Result<Closed>> {
        tokio::spawn(handle_connection_with_ingress(
            server,
            engine,
            ConnectionLimits::default(),
            AuthMode::AllowAll,
            (DEFAULT_HANDSHAKE_TIMEOUT, timeout),
            watch::channel(Drain::No).1,
            Shared {
                ingress_wait: wait,
                ..Shared::new(pool)
            },
        ))
    }

    const WAIT: std::time::Duration = std::time::Duration::from_secs(20);
    /// A BEGIN with `items` list items: about 10 decoded bytes or more for each.
    async fn send_batch<S: AsyncWrite + Unpin>(client: &mut S, items: usize) {
        let list = PackValue::List(vec![PackValue::Null; items]);
        let fields = vec![PackValue::Map(vec![("batch".into(), list)])];
        send_request(client, 0x11, fields).await;
    }

    /// Batches wait for input memory and then run exactly once; small messages never wait.
    #[tokio::test]
    async fn batches_wait_their_turn_while_small_messages_pass_a_full_pool() {
        let pool = IngressPool::new(4 << 20).exempting(64);
        let limit = (4 << 20) - 64 * (16 << 10);
        let mut holder = pool.lease();
        holder.grow((16 << 10) + limit).unwrap();
        assert_eq!(pool.reserved(), limit);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut batches = vec![];
        for _ in 0..3 {
            let (server, mut client) = tokio::io::duplex(1 << 20);
            let probe = BeginProbe(calls.clone());
            let task = waiting_connection(server, probe, pool.clone(), WAIT, WAIT);
            login(&mut client).await;
            send_batch(&mut client, 20_000).await;
            batches.push((client, task));
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        // BEGIN and ROLLBACK of another connection pass, with no byte of the pool free.
        let (server, mut client) = tokio::io::duplex(2048);
        let small =
            waiting_connection(server, BeginProbe(Arc::default()), pool.clone(), WAIT, WAIT);
        login(&mut client).await;
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        send_request(&mut client, 0x13, vec![]).await;
        read_success(&mut client).await;
        drop(client);
        small.await.unwrap().unwrap();
        // One whose client leaves never runs, and gives its place back.
        let (client, task) = batches.remove(0);
        drop(client);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), task)
                .await
                .is_ok()
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        drop(holder);
        for (mut client, task) in batches {
            read_success(&mut client).await;
            drop(client);
            task.await.unwrap().unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        reserved_equals(&pool, 0).await;
    }

    /// Batches that fit alone and not together hold each other's memory: the youngest gives way
    /// at once and the others finish.
    #[tokio::test]
    async fn batches_that_fill_the_pool_together_do_not_lock_each_other() {
        let pool = IngressPool::new(2 << 20).exempting(64);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut clients = vec![];
        for _ in 0..6 {
            let (server, mut client) = tokio::io::duplex(2 << 20);
            let probe = BeginProbe(calls.clone());
            let wait = std::time::Duration::from_secs(60);
            let task = waiting_connection(server, probe, pool.clone(), wait, wait);
            login(&mut client).await;
            clients.push((client, task));
        }
        let started = std::time::Instant::now();
        for (client, _) in &mut clients {
            // The first half of a message of 400 KB; none is complete yet.
            let chunk = [&60_000u16.to_be_bytes()[..], &[0xC0; 60_000]].concat();
            for _ in 0..4 {
                client.write_all(&chunk).await.unwrap();
            }
        }
        for (client, _) in &mut clients {
            let chunk = [&60_000u16.to_be_bytes()[..], &[0xC0; 60_000]].concat();
            for _ in 0..3 {
                client.write_all(&chunk).await.unwrap();
            }
            client.write_all(&[0, 0]).await.unwrap();
        }
        let mut refused = 0;
        for (mut client, task) in clients {
            // Not a valid request: read whole, it ends the session; without memory it is refused.
            let (code, _) = read_failure(&mut client).await;
            refused += usize::from(code == crate::session::MEMORY_REFUSED);
            drop(client);
            let _ = task.await.unwrap();
        }
        assert!(refused < 6, "somebody must get through");
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn a_message_larger_than_the_pool_is_refused_without_waiting() {
        for items in [40_000, 400_000] {
            let pool = IngressPool::new(1 << 20).exempting(64);
            let (server, mut client) = tokio::io::duplex(4 << 20);
            let probe = BeginProbe(Arc::default());
            let task = waiting_connection(server, probe, pool.clone(), WAIT, WAIT);
            login(&mut client).await;
            let started = std::time::Instant::now();
            send_batch(&mut client, items).await;
            let (code, message) = read_failure(&mut client).await;
            // Drivers do not retry this code: another try ends the same.
            assert_eq!(code, MEMORY_LIMIT);
            assert!(message.contains("reason=ingress"), "{message}");
            assert!(message.contains("available_bytes=532480 "), "{message}");
            assert!(started.elapsed() < WAIT / 4);
            send_request(&mut client, 0x0F, vec![]).await;
            read_success(&mut client).await;
            drop(client);
            task.await.unwrap().unwrap();
            reserved_equals(&pool, 0).await;
        }
    }

    struct WaitsForClient(Arc<std::sync::atomic::AtomicBool>);
    impl QueryEngine for WaitsForClient {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            let started = std::time::Instant::now();
            while !self.0.load(Ordering::Acquire) {
                assert!(started.elapsed() < WAIT, "RESET must end the wait");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(ingress_refusal(&IngressPool::new(1).lease(), 1, 0))
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            unreachable!()
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
        fn client_gone(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
            Some(Arc::clone(&self.0))
        }
    }

    #[tokio::test]
    async fn reset_ends_a_wait_at_once_and_the_session_goes_on() {
        let gone = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (server, mut client) = tokio::io::duplex(2048);
        let engine = WaitsForClient(Arc::clone(&gone));
        let task = pooled_connection(server, engine, IngressPool::new(4096), WAIT);
        login(&mut client).await;
        for _ in 0..2 {
            send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            send_request(&mut client, 0x0F, vec![]).await;
            read_ignored(&mut client).await;
            read_success(&mut client).await;
            assert!(!gone.load(Ordering::Acquire));
        }
        drop(client);
        task.await.unwrap().unwrap();
    }

    async fn read_ignored<S: AsyncRead + Unpin>(client: &mut S) {
        let message = read_message(client).await;
        assert!(
            matches!(message, PackValue::Struct { tag: 0x7E, .. }),
            "{message:?}"
        );
    }

    fn message(tag: u8, fields: Vec<PackValue>) -> Vec<u8> {
        let mut payload = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut payload);
        encode_message(&payload)
    }
    fn run_message() -> Vec<u8> {
        let none = || PackValue::Map(vec![]);
        message(0x10, vec![PackValue::String("Q".into()), none(), none()])
    }

    /// RUN works until its client is gone; COMMIT waits for `release` and always succeeds.
    #[derive(Default)]
    struct Busy {
        gone: Arc<std::sync::atomic::AtomicBool>,
        release: Arc<std::sync::atomic::AtomicBool>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }
    impl Busy {
        fn wait(flag: &std::sync::atomic::AtomicBool) {
            let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
            while !flag.load(Ordering::Acquire) && std::time::Instant::now() < end {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }
    impl QueryEngine for Busy {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            self.events.lock().unwrap().push("begin");
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            self.events.lock().unwrap().push("run");
            Self::wait(&self.gone);
            Err(EngineError {
                code: "Neo.ClientError.Statement.ExecutionTimedOut".into(),
                message: "stopped".into(),
            })
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            self.events.lock().unwrap().push("commit");
            Self::wait(&self.release);
            Ok(Some("bookmark".into()))
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            self.events.lock().unwrap().push("abort");
            Ok(())
        }
        fn client_gone(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
            Some(Arc::clone(&self.gone))
        }
    }

    async fn until(events: &Mutex<Vec<&'static str>>, event: &str) {
        while !events.lock().unwrap().contains(&event) {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// The empty chunks until the next message, which stays unread but for its first chunk header.
    async fn noops<S: AsyncRead + Unpin>(client: &mut S) -> usize {
        let mut count = 0;
        loop {
            let mut size = [0; 2];
            client.read_exact(&mut size).await.unwrap();
            if size != NOOP {
                let mut chunk = vec![0; usize::from(u16::from_be_bytes(size)) + 2];
                client.read_exact(&mut chunk).await.unwrap();
                assert_eq!(chunk[..2], [0xB1, 0x70], "a whole SUCCESS follows");
                assert_eq!(chunk[chunk.len() - 2..], NOOP);
                return count;
            }
            count += 1;
        }
    }

    #[tokio::test]
    async fn a_client_that_waits_gets_signs_of_life_and_an_idle_one_none() {
        // Every version offered allows them.
        assert!(crate::handshake::SUPPORTED.iter().all(|v| *v >= (4, 1)));
        let engine = Busy::default();
        let release = Arc::clone(&engine.release);
        let pool = IngressPool::new(4 << 20).exempting(64);
        let (server, mut client) = tokio::io::duplex(1 << 20);
        let task = tokio::spawn(handle_connection_with_ingress(
            server,
            engine,
            ConnectionLimits {
                keep_alive: std::time::Duration::from_millis(60),
                ..ConnectionLimits::default()
            },
            AuthMode::AllowAll,
            (DEFAULT_HANDSHAKE_TIMEOUT, WAIT),
            watch::channel(Drain::No).1,
            Shared {
                ingress_wait: WAIT,
                ..Shared::new(pool.clone())
            },
        ));
        login(&mut client).await;
        let quiet = std::time::Duration::from_millis(300);
        let idle = tokio::time::timeout(quiet, client.read_u8()).await;
        assert!(idle.is_err(), "nothing for an idle client: {idle:?}");
        // Its request waits for memory.
        let mut holder = pool.lease();
        let limit = (4 << 20) - 64 * (16 << 10);
        holder.grow((16 << 10) + limit).unwrap();
        send_batch(&mut client, 20_000).await;
        tokio::time::sleep(quiet).await;
        drop(holder);
        let count = noops(&mut client).await;
        assert!((2..=8).contains(&count), "{count}");
        // It runs.
        send_request(&mut client, 0x12, vec![]).await;
        tokio::time::sleep(quiet).await;
        release.store(true, Ordering::Release);
        let count = noops(&mut client).await;
        assert!((2..=8).contains(&count), "{count}");
        drop(client);
        task.await.unwrap().unwrap();
    }

    /// Takes one byte of what is written and then nothing until `open`.
    struct Narrow {
        taken: Vec<u8>,
        open: Arc<std::sync::atomic::AtomicBool>,
    }
    impl AsyncWrite for Narrow {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if !self.taken.is_empty() && !self.open.load(Ordering::Acquire) {
                return std::task::Poll::Pending;
            }
            self.taken.push(bytes[0]);
            std::task::Poll::Ready(Ok(1))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn half_a_noop_is_completed_before_the_answer() {
        let open = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut output = Narrow {
            taken: vec![],
            open: Arc::clone(&open),
        };
        let work = async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            open.store(true, Ordering::Release);
            7
        };
        let every = std::time::Duration::from_millis(20);
        let done = keeping_alive(&mut output, (every, every), WAIT, work).await;
        assert_eq!(done.unwrap(), 7);
        assert_eq!(output.taken, NOOP);
    }

    #[tokio::test]
    async fn reset_interrupts_a_running_query_and_skips_what_was_queued_before_it() {
        let engine = Busy::default();
        let (events, gone) = (Arc::clone(&engine.events), Arc::clone(&engine.gone));
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(server, engine, IngressPool::new(4096), WAIT);
        login(&mut client).await;
        client.write_all(&run_message()).await.unwrap();
        until(&events, "run").await;
        let started = std::time::Instant::now();
        // Queued behind the running one, in pieces; none of it may reach the engine.
        let queued = [message(0x3F, vec![PackValue::Map(vec![])]), run_message()].concat();
        let reset = message(0x0F, vec![]);
        for bytes in [&queued[..], &reset[..3], &reset[3..]] {
            client.write_all(bytes).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        for _ in 0..3 {
            read_ignored(&mut client).await;
        }
        read_success(&mut client).await;
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(*events.lock().unwrap(), ["begin", "run", "abort"]);
        assert!(
            !gone.load(Ordering::Acquire),
            "the next request starts clean"
        );
        client
            .write_all(&message(0x11, vec![PackValue::Map(vec![])]))
            .await
            .unwrap();
        read_success(&mut client).await;
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn goodbye_and_a_closed_socket_interrupt_a_running_query_and_release_it() {
        for goodbye in [true, false] {
            let engine = Busy::default();
            let events = Arc::clone(&engine.events);
            let (server, mut client) = tokio::io::duplex(2048);
            let task = pooled_connection(server, engine, IngressPool::new(4096), WAIT);
            login(&mut client).await;
            client.write_all(&run_message()).await.unwrap();
            until(&events, "run").await;
            let started = std::time::Instant::now();
            if goodbye {
                client.write_all(&message(0x02, vec![])).await.unwrap();
            } else {
                drop(client);
            }
            task.await.unwrap().unwrap();
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            assert_eq!(*events.lock().unwrap(), ["begin", "run", "abort"]);
        }
    }

    #[tokio::test]
    async fn a_commit_that_began_ends_and_is_told_whatever_came_behind_it() {
        let engine = Busy::default();
        let (events, release) = (Arc::clone(&engine.events), Arc::clone(&engine.release));
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(server, engine, IngressPool::new(4096), WAIT);
        login(&mut client).await;
        client
            .write_all(&message(0x11, vec![PackValue::Map(vec![])]))
            .await
            .unwrap();
        read_success(&mut client).await;
        client.write_all(&message(0x12, vec![])).await.unwrap();
        until(&events, "commit").await;
        client.write_all(&message(0x0F, vec![])).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        release.store(true, Ordering::Release);
        assert!(matches!(read_message(&mut client).await,
            PackValue::Struct { tag: 0x70, fields } if fields[0].get("bookmark").is_some()));
        read_success(&mut client).await;
        assert_eq!(*events.lock().unwrap(), ["begin", "commit"]);
        // A RESET read together with the COMMIT does not undo it either.
        let mut both = message(0x11, vec![PackValue::Map(vec![])]);
        client.write_all(&both).await.unwrap();
        read_success(&mut client).await;
        both = message(0x12, vec![]);
        both.extend(message(0x0F, vec![]));
        client.write_all(&both).await.unwrap();
        assert!(matches!(read_message(&mut client).await,
            PackValue::Struct { tag: 0x70, fields } if fields[0].get("bookmark").is_some()));
        read_success(&mut client).await;
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn reset_drops_the_records_that_were_not_sent() {
        let (produced, commits) = <(Arc<std::sync::atomic::AtomicUsize>, Arc<_>)>::default();
        let (server, mut client) = tokio::io::duplex(4096);
        let engine = DeferredOutputEngine {
            remaining: 0,
            produced,
            commits: Arc::clone(&commits),
        };
        let task = pooled_connection(server, engine, IngressPool::new(4096), WAIT);
        login(&mut client).await;
        client.write_all(&run_message()).await.unwrap();
        read_success(&mut client).await;
        client
            .write_all(&message(0x3F, vec![PackValue::Map(vec![])]))
            .await
            .unwrap();
        read_message(&mut client).await;
        client.write_all(&message(0x0F, vec![])).await.unwrap();
        // What the small socket and the message being written held, not the other 2,500.
        let mut records = 0;
        while matches!(
            read_message(&mut client).await,
            PackValue::Struct { tag: 0x71, .. }
        ) {
            records += 1;
        }
        assert!(records < 10, "{records}");
        read_success(&mut client).await;
        assert_eq!(commits.load(Ordering::SeqCst), 0);
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_client_that_pipelines_without_end_is_held_back_while_a_query_runs() {
        let engine = Busy::default();
        let (events, gone) = (Arc::clone(&engine.events), Arc::clone(&engine.gone));
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(server, engine, IngressPool::new(1 << 20), WAIT);
        login(&mut client).await;
        client.write_all(&run_message()).await.unwrap();
        until(&events, "run").await;
        let mut sent = 0;
        let flood = async {
            loop {
                client.write_all(&[0u8; 1024]).await.unwrap();
                sent += 1024;
            }
        };
        let stuck = tokio::time::timeout(std::time::Duration::from_millis(500), flood).await;
        assert!(stuck.is_err());
        assert!(sent <= 3 * READ_AHEAD_BYTES, "{sent}");
        gone.store(true, Ordering::Release);
        task.abort();
    }

    struct EncodingOutputLease(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for EncodingOutputLease {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct DeferredOutputEngine {
        remaining: usize,
        produced: Arc<std::sync::atomic::AtomicUsize>,
        commits: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl QueryEngine for DeferredOutputEngine {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            self.remaining = 2501;
            Ok(crate::session::QueryResult {
                fields: vec!["x".into()],
                rows: vec![],
                memory: None,
                summary: vec![],
            })
        }
        fn deferred_rows(&self) -> usize {
            self.remaining
        }
        fn pull(&mut self, n: usize, discard: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
            assert!(n <= 1000);
            let count = n.min(self.remaining);
            let first = 2501 - self.remaining;
            self.remaining -= count;
            self.produced
                .fetch_add(count, std::sync::atomic::Ordering::SeqCst);
            Ok(if discard {
                vec![]
            } else {
                (first..first + count)
                    .map(|i| {
                        vec![
                            PackValue::Int(i as i64),
                            PackValue::String("x".repeat(2048)),
                        ]
                    })
                    .collect()
            })
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            self.remaining = 0;
            Ok(())
        }
    }

    struct LeasedDeferredOutput {
        inner: DeferredOutputEngine,
        occupied: Arc<std::sync::atomic::AtomicUsize>,
        memory: Option<crate::session::OutputMemory>,
    }
    impl QueryEngine for LeasedDeferredOutput {
        fn begin(&mut self, db: Option<&str>) -> Result<(), EngineError> {
            self.inner.begin(db)
        }
        fn run(
            &mut self,
            db: Option<&str>,
            query: &str,
            params: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            self.inner.run(db, query, params)
        }
        fn deferred_rows(&self) -> usize {
            self.inner.deferred_rows()
        }
        fn pull(&mut self, n: usize, discard: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
            let rows = self.inner.pull(n, discard)?;
            if !rows.is_empty() {
                self.occupied
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.memory = Some(crate::session::OutputMemory::new(OutputReservation(
                    self.occupied.clone(),
                )));
            }
            Ok(rows)
        }
        fn take_pull_memory(&mut self) -> Option<crate::session::OutputMemory> {
            self.memory.take()
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            self.inner.commit()
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            self.memory.take();
            self.inner.abort()
        }
    }

    #[tokio::test]
    async fn deferred_page_lease_survives_blocked_socket_and_releases_on_termination() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for finish in ["disconnect", "timeout", "cancel"] {
            let occupied = Arc::new(AtomicUsize::new(0));
            let (server, mut client) = tokio::io::duplex(128);
            let task = tokio::spawn(handle_connection_with_connection_timeouts(
                server,
                LeasedDeferredOutput {
                    inner: DeferredOutputEngine {
                        remaining: 0,
                        produced: Arc::new(AtomicUsize::new(0)),
                        commits: Arc::new(AtomicUsize::new(0)),
                    },
                    occupied: occupied.clone(),
                    memory: None,
                },
                ConnectionLimits {
                    io_timeout: std::time::Duration::from_millis(100),
                    ..ConnectionLimits::default()
                },
                AuthMode::AllowAll,
                DEFAULT_HANDSHAKE_TIMEOUT,
                DEFAULT_AUTHENTICATION_TIMEOUT,
                watch::channel(Drain::No).1,
            ));
            login(&mut client).await;
            send_request(
                &mut client,
                0x10,
                vec![
                    PackValue::String("query".into()),
                    PackValue::Map(vec![]),
                    PackValue::Map(vec![]),
                ],
            )
            .await;
            read_success(&mut client).await;
            send_request(
                &mut client,
                0x3f,
                vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
            )
            .await;
            client.read_u16().await.unwrap();
            assert_eq!(
                occupied.load(Ordering::SeqCst),
                1,
                "page lease lost before blocked write"
            );
            match finish {
                "disconnect" => {
                    drop(client);
                    let _ = task.await.unwrap();
                }
                "timeout" => {
                    assert_eq!(
                        task.await.unwrap().unwrap_err().kind(),
                        std::io::ErrorKind::TimedOut
                    );
                }
                "cancel" => {
                    task.abort();
                    let _ = task.await;
                }
                _ => unreachable!(),
            }
            assert_eq!(
                occupied.load(Ordering::SeqCst),
                0,
                "page retained after {finish}"
            );
        }
    }

    #[tokio::test]
    async fn unlimited_and_large_pull_write_pages_before_producing_more() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for n in [-1, 2500] {
            let produced = Arc::new(AtomicUsize::new(0));
            let commits = Arc::new(AtomicUsize::new(0));
            let (server, mut client) = tokio::io::duplex(4096);
            let task = pooled_connection(
                server,
                DeferredOutputEngine {
                    remaining: 0,
                    produced: produced.clone(),
                    commits: commits.clone(),
                },
                IngressPool::new(4096),
                std::time::Duration::from_secs(10),
            );
            login(&mut client).await;
            send_request(
                &mut client,
                0x10,
                vec![
                    PackValue::String("RETURN x".into()),
                    PackValue::Map(vec![]),
                    PackValue::Map(vec![]),
                ],
            )
            .await;
            read_success(&mut client).await;
            send_request(
                &mut client,
                0x3f,
                vec![PackValue::Map(vec![("n".into(), PackValue::Int(n))])],
            )
            .await;
            let first = read_message(&mut client).await;
            assert!(matches!(first, PackValue::Struct { tag: 0x71, .. }));
            // The unread page fills the tiny socket, so the next page must not
            // have been produced and no implicit transaction committed yet.
            assert_eq!(produced.load(Ordering::SeqCst), 1000);
            assert_eq!(commits.load(Ordering::SeqCst), 0);
            let count = if n == -1 { 2501 } else { n as usize };
            for index in 1..count {
                let value = read_message(&mut client).await;
                assert!(matches!(value, PackValue::Struct { tag: 0x71, fields }
                    if matches!(&fields[0], PackValue::List(row) if row[0] == PackValue::Int(index as i64))));
            }
            let summary = read_message(&mut client).await;
            assert!(matches!(summary, PackValue::Struct { tag: 0x70, .. }));
            if n == -1 {
                assert_eq!(commits.load(Ordering::SeqCst), 1);
            } else {
                assert_eq!(commits.load(Ordering::SeqCst), 0);
                assert!(matches!(summary, PackValue::Struct { fields, .. }
                    if fields[0].get("has_more") == Some(&PackValue::Bool(true))));
                send_request(
                    &mut client,
                    0x3f,
                    vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
                )
                .await;
                assert!(matches!(
                    read_message(&mut client).await,
                    PackValue::Struct { tag: 0x71, .. }
                ));
                read_success(&mut client).await;
                assert_eq!(commits.load(Ordering::SeqCst), 1);
            }
            send_request(&mut client, 0x02, vec![]).await;
            task.await.unwrap().unwrap();
        }
    }

    struct InvalidOutputEngine {
        commits: Arc<std::sync::atomic::AtomicUsize>,
        output_released: Arc<std::sync::atomic::AtomicBool>,
    }
    impl QueryEngine for InvalidOutputEngine {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            Ok(crate::session::QueryResult {
                fields: vec!["invalid_output".into()],
                rows: vec![vec![PackValue::Struct {
                    tag: 0x71,
                    fields: vec![PackValue::Null; 16],
                }]],
                memory: Some(crate::session::OutputMemory::new(EncodingOutputLease(
                    self.output_released.clone(),
                ))),
                summary: vec![],
            })
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn encoding_failure_after_commit_closes_without_false_failure_and_releases_output() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let commits = Arc::new(AtomicUsize::new(0));
        let output_released = Arc::new(AtomicBool::new(false));
        let engine = InvalidOutputEngine {
            commits: commits.clone(),
            output_released: output_released.clone(),
        };
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(
            server,
            engine,
            IngressPool::new(4096),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("WRITE AND RETURN".into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        read_success(&mut client).await;
        assert!(!output_released.load(Ordering::SeqCst));
        send_request(
            &mut client,
            0x3f,
            vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
        )
        .await;
        let mut bytes = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            client.read_to_end(&mut bytes),
        )
        .await
        .expect("encoding error closes connection")
        .unwrap();
        assert!(
            bytes.is_empty(),
            "must not emit partial RECORD or a retry-safe FAILURE after commit"
        );
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(
            commits.load(Ordering::SeqCst),
            1,
            "engine committed before output encoding"
        );
        assert!(
            output_released.load(Ordering::SeqCst),
            "failed output releases retained accounting"
        );
    }

    async fn reserved_equals(pool: &IngressPool, expected: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while pool.reserved() != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("input reservation converges");
    }

    #[tokio::test]
    async fn shared_ingress_rejects_concurrent_pre_auth_messages_then_recovers() {
        let pool = IngressPool::new(512);
        let (a, mut ac) = tokio::io::duplex(2048);
        let at = pooled_connection(
            a,
            StubEngine,
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        handshake(&mut ac).await;
        ac.write_all(&encode_message(&vec![0; 500])[..502])
            .await
            .unwrap();
        reserved_equals(&pool, 500).await;
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (b, mut bc) = tokio::io::duplex(2048);
        let bt = pooled_connection(
            b,
            BeginProbe(calls.clone()),
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        handshake(&mut bc).await;
        bc.write_all(&encode_message(&[0; 64])).await.unwrap();
        let mut failure = Vec::new();
        bc.read_to_end(&mut failure).await.unwrap();
        assert_eq!(decode_failure(&failure).0, crate::session::MEMORY_REFUSED);
        bt.await.unwrap().unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 500);
        drop(ac);
        at.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
        let (c, mut cc) = tokio::io::duplex(2048);
        let ct = pooled_connection(
            c,
            BeginProbe(calls.clone()),
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        login(&mut cc).await;
        send_request(&mut cc, 0x11, vec![PackValue::Map(vec![])]).await;
        read_success(&mut cc).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(cc);
        ct.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn process_headroom_refuses_input_and_reset_survives_zero_headroom() {
        for shared in [false, true] {
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                let available = Arc::new(std::sync::atomic::AtomicUsize::new(4096));
                let observed = Arc::clone(&available);
                let ledger = brainwire_core::admission::MemoryAdmission::new(Arc::new(move || {
                    observed.load(std::sync::atomic::Ordering::Acquire)
                }));
                let pool = if shared {
                    IngressPool::with_ledger(4096, Arc::clone(&ledger))
                } else {
                    let available = Arc::clone(&available);
                    IngressPool::with_process_headroom(
                        4096,
                        Some(Arc::new(move || {
                            available.load(std::sync::atomic::Ordering::Acquire)
                        })),
                    )
                };
                let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let (server, mut client) = tokio::io::duplex(4096);
                let task = pooled_connection(
                    server,
                    BeginProbe(calls.clone()),
                    pool.clone(),
                    std::time::Duration::from_secs(5),
                );
                login(&mut client).await;
                available.store(0, std::sync::atomic::Ordering::Release);
                send_request(
                    &mut client,
                    0x10,
                    vec![
                        PackValue::String("RETURN 1".into()),
                        PackValue::Map(vec![]),
                        PackValue::Map(vec![]),
                    ],
                )
                .await;
                assert_eq!(
                    read_failure(&mut client).await.0,
                    crate::session::MEMORY_REFUSED
                );
                reserved_equals(&pool, 0).await;
                send_request(&mut client, 0x0F, vec![]).await;
                read_success(&mut client).await;
                assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
                // The recovery allowance cannot execute an arbitrary small RUN.
                send_request(
                    &mut client,
                    0x10,
                    vec![
                        PackValue::String("RETURN 2".into()),
                        PackValue::Map(vec![]),
                        PackValue::Map(vec![]),
                    ],
                )
                .await;
                assert_eq!(
                    read_failure(&mut client).await.0,
                    crate::session::MEMORY_REFUSED
                );
                assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
                send_request(&mut client, 0x0F, vec![]).await;
                read_success(&mut client).await;
                available.store(4096, std::sync::atomic::Ordering::Release);
                send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
                read_success(&mut client).await;
                assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
                drop(client);
                task.await.unwrap().unwrap();
                reserved_equals(&pool, 0).await;
                assert_eq!(ledger.reserved(), 0);
            })
            .await
            .expect("pressure refusal and RESET recovery complete");
        }
    }

    #[tokio::test]
    async fn process_headroom_covers_decoding_and_closes_unauthed_input() {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let available = Arc::new(std::sync::atomic::AtomicUsize::new(4096));
            let observed = Arc::clone(&available);
            let pool = IngressPool::with_process_headroom(
                4096,
                Some(Arc::new(move || {
                    observed.load(std::sync::atomic::Ordering::Acquire)
                })),
            );
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (server, mut client) = tokio::io::duplex(4096);
            let task = pooled_connection(
                server,
                BeginProbe(calls.clone()),
                pool.clone(),
                std::time::Duration::from_secs(5),
            );
            login(&mut client).await;
            available.store(512, std::sync::atomic::Ordering::Release);
            send_request(
                &mut client,
                0x10,
                vec![
                    PackValue::String("RETURN $x".into()),
                    PackValue::Map(vec![(
                        "x".into(),
                        PackValue::List(vec![PackValue::Null; 32]),
                    )]),
                    PackValue::Map(vec![]),
                ],
            )
            .await;
            assert_eq!(
                read_failure(&mut client).await.0,
                crate::session::MEMORY_REFUSED
            );
            reserved_equals(&pool, 0).await;
            available.store(0, std::sync::atomic::Ordering::Release);
            send_request(&mut client, 0x13, vec![]).await;
            assert!(matches!(
                read_message(&mut client).await,
                PackValue::Struct { tag: 0x7E, .. }
            ));
            // ROLLBACK has zero fields but does not leave FAILED; RESET does.
            send_request(&mut client, 0x0F, vec![]).await;
            // The first recovery message consumed the bounded allowance; a new
            // refusal permits the following RESET without opening the engine.
            assert!(matches!(
                read_message(&mut client).await,
                PackValue::Struct { tag: 0x7E, .. }
            ));
            send_request(&mut client, 0x0F, vec![]).await;
            read_success(&mut client).await;
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            drop(client);
            task.await.unwrap().unwrap();
            reserved_equals(&pool, 0).await;

            let (server, mut client) = tokio::io::duplex(1024);
            let task = pooled_connection(
                server,
                BeginProbe(calls.clone()),
                pool.clone(),
                std::time::Duration::from_secs(5),
            );
            handshake(&mut client).await;
            send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await;
            let mut failure = Vec::new();
            client.read_to_end(&mut failure).await.unwrap();
            assert_eq!(decode_failure(&failure).0, crate::session::MEMORY_REFUSED);
            task.await.unwrap().unwrap();
            reserved_equals(&pool, 0).await;
        })
        .await
        .expect("decode refusal, bounded control messages and pre-auth close complete");
    }

    #[tokio::test]
    async fn process_headroom_refusal_aborts_an_open_transaction() {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let available = Arc::new(std::sync::atomic::AtomicUsize::new(4096));
            let observed = Arc::clone(&available);
            let pool = IngressPool::with_process_headroom(
                4096,
                Some(Arc::new(move || {
                    observed.load(std::sync::atomic::Ordering::Acquire)
                })),
            );
            let aborted = Arc::new(tokio::sync::Notify::new());
            let (server, mut client) = tokio::io::duplex(4096);
            let task = pooled_connection(
                server,
                CleanupEngine(aborted.clone()),
                pool.clone(),
                std::time::Duration::from_secs(5),
            );
            login(&mut client).await;
            send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
            available.store(0, std::sync::atomic::Ordering::Release);
            send_request(
                &mut client,
                0x10,
                vec![
                    PackValue::String("WRITE".into()),
                    PackValue::Map(vec![]),
                    PackValue::Map(vec![]),
                ],
            )
            .await;
            let (code, hint) = read_failure(&mut client).await;
            assert_eq!(code, crate::session::MEMORY_REFUSED);
            assert!(hint.contains("rolled_back=true"));
            aborted.notified().await;
            reserved_equals(&pool, 0).await;
            send_request(&mut client, 0x0F, vec![]).await;
            read_success(&mut client).await;
            drop(client);
            task.await.unwrap().unwrap();
            reserved_equals(&pool, 0).await;
        })
        .await
        .expect("input refusal aborts transaction before reply and RESET recovers");
    }

    #[tokio::test]
    async fn decoded_ingress_expansion_is_rejected_before_engine_and_released() {
        let pool = IngressPool::new(512);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(
            server,
            BeginProbe(calls.clone()),
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("RETURN $x".into()),
                PackValue::Map(vec![(
                    "x".into(),
                    PackValue::List(vec![PackValue::Null; 32]),
                )]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        // A logged-on session survives the refusal: FAILURE with the size hint,
        // IGNORED for the pipelined PULL, then RESET recovers and work continues.
        send_request(&mut client, 0x3F, vec![PackValue::Map(vec![])]).await;
        let (code, message) = read_failure(&mut client).await;
        assert_eq!(code, MEMORY_LIMIT);
        assert!(
            message.contains("reason=ingress") && message.contains("rolled_back=true"),
            "{message}"
        );
        assert!(matches!(
            read_message(&mut client).await,
            PackValue::Struct { tag: 0x7E, .. }
        ));
        reserved_equals(&pool, 0).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        send_request(&mut client, 0x0F, vec![]).await;
        read_success(&mut client).await;
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(client);
        task.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn reset_recovers_decode_refusal_while_another_connection_fills_ingress() {
        let pool = IngressPool::new(512);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(
            server,
            BeginProbe(calls.clone()),
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("RETURN $x".into()),
                PackValue::Map(vec![(
                    "x".into(),
                    PackValue::List(vec![PackValue::Null; 32]),
                )]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        let (code, _) = read_failure(&mut client).await;
        assert_eq!(code, MEMORY_LIMIT);
        reserved_equals(&pool, 0).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        // Model another connection taking all of the credit just released by decode.
        let mut other = pool.lease();
        other.grow(512).unwrap();
        send_request(&mut client, 0x0F, vec![]).await;
        read_success(&mut client).await;
        assert_eq!(pool.reserved(), 512);
        drop(other);
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(client);
        task.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn a_refused_chunked_message_is_skipped_and_reset_passes_a_full_pool() {
        let pool = IngressPool::new(512);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(4096);
        let task = pooled_connection(
            server,
            BeginProbe(calls.clone()),
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        let mut holder = pool.lease();
        holder.grow(500).unwrap();
        // Two data chunks: the first is refused, the second must be skipped unread.
        let mut frame = vec![0, 64];
        frame.extend_from_slice(&[0xC0; 64]);
        frame.extend_from_slice(&[0, 64]);
        frame.extend_from_slice(&[0xC0; 64]);
        frame.extend_from_slice(&[0, 0]);
        client.write_all(&frame).await.unwrap();
        let (code, message) = read_failure(&mut client).await;
        assert_eq!(code, crate::session::MEMORY_REFUSED);
        assert!(
            message.contains("requested_bytes=64 available_bytes=12"),
            "{message}"
        );
        // The pool is still full; the recovery RESET is admitted anyway.
        send_request(&mut client, 0x0F, vec![]).await;
        read_success(&mut client).await;
        drop(holder);
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(client);
        task.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
    }

    async fn read_message<S: AsyncRead + Unpin>(client: &mut S) -> PackValue {
        let mut body = Vec::new();
        loop {
            let n = client.read_u16().await.unwrap() as usize;
            if n == 0 {
                break;
            }
            let start = body.len();
            body.resize(start + n, 0);
            client.read_exact(&mut body[start..]).await.unwrap();
        }
        unpack(&mut body.as_slice()).unwrap()
    }

    async fn read_failure<S: AsyncRead + Unpin>(client: &mut S) -> (String, String) {
        match read_message(client).await {
            PackValue::Struct { tag: 0x7F, fields } => {
                let text = |key: &str| match fields[0].get(key) {
                    Some(PackValue::String(s)) => s.clone(),
                    other => panic!("expected a string {key}, got {other:?}"),
                };
                (text("code"), text("message"))
            }
            other => panic!("expected FAILURE, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn partial_ingress_lease_releases_on_auth_timeout() {
        let pool = IngressPool::new(512);
        let (server, mut client) = tokio::io::duplex(1024);
        let task = pooled_connection(
            server,
            StubEngine,
            pool.clone(),
            std::time::Duration::from_millis(80),
        );
        handshake(&mut client).await;
        client.write_all(&[0, 3, 1, 2, 3]).await.unwrap();
        reserved_equals(&pool, 3).await;
        assert_eq!(
            task.await.unwrap().unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn listener_shares_one_ingress_pool_before_authentication() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(serve_with_connection_limits(
            listener,
            || StubEngine,
            ConnectionLimits {
                // Half is exempt (512 bytes for each of 64 connections), half is shared.
                ingress_memory_bytes: 64 << 10,
                ..ConnectionLimits::default()
            },
            AuthMode::Required(Arc::new(protected_test_policy())),
        ));
        let mut a = TcpStream::connect(address).await.unwrap();
        handshake(&mut a).await;
        a.write_all(&encode_message(&[0; 30_000])[..30_002])
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let mut b = TcpStream::connect(address).await.unwrap();
                handshake(&mut b).await;
                b.write_all(&encode_message(&[0; 8_000])).await.unwrap();
                let mut failure = Vec::new();
                b.read_to_end(&mut failure).await.unwrap();
                let code = decode_failure(&failure).0;
                if code == crate::session::MEMORY_REFUSED {
                    break;
                }
                // The first connection may not have been scheduled yet.
                assert_eq!(code, "Neo.ClientError.Request.Invalid");
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("listener shares admission across accepted connections");
        drop(a);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn listener_process_headroom_provider_is_shared_and_recovers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let available = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = Arc::clone(&available);
        let task = tokio::spawn(serve_until_with_ingress_headroom(
            listener,
            || StubEngine,
            ConnectionLimits::default(),
            AuthMode::AllowAll,
            std::future::pending(),
            std::time::Duration::ZERO,
            Some(Arc::new(move || {
                observed.load(std::sync::atomic::Ordering::Acquire)
            })),
        ));
        // A small login needs no headroom; a large message before it does, and says why not.
        login(&mut TcpStream::connect(address).await.unwrap()).await;
        let mut refused = TcpStream::connect(address).await.unwrap();
        handshake(&mut refused).await;
        let hello = PackValue::Map(vec![("x".into(), PackValue::String("x".repeat(20_000)))]);
        send_request(&mut refused, 0x01, vec![hello]).await;
        let mut failure = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            refused.read_to_end(&mut failure),
        )
        .await
        .unwrap()
        .unwrap();
        let (code, message) = decode_failure(&failure);
        assert_eq!(code, crate::session::MEMORY_REFUSED);
        assert!(message.contains("reason=ingress"), "{message}");
        available.store(4096, std::sync::atomic::Ordering::Release);
        let mut accepted = TcpStream::connect(address).await.unwrap();
        login(&mut accepted).await;
        drop(accepted);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn rejected_partial_input_is_released_before_slow_failure_write() {
        let pool = IngressPool::new(512);
        let (server, mut client) = tokio::io::duplex(32);
        let task = pooled_connection(
            server,
            StubEngine,
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        handshake(&mut client).await;
        client
            .write_all(&encode_message(&[0; 100])[..102])
            .await
            .unwrap();
        reserved_equals(&pool, 100).await;
        // A second chunk exceeds the shared cap; the client deliberately never reads FAILURE.
        let mut over = vec![0, 0];
        over[..2].copy_from_slice(&500u16.to_be_bytes());
        over.extend_from_slice(&[0; 500]);
        let sender = tokio::spawn(async move {
            let _ = client.write_all(&over).await;
            client
        });
        reserved_equals(&pool, 0).await;
        assert!(!task.is_finished(), "failure write should still be blocked");
        let client = sender.await.unwrap();
        drop(client);
        let _ = task.await.unwrap();
        reserved_equals(&pool, 0).await;
    }

    #[tokio::test]
    async fn malformed_input_releases_shared_reservation() {
        let pool = IngressPool::new(512);
        let (server, mut client) = tokio::io::duplex(1024);
        let task = pooled_connection(
            server,
            StubEngine,
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        handshake(&mut client).await;
        client.write_all(&encode_message(&[0xc4])).await.unwrap();
        let mut failure = Vec::new();
        client.read_to_end(&mut failure).await.unwrap();
        assert_eq!(
            decode_failure(&failure).0,
            "Neo.ClientError.Request.Invalid"
        );
        task.await.unwrap().unwrap();
        reserved_equals(&pool, 0).await;
    }

    struct BlockedIngressEngine {
        entered: Arc<tokio::sync::Notify>,
        release: std::sync::mpsc::Receiver<()>,
    }
    impl QueryEngine for BlockedIngressEngine {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            self.entered.notify_one();
            self.release
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn cancelled_socket_task_keeps_ingress_lease_in_running_worker() {
        let pool = IngressPool::new(4096);
        let entered = Arc::new(tokio::sync::Notify::new());
        let (release, receiver) = std::sync::mpsc::channel();
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(
            server,
            BlockedIngressEngine {
                entered: entered.clone(),
                release: receiver,
            },
            pool.clone(),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        assert!(pool.reserved() > 0);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(
            pool.reserved() > 0,
            "running worker still owns decoded request"
        );
        release.send(()).unwrap();
        reserved_equals(&pool, 0).await;
    }

    struct WaitingEngine {
        entered: Arc<tokio::sync::Notify>,
        gone: Arc<std::sync::atomic::AtomicBool>,
        left: std::sync::mpsc::Sender<bool>,
    }
    impl QueryEngine for WaitingEngine {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            self.entered.notify_one();
            let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while !self.gone.load(Ordering::Acquire) && std::time::Instant::now() < end {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let _ = self.left.send(self.gone.load(Ordering::Acquire));
            Ok(())
        }
        fn client_gone(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
            Some(Arc::clone(&self.gone))
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn an_engine_at_work_learns_that_its_client_left() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let (left, learned) = std::sync::mpsc::channel();
        let (server, mut client) = tokio::io::duplex(2048);
        let task = pooled_connection(
            server,
            WaitingEngine {
                entered: entered.clone(),
                gone: Arc::default(),
                left,
            },
            IngressPool::new(4096),
            std::time::Duration::from_secs(5),
        );
        login(&mut client).await;
        send_request(&mut client, 0x11, vec![PackValue::Map(vec![])]).await;
        entered.notified().await;
        drop(client);
        let _ = task.await.unwrap();
        assert!(learned.recv().unwrap());
    }

    // I2 (review finding, 2026-09-25): `is_resource_exhausted` decides
    // whether an `accept()` error is a finite-resource shortage (worth a
    // brief backoff so the accept loop does not spin) or a per-connection
    // problem (safe, and better, to retry at once).

    #[test]
    fn out_of_memory_is_resource_exhaustion_on_every_platform() {
        let err = std::io::Error::from(std::io::ErrorKind::OutOfMemory);
        assert!(is_resource_exhausted(&err));
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn emfile_and_enfile_are_resource_exhaustion() {
        assert!(is_resource_exhausted(&std::io::Error::from_raw_os_error(
            24
        ))); // EMFILE
        assert!(is_resource_exhausted(&std::io::Error::from_raw_os_error(
            23
        ))); // ENFILE
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn enobufs_is_resource_exhaustion_with_the_macos_errno() {
        assert!(is_resource_exhausted(&std::io::Error::from_raw_os_error(
            55
        )));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn enobufs_is_resource_exhaustion_with_the_linux_errno() {
        assert!(is_resource_exhausted(&std::io::Error::from_raw_os_error(
            105
        )));
    }

    #[test]
    fn a_connection_level_error_is_not_resource_exhaustion() {
        // ECONNABORTED: a peer reset before the handshake finished. Nothing
        // about the server's own resources is wrong, so the caller should
        // retry accept() immediately instead of sleeping.
        let err = std::io::Error::from(std::io::ErrorKind::ConnectionAborted);
        assert!(!is_resource_exhausted(&err));
    }

    async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(client: &mut S) {
        let mut hello = MAGIC.to_vec();
        hello.extend_from_slice(&[0, 0, 4, 5]); // propose exactly 5.4
        hello.extend_from_slice(&[0u8; 12]); // remaining proposal slots, unused
        client.write_all(&hello).await.unwrap();
        let mut handshake_response = [0u8; 4];
        client.read_exact(&mut handshake_response).await.unwrap();
        assert_eq!(handshake_response, [0, 0, 4, 5]);
    }

    fn authentication_connection<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        server: S,
    ) -> tokio::task::JoinHandle<std::io::Result<()>> {
        tokio::spawn(handle_connection_with_timeouts(
            server,
            StubEngine,
            64,
            AuthMode::AllowAll,
            std::time::Duration::from_secs(1),
            std::time::Duration::from_millis(40),
        ))
    }

    async fn authentication_timed_out(task: tokio::task::JoinHandle<std::io::Result<()>>) {
        let err = tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .expect("authentication IO deadline")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn unauthenticated_idle_hello_noops_and_partial_logon_do_not_renew_deadline() {
        for mode in 0..4 {
            let (server, mut client) = tokio::io::duplex(1024);
            let task = authentication_connection(server);
            handshake(&mut client).await;
            if mode != 0 {
                send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await;
                read_success(&mut client).await;
            }
            let drip = tokio::spawn(async move {
                if mode == 2 {
                    loop {
                        if client.write_all(&[0, 0]).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                } else if mode == 3 {
                    let bytes = encode_message(&[0xb1, 0x6a, 0xa0]);
                    for byte in bytes {
                        if client.write_all(&[byte]).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            });
            authentication_timed_out(task).await;
            drip.abort();
            let _ = drip.await;
        }
    }

    #[tokio::test]
    async fn login_clears_the_deadline_and_logoff_starts_a_fresh_one() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = authentication_connection(server);
        handshake(&mut client).await;
        for tag in [0x01, 0x6a] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        assert!(!task.is_finished(), "authenticated idle has no deadline");
        send_request(&mut client, 0x6b, vec![]).await;
        read_success(&mut client).await;
        send_request(&mut client, 0x6a, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        assert!(
            !task.is_finished(),
            "reauthentication clears the fresh deadline"
        );
        send_request(&mut client, 0x6b, vec![]).await;
        read_success(&mut client).await;
        authentication_timed_out(task).await;
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.is_empty(), "expiry sends no FAILURE");
    }

    fn protected_test_policy() -> crate::auth::AuthPolicy {
        use crate::auth::AuthPolicy;
        AuthPolicy::from_json(br#"{"principals":[{"id":"reader","token_sha256":"a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e","graphs":{"tickets":"read"},"instance_admin":false}]}"#).unwrap()
    }

    #[tokio::test]
    async fn authentication_deadline_bounds_success_and_failure_writes() {
        for mode in [
            "hello",
            "logon",
            "malformed",
            "oversized",
            "logoff",
            "denied",
        ] {
            let (server, mut client) = tokio::io::duplex(1);
            let auth = if mode == "denied" {
                AuthMode::Required(Arc::new(protected_test_policy()))
            } else {
                AuthMode::AllowAll
            };
            let task = tokio::spawn(handle_connection_with_timeouts(
                server,
                StubEngine,
                64,
                auth,
                std::time::Duration::from_secs(1),
                std::time::Duration::from_millis(250),
            ));
            handshake(&mut client).await;
            if matches!(mode, "logon" | "logoff" | "denied") {
                send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await;
                read_success(&mut client).await;
            }
            if mode == "logoff" {
                send_request(&mut client, 0x6a, vec![PackValue::Map(vec![])]).await;
                read_success(&mut client).await;
            }
            match mode {
                "hello" => send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await,
                "logon" | "denied" => {
                    send_request(&mut client, 0x6a, vec![PackValue::Map(vec![])]).await
                }
                "logoff" => send_request(&mut client, 0x6b, vec![]).await,
                "malformed" => client.write_all(&encode_message(&[0xe0])).await.unwrap(),
                "oversized" => client.write_all(&[0, 65]).await.unwrap(),
                _ => unreachable!(),
            }
            authentication_timed_out(task).await;
        }
    }

    #[tokio::test]
    async fn authentication_timeout_releases_the_owned_connection_permit() {
        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.clone().try_acquire_owned().unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let engine = BeginProbe(calls.clone());
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(async move {
            let _permit = permit;
            handle_connection_with_timeouts(
                server,
                engine,
                64,
                AuthMode::AllowAll,
                std::time::Duration::from_secs(1),
                std::time::Duration::from_millis(40),
            )
            .await
        });
        handshake(&mut client).await;
        assert!(permits.clone().try_acquire_owned().is_err());
        authentication_timed_out(task).await;
        assert!(permits.clone().try_acquire_owned().is_ok());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn silent_and_slow_drip_handshakes_time_out_and_release_the_permit() {
        for slow_drip in [false, true] {
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let permits = Arc::new(Semaphore::new(1));
            let permit = permits.clone().try_acquire_owned().unwrap();
            let (server, mut client) = tokio::io::duplex(1024);
            let engine = BeginProbe(calls.clone());
            let task = tokio::spawn(async move {
                let _permit = permit;
                handle_connection_with_timeouts(
                    server,
                    engine,
                    64,
                    AuthMode::AllowAll,
                    std::time::Duration::from_millis(50),
                    DEFAULT_AUTHENTICATION_TIMEOUT,
                )
                .await
            });
            assert!(permits.clone().try_acquire_owned().is_err());
            let drip = tokio::spawn(async move {
                if slow_drip {
                    for byte in MAGIC.into_iter().chain([0; 16]) {
                        if client.write_all(&[byte]).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            });
            let err = tokio::time::timeout(std::time::Duration::from_millis(200), task)
                .await
                .expect("absolute handshake deadline")
                .unwrap()
                .unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(permits.clone().try_acquire_owned().is_ok());
            drip.abort();
            let _ = drip.await;
        }
    }

    #[tokio::test]
    async fn valid_handshake_with_a_deadline_keeps_established_sessions_open() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection_with_timeouts(
            server,
            BeginProbe(calls.clone()),
            64,
            AuthMode::AllowAll,
            std::time::Duration::from_millis(50),
            DEFAULT_AUTHENTICATION_TIMEOUT,
        ));
        handshake(&mut client).await;
        tokio::time::sleep(std::time::Duration::from_millis(75)).await;
        assert!(!task.is_finished(), "deadline ends after negotiation");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn handshake_deadline_includes_a_blocked_version_reply() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(1);
        let task = tokio::spawn(handle_connection_with_timeouts(
            server,
            BeginProbe(calls.clone()),
            64,
            AuthMode::AllowAll,
            std::time::Duration::from_millis(50),
            DEFAULT_AUTHENTICATION_TIMEOUT,
        ));
        let mut hello = MAGIC.to_vec();
        hello.extend_from_slice(&[0, 0, 4, 5]);
        hello.extend_from_slice(&[0; 12]);
        client.write_all(&hello).await.unwrap();
        // The single-byte transport cannot fit the reply until the peer reads.
        let err = tokio::time::timeout(std::time::Duration::from_millis(200), task)
            .await
            .expect("deadline includes version write")
            .unwrap()
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Decodes the single chunk-framed FAILURE expected in `bytes` (read
    /// from a connection after the server closed it), returning its
    /// `(code, message)`. Panics if there is not exactly one well-formed
    /// FAILURE.
    fn decode_failure(bytes: &[u8]) -> (String, String) {
        let mut reader = ChunkReader::default();
        reader.push(bytes);
        let payload = reader.next_message().expect("a framed message");
        assert!(
            reader.next_message().is_none(),
            "expected exactly one message before the close"
        );
        let mut input = payload.as_slice();
        match unpack(&mut input).expect("valid PackStream") {
            PackValue::Struct { tag: 0x7F, fields } => {
                let code = match fields[0].get("code") {
                    Some(PackValue::String(s)) => s.clone(),
                    other => panic!("expected a string code, got {other:?}"),
                };
                let message = match fields[0].get("message") {
                    Some(PackValue::String(s)) => s.clone(),
                    other => panic!("expected a string message, got {other:?}"),
                };
                (code, message)
            }
            other => panic!("expected a FAILURE struct (tag 0x7F), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_message_that_never_terminates_is_capped_instead_of_buffered_forever() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let limit = 1024usize;
        tokio::spawn(serve_with_limit(listener, || StubEngine, limit));

        let mut client = TcpStream::connect(addr).await.unwrap();
        handshake(&mut client).await;

        // Flood complete chunks without ever sending the zero-size
        // terminator, so no message ever completes. A server that buffers
        // this without a cap would grow forever; ours must give up once
        // `limit` is crossed. A small limit and small chunks keep this test
        // from allocating or transmitting real bulk-write-sized data.
        let chunk_body = vec![0u8; 300];
        let chunk_header = (chunk_body.len() as u16).to_be_bytes();
        let mut sent = 0usize;
        while sent <= limit {
            client.write_all(&chunk_header).await.unwrap();
            client.write_all(&chunk_body).await.unwrap();
            sent += chunk_body.len();
        }

        // The server must close the connection instead of buffering
        // forever, and say why.
        let mut out = Vec::new();
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.read_to_end(&mut out),
        )
        .await;
        assert!(read.is_ok(), "server never closed the oversized connection");
        let (code, message) = decode_failure(&out);
        assert_eq!(code, "Neo.ClientError.Request.Invalid");
        assert!(
            message.contains(&limit.to_string()),
            "message should name the limit that was crossed: {message}"
        );
    }

    #[tokio::test]
    async fn reset_right_after_the_handshake_gets_one_failure_then_the_connection_closes() {
        // I1 (review finding, 2026-09-25): over a real socket, handshake then
        // RESET must not silently reach READY (an authentication bypass). It
        // must answer exactly one FAILURE and then close -- and a RUN sent
        // right behind it must never be answered, because the server has
        // already gone DEFUNCT and stopped serving the connection.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, || StubEngine));

        let mut client = TcpStream::connect(addr).await.unwrap();
        handshake(&mut client).await;

        let mut reset_body = Vec::new();
        pack(
            &PackValue::Struct {
                tag: 0x0F,
                fields: vec![],
            },
            &mut reset_body,
        );
        client
            .write_all(&encode_message(&reset_body))
            .await
            .unwrap();

        let mut run_body = Vec::new();
        pack(
            &PackValue::Struct {
                tag: 0x10,
                fields: vec![
                    PackValue::String("RETURN 7 AS z".into()),
                    PackValue::Map(vec![]),
                    PackValue::Map(vec![]),
                ],
            },
            &mut run_body,
        );
        // The server may already have closed its side by the time this
        // arrives; whether the write itself errors is not the point being
        // tested, so it is not unwrapped.
        let _ = client.write_all(&encode_message(&run_body)).await;

        let mut out = Vec::new();
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.read_to_end(&mut out),
        )
        .await;
        assert!(read.is_ok(), "server never closed the connection");
        let (code, _message) = decode_failure(&out);
        assert_eq!(code, "Neo.ClientError.Request.Invalid");
    }

    #[tokio::test]
    async fn a_malformed_message_gets_a_failure_then_the_connection_closes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, || StubEngine));

        let mut client = TcpStream::connect(addr).await.unwrap();
        handshake(&mut client).await;

        // 0xE0 is an unknown PackStream marker (see
        // packstream::tests::truncated_and_unknown): a well-framed message
        // whose payload the server cannot parse at all.
        client.write_all(&encode_message(&[0xE0])).await.unwrap();

        let mut out = Vec::new();
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client.read_to_end(&mut out),
        )
        .await;
        assert!(
            read.is_ok(),
            "server never closed after the malformed message"
        );
        let (code, message) = decode_failure(&out);
        assert_eq!(code, "Neo.ClientError.Request.Invalid");
        assert_eq!(message, "malformed message");
    }
    struct CleanupEngine(Arc<tokio::sync::Notify>);
    impl QueryEngine for CleanupEngine {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            unreachable!()
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            self.0.notify_one();
            Ok(())
        }
    }

    struct BeginProbe(Arc<std::sync::atomic::AtomicUsize>);
    impl QueryEngine for BeginProbe {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            unreachable!()
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }

    struct SlowLogon(BeginProbe);
    impl QueryEngine for SlowLogon {
        fn set_access(
            &mut self,
            access: crate::auth::AccessContext,
        ) -> Result<(), crate::session::EngineError> {
            if matches!(access, crate::auth::AccessContext::Unrestricted) {
                std::thread::sleep(std::time::Duration::from_millis(60));
            }
            Ok(())
        }
        fn begin(&mut self, db: Option<&str>) -> Result<(), crate::session::EngineError> {
            self.0.begin(db)
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            unreachable!()
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn expired_authentication_after_blocking_logon_never_executes_buffered_begin() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection_with_timeouts(
            server,
            SlowLogon(BeginProbe(calls.clone())),
            64,
            AuthMode::AllowAll,
            std::time::Duration::from_secs(1),
            std::time::Duration::from_millis(40),
        ));
        handshake(&mut client).await;
        let mut pipeline = Vec::new();
        for tag in [0x01, 0x6a, 0x11] {
            pipeline.extend_from_slice(&encode_message(&[0xb1, tag, 0xa0]));
        }
        client.write_all(&pipeline).await.unwrap();
        read_success(&mut client).await;
        authentication_timed_out(task).await;
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        assert!(
            bytes.is_empty(),
            "expired LOGON sends no SUCCESS or FAILURE"
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn trailing_payload_bytes_fail_before_calling_the_engine() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection(
            server,
            BeginProbe(calls.clone()),
            64,
            AuthMode::AllowAll,
        ));
        handshake(&mut client).await;
        for tag in [0x01, 0x6a] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        client
            .write_all(&encode_message(&[0xb1, 0x11, 0xa0, 0xe0]))
            .await
            .unwrap();
        let mut failure = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_end(&mut failure),
        )
        .await
        .expect("close on trailing bytes")
        .unwrap();
        assert_eq!(decode_failure(&failure).1, "malformed message");
        task.await.unwrap().unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    async fn send_request<S: AsyncWrite + Unpin>(client: &mut S, tag: u8, fields: Vec<PackValue>) {
        let mut bytes = Vec::new();
        pack(&PackValue::Struct { tag, fields }, &mut bytes);
        client.write_all(&encode_message(&bytes)).await.unwrap();
    }

    async fn read_success<S: AsyncRead + Unpin>(client: &mut S) {
        let mut body = Vec::new();
        loop {
            let n = client.read_u16().await.unwrap() as usize;
            if n == 0 {
                break;
            }
            let start = body.len();
            body.resize(start + n, 0);
            client.read_exact(&mut body[start..]).await.unwrap();
        }
        let response = unpack(&mut body.as_slice()).unwrap();
        assert!(
            matches!(response, PackValue::Struct { tag: 0x70, .. }),
            "{response:?}"
        );
    }

    #[tokio::test]
    async fn a_message_over_the_decoded_limit_names_it_and_the_session_goes_on() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (server, mut client) = tokio::io::duplex(1 << 16);
        let task = tokio::spawn(handle_connection_with_limits_and_timeouts(
            server,
            BeginProbe(calls.clone()),
            1 << 20,
            2048,
            AuthMode::AllowAll,
            WAIT,
            WAIT,
        ));
        login(&mut client).await;
        send_batch(&mut client, 1000).await;
        send_request(&mut client, 0x3F, vec![PackValue::Map(vec![])]).await;
        let (code, message) = read_failure(&mut client).await;
        assert_eq!(code, MEMORY_LIMIT);
        let needed = 1000 * std::mem::size_of::<PackValue>();
        assert!(message.contains("server.max_decoded_message limit of 2048 bytes"));
        assert!(message.contains("reason=message_limit"), "{message}");
        let requested = message.split("requested_bytes=").nth(1).unwrap();
        let requested: usize = requested.split(' ').next().unwrap().parse().unwrap();
        assert!((needed..needed + 1024).contains(&requested), "{message}");
        read_ignored(&mut client).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        send_request(&mut client, 0x0F, vec![]).await;
        read_success(&mut client).await;
        send_batch(&mut client, 1).await;
        read_success(&mut client).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_parameter_nested_too_deep_fails_its_query_only() {
        let (server, mut client) = tokio::io::duplex(1 << 16);
        let task = tokio::spawn(handle_connection(
            server,
            StubEngine,
            1 << 20,
            AuthMode::AllowAll,
        ));
        login(&mut client).await;
        for (depth, fits) in [
            (300, true),
            (crate::packstream::MAX_DEPTH + 1, false),
            (100_000, false),
        ] {
            // RUN {query, {v: [[...]]}, {}}, the value by hand: it has no end in memory.
            let mut run = vec![0xb3, 0x10, 0x88];
            run.extend(b"RETURN 1");
            run.extend([0xa1, 0x81, b'v']);
            run.extend(std::iter::repeat_n(0x91, depth));
            run.extend([0xc0, 0xa0]);
            client.write_all(&encode_message(&run)).await.unwrap();
            if fits {
                read_success(&mut client).await;
            } else {
                let (code, message) = read_failure(&mut client).await;
                assert_eq!(code, "Neo.ClientError.Statement.ArgumentError");
                assert!(message.contains("nested deeper than 400 levels"));
            }
            send_request(&mut client, 0x0F, vec![]).await;
            read_success(&mut client).await;
        }
        drop(client);
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn coalesced_messages_each_have_their_own_payload_limit() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection(server, StubEngine, 3, AuthMode::AllowAll));
        handshake(&mut client).await;
        let mut pipeline = Vec::new();
        for body in [&[0xb1, 0x01, 0xa0][..], &[0xb1, 0x6a, 0xa0], &[0xb0, 0x02]] {
            pipeline.extend_from_slice(&encode_message(body));
        }
        client.write_all(&pipeline).await.unwrap();
        read_success(&mut client).await;
        read_success(&mut client).await;
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty());
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn fragmented_second_message_keeps_its_accumulated_payload_size() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection(
            server,
            StubEngine,
            32,
            AuthMode::AllowAll,
        ));
        handshake(&mut client).await;
        let mut bytes = encode_message(&[0xb1, 0x01, 0xa0]);
        bytes.extend_from_slice(&[0, 20]);
        bytes.extend_from_slice(&[0; 20]);
        client.write_all(&bytes).await.unwrap();
        read_success(&mut client).await;
        // This header announces a total payload of 33 bytes, without a body
        // or terminator. The first message must not erase the second's size.
        client.write_all(&[0]).await.unwrap();
        client.write_all(&[13]).await.unwrap();
        let mut failure = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_end(&mut failure),
        )
        .await
        .expect("close on oversized announcement")
        .unwrap();
        assert!(decode_failure(&failure).1.contains("32 bytes"));
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn oversized_chunk_header_is_rejected_without_waiting_for_body() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = tokio::spawn(handle_connection(
            server,
            StubEngine,
            64,
            AuthMode::AllowAll,
        ));
        handshake(&mut client).await;
        client.write_all(&[0xff]).await.unwrap();
        client.write_all(&[0xff]).await.unwrap();
        let mut failure = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_end(&mut failure),
        )
        .await
        .expect("close on oversized header")
        .unwrap();
        assert!(decode_failure(&failure).1.contains("64 bytes"));
        task.await.unwrap().unwrap();
    }

    async fn login_and_begin<S: AsyncRead + AsyncWrite + Unpin>(client: &mut S) {
        handshake(client).await;
        for tag in [0x01, 0x6a, 0x11] {
            send_request(client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(client).await;
        }
    }

    #[tokio::test]
    async fn malformed_and_oversize_cleanup_precedes_a_blocked_failure_write() {
        for oversized in [false, true] {
            // A bounded transport makes the FAILURE write deterministically block
            // until the peer reads; cleanup must already have happened.
            let (server, mut client) = tokio::io::duplex(32);
            let aborted = Arc::new(tokio::sync::Notify::new());
            let task = tokio::spawn(handle_connection(
                server,
                CleanupEngine(aborted.clone()),
                64,
                AuthMode::AllowAll,
            ));
            login_and_begin(&mut client).await;
            if oversized {
                client.write_all(&[0, 65]).await.unwrap();
            } else {
                client.write_all(&encode_message(&[0xe0])).await.unwrap();
            }
            tokio::time::timeout(std::time::Duration::from_secs(2), aborted.notified())
                .await
                .expect("abort before peer reads failure");
            assert!(
                !task.is_finished(),
                "failure must still be waiting for the peer"
            );
            let mut failure = Vec::new();
            client.read_to_end(&mut failure).await.unwrap();
            decode_failure(&failure);
            task.await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn socket_eof_aborts_a_pending_transaction() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let aborted = Arc::new(tokio::sync::Notify::new());
        let engine = CleanupEngine(aborted.clone());
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            handle_connection(stream, engine, 1024, AuthMode::AllowAll)
                .await
                .unwrap();
        });
        let mut client = TcpStream::connect(address).await.unwrap();
        login_and_begin(&mut client).await;
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(2), aborted.notified())
            .await
            .unwrap();
        task.await.unwrap();
    }
    struct AuthEngine(Arc<std::sync::Mutex<Vec<crate::auth::AccessContext>>>);
    impl QueryEngine for AuthEngine {
        fn set_access(
            &mut self,
            access: crate::auth::AccessContext,
        ) -> Result<(), crate::session::EngineError> {
            self.0.lock().unwrap().push(access);
            Ok(())
        }
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            unreachable!()
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            unreachable!()
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            unreachable!()
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn protected_listener_applies_policy_to_each_connection() {
        use crate::auth::{AccessContext, GraphAccess};
        let policy = protected_test_policy();
        let access = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = access.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve_with_auth_and_limit(
            listener,
            move || AuthEngine(received.clone()),
            1024,
            AuthMode::Required(Arc::new(policy)),
        ));
        for valid in [false, true] {
            let mut client = TcpStream::connect(address).await.unwrap();
            handshake(&mut client).await;
            send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
            let auth = if valid {
                PackValue::Map(vec![
                    ("scheme".into(), PackValue::String("basic".into())),
                    ("principal".into(), PackValue::String("reader".into())),
                    (
                        "credentials".into(),
                        PackValue::String(
                            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                                .into(),
                        ),
                    ),
                ])
            } else {
                PackValue::Map(vec![])
            };
            send_request(&mut client, 0x6a, vec![auth]).await;
            if valid {
                read_success(&mut client).await;
                send_request(&mut client, 0x02, vec![]).await;
            }
            let mut out = Vec::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                client.read_to_end(&mut out),
            )
            .await
            .unwrap()
            .unwrap();
            if valid {
                assert!(out.is_empty());
            } else {
                assert_eq!(
                    decode_failure(&out).0,
                    "Neo.ClientError.Security.Unauthorized"
                );
            }
        }
        server.abort();
        let _ = server.await;
        let access = access.lock().unwrap();
        assert_eq!(access.len(), 2);
        assert_eq!(access[0], AccessContext::Unauthenticated);
        assert!(
            matches!(&access[1],AccessContext::Authenticated(p) if p.id=="reader" && p.graphs.get("tickets")==Some(&GraphAccess::Read))
        );
    }
    #[tokio::test]
    async fn a_malformed_length_is_fatal_before_engine_and_releases_permit() {
        let (server, mut client) = tokio::io::duplex(1024);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.clone().acquire_owned().await.unwrap();
        let probe = calls.clone();
        let task = tokio::spawn(async move {
            let _permit = permit;
            handle_connection_with_limits_and_timeouts(
                server,
                BeginProbe(probe),
                4096,
                512,
                AuthMode::AllowAll,
                DEFAULT_HANDSHAKE_TIMEOUT,
                DEFAULT_AUTHENTICATION_TIMEOUT,
            )
            .await
        });
        handshake(&mut client).await;
        for tag in [0x01, 0x6a] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        client
            .write_all(&encode_message(&[0xb1, 0x11, 0xda, 0xff, 0xff, 0xff, 0xff]))
            .await
            .unwrap();
        let mut failure = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            client.read_to_end(&mut failure),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            decode_failure(&failure).0,
            "Neo.ClientError.Request.Invalid"
        );
        task.await.unwrap().unwrap();
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(permits.try_acquire().is_ok());
    }

    #[tokio::test]
    async fn small_encoded_cap_is_independent_of_decoded_storage_cap() {
        let (server, mut client) = tokio::io::duplex(1024);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let probe = calls.clone();
        let task = tokio::spawn(handle_connection_with_limits_and_timeouts(
            server,
            BeginProbe(probe),
            32,
            512,
            AuthMode::AllowAll,
            DEFAULT_HANDSHAKE_TIMEOUT,
            DEFAULT_AUTHENTICATION_TIMEOUT,
        ));
        handshake(&mut client).await;
        for tag in [0x01, 0x6a, 0x11] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        client.write_all(&[0, 33]).await.unwrap();
        let mut failure = Vec::new();
        client.read_to_end(&mut failure).await.unwrap();
        assert!(decode_failure(&failure).1.contains("32 bytes"));
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn decoded_overbudget_cleanup_precedes_a_blocked_failure_write() {
        let (server, mut client) = tokio::io::duplex(32);
        let aborted = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn(handle_connection_with_limits_and_timeouts(
            server,
            CleanupEngine(aborted.clone()),
            4096,
            512,
            AuthMode::AllowAll,
            DEFAULT_HANDSHAKE_TIMEOUT,
            DEFAULT_AUTHENTICATION_TIMEOUT,
        ));
        login_and_begin(&mut client).await;
        let mut payload = vec![0xd4, 100];
        payload.extend_from_slice(&[0xc0; 100]);
        client.write_all(&encode_message(&payload)).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), aborted.notified())
            .await
            .unwrap();
        assert!(!task.is_finished());
        assert_eq!(read_failure(&mut client).await.0, MEMORY_LIMIT);
        drop(client);
        task.await.unwrap().unwrap();
    }
    #[tokio::test]
    async fn socket_io_error_aborts_before_the_session_is_dropped() {
        let aborted = Arc::new(tokio::sync::Notify::new());
        let mut session = Session::new(CleanupEngine(aborted.clone()), AuthMode::AllowAll);
        for tag in [0x01, 0x6a, 0x11] {
            let request = parse_request(PackValue::Struct {
                tag,
                fields: vec![PackValue::Map(vec![])],
            })
            .unwrap();
            session.handle(request);
        }
        assert_eq!(session.state(), State::TxReady);
        let error = io_with_deadline(&mut session, None, async {
            Err::<(), _>(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        tokio::time::timeout(std::time::Duration::from_millis(100), aborted.notified())
            .await
            .unwrap();
        assert_eq!(session.state(), State::Defunct);
    }
    fn short_io_connection<E: QueryEngine + Send + 'static>(
        server: tokio::io::DuplexStream,
        engine: E,
    ) -> tokio::task::JoinHandle<std::io::Result<()>> {
        tokio::spawn(handle_connection_with_connection_timeouts(
            server,
            engine,
            ConnectionLimits {
                io_timeout: std::time::Duration::from_millis(80),
                ..ConnectionLimits::default()
            },
            AuthMode::AllowAll,
            DEFAULT_HANDSHAKE_TIMEOUT,
            DEFAULT_AUTHENTICATION_TIMEOUT,
            watch::channel(Drain::No).1,
        ))
    }

    #[tokio::test]
    async fn authenticated_idle_noops_and_partial_requests_expire_and_abort_pending_transaction() {
        for mode in 0..3 {
            let (server, mut client) = tokio::io::duplex(1024);
            let aborted = Arc::new(tokio::sync::Notify::new());
            let task = short_io_connection(server, CleanupEngine(aborted.clone()));
            login_and_begin(&mut client).await;
            let drip = tokio::spawn(async move {
                if mode != 0 {
                    let bytes = if mode == 1 { vec![0, 0] } else { vec![0] };
                    loop {
                        if client.write_all(&bytes).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
                    }
                } else {
                    let mut bytes = Vec::new();
                    client.read_to_end(&mut bytes).await.unwrap();
                }
            });
            let error = tokio::time::timeout(std::time::Duration::from_millis(400), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
            tokio::time::timeout(std::time::Duration::from_millis(100), aborted.notified())
                .await
                .unwrap();
            drip.abort();
        }
    }

    #[tokio::test]
    async fn complete_authenticated_requests_renew_the_io_budget() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = short_io_connection(server, StubEngine);
        handshake(&mut client).await;
        for tag in [0x01, 0x6a] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        for _ in 0..5 {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            send_request(&mut client, 0x54, vec![]).await;
            read_success(&mut client).await;
        }
        send_request(&mut client, 0x02, vec![]).await;
        task.await.unwrap().unwrap();
    }

    struct SlowQuery;
    impl QueryEngine for SlowQuery {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            db: Option<&str>,
            query: &str,
            params: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            std::thread::sleep(std::time::Duration::from_millis(160));
            StubEngine.run(db, query, params)
        }
    }

    #[tokio::test]
    async fn blocking_query_is_excluded_from_authenticated_request_io_budget() {
        let (server, mut client) = tokio::io::duplex(1024);
        let task = short_io_connection(server, SlowQuery);
        handshake(&mut client).await;
        for tag in [0x01, 0x6a] {
            send_request(&mut client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(&mut client).await;
        }
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("RETURN 1".into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        read_success(&mut client).await;
        send_request(&mut client, 0x0f, vec![]).await;
        read_success(&mut client).await;
        send_request(&mut client, 0x02, vec![]).await;
        task.await.unwrap().unwrap();
    }
    struct ManyRows(Arc<tokio::sync::Notify>);
    impl QueryEngine for ManyRows {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            self.0.notify_one();
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            Ok(crate::session::QueryResult {
                memory: None,
                summary: vec![],
                fields: vec!["value".into()],
                rows: vec![vec![PackValue::String("x".repeat(100))]; 10],
            })
        }
    }

    #[tokio::test]
    async fn all_response_frames_share_one_absolute_write_budget() {
        let (server, mut client) = tokio::io::duplex(32);
        let aborted = Arc::new(tokio::sync::Notify::new());
        let task = short_io_connection(server, ManyRows(aborted.clone()));
        login_and_begin(&mut client).await;
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("RETURN 1".into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        read_success(&mut client).await;
        send_request(
            &mut client,
            0x3f,
            vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
        )
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let size = client.read_u16().await.unwrap() as usize;
        let mut record = vec![0; size];
        client.read_exact(&mut record).await.unwrap();
        assert_eq!(client.read_u16().await.unwrap(), 0);
        assert!(matches!(
            unpack(&mut record.as_slice()).unwrap(),
            PackValue::Struct { tag: 0x71, .. }
        ));
        // The first frame consumed 50ms; the second gets only the remaining 30ms,
        // not a fresh 80ms. Keep the peer open without draining the next frame.
        let error = tokio::time::timeout(std::time::Duration::from_millis(60), task)
            .await
            .expect("write budget must not renew between response frames")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        tokio::time::timeout(std::time::Duration::from_millis(100), aborted.notified())
            .await
            .unwrap();
    }

    struct OutputAdmission(Arc<std::sync::atomic::AtomicUsize>);
    struct OutputReservation(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for OutputReservation {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    impl QueryEngine for OutputAdmission {
        fn begin(&mut self, _: Option<&str>) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn commit(&mut self) -> Result<Option<String>, crate::session::EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), crate::session::EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, crate::session::EngineError> {
            self.0
                .compare_exchange(
                    0,
                    1,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .map_err(|_| crate::session::EngineError {
                    code: "test.memory_exhausted".into(),
                    message: "output occupies shared capacity".into(),
                })?;
            Ok(crate::session::QueryResult {
                fields: vec!["value".into()],
                rows: vec![vec![PackValue::String("x".repeat(4096))]; 2],
                memory: Some(crate::session::OutputMemory::new(OutputReservation(
                    self.0.clone(),
                ))),
                summary: vec![],
            })
        }
    }

    #[tokio::test]
    async fn blocked_output_keeps_admission_until_drain_disconnect_timeout_or_cancel() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for finish in ["drain", "disconnect", "timeout", "cancel"] {
            let occupied = Arc::new(AtomicUsize::new(0));
            let (server, mut client) = tokio::io::duplex(128);
            let task = tokio::spawn(handle_connection_with_connection_timeouts(
                server,
                OutputAdmission(occupied.clone()),
                ConnectionLimits {
                    io_timeout: if finish == "timeout" {
                        std::time::Duration::from_millis(80)
                    } else {
                        std::time::Duration::from_secs(5)
                    },
                    ..ConnectionLimits::default()
                },
                AuthMode::AllowAll,
                DEFAULT_HANDSHAKE_TIMEOUT,
                DEFAULT_AUTHENTICATION_TIMEOUT,
                watch::channel(Drain::No).1,
            ));
            login(&mut client).await;
            send_request(
                &mut client,
                0x10,
                vec![
                    PackValue::String("query".into()),
                    PackValue::Map(vec![]),
                    PackValue::Map(vec![]),
                ],
            )
            .await;
            read_success(&mut client).await;
            send_request(
                &mut client,
                0x3f,
                vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
            )
            .await;
            // Reading the first header proves the response loop reached the blocked record.
            let size = client.read_u16().await.unwrap() as usize;
            assert_eq!(occupied.load(Ordering::SeqCst), 1);
            let mut competing = OutputAdmission(occupied.clone());
            assert!(competing
                .run(None, "query", &PackValue::Map(vec![]))
                .is_err());
            match finish {
                "drain" => {
                    let mut body = vec![0; size];
                    client.read_exact(&mut body).await.unwrap();
                    assert_eq!(client.read_u16().await.unwrap(), 0);
                    for _ in 0..2 {
                        let size = client.read_u16().await.unwrap() as usize;
                        let mut body = vec![0; size];
                        client.read_exact(&mut body).await.unwrap();
                        assert_eq!(client.read_u16().await.unwrap(), 0);
                    }
                    send_request(&mut client, 0x02, vec![]).await;
                    task.await.unwrap().unwrap();
                }
                "disconnect" => {
                    drop(client);
                    let _ = task.await.unwrap();
                }
                "timeout" => {
                    let error = tokio::time::timeout(std::time::Duration::from_secs(1), task)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap_err();
                    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
                }
                "cancel" => {
                    task.abort();
                    assert!(task.await.unwrap_err().is_cancelled());
                }
                _ => unreachable!(),
            }
            assert_eq!(
                occupied.load(Ordering::SeqCst),
                0,
                "{finish} releases output accounting"
            );
            let result = competing
                .run(None, "query", &PackValue::Map(vec![]))
                .unwrap();
            assert_eq!(occupied.load(Ordering::SeqCst), 1);
            drop(result);
            assert_eq!(occupied.load(Ordering::SeqCst), 0);
        }
    }

    // Graceful stop: admission ends, idle sessions close at a message
    // boundary, open transactions may finish within the grace period.

    async fn login<S: AsyncRead + AsyncWrite + Unpin>(client: &mut S) {
        handshake(client).await;
        for tag in [0x01, 0x6a] {
            send_request(client, tag, vec![PackValue::Map(vec![])]).await;
            read_success(client).await;
        }
    }

    #[tokio::test]
    async fn silent_connections_give_way_to_a_client_that_logs_on() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(serve(listener, || StubEngine));
        let mut member = TcpStream::connect(address).await.unwrap();
        login(&mut member).await;
        let mut silent = Vec::new();
        for _ in 0..DEFAULT_MAX_CONNECTIONS + 8 {
            silent.push(TcpStream::connect(address).await.unwrap());
        }
        let mut late = TcpStream::connect(address).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), login(&mut late))
            .await
            .expect("silent sockets keep nobody out");
        // The session that logged on before the flood is never the one that gives way.
        send_request(&mut member, 0x0F, vec![]).await;
        read_success(&mut member).await;
        // Logged-on sessions never give way: with every place proven, a new client is refused.
        drop(silent);
        let mut members = Vec::new();
        for _ in 0..DEFAULT_MAX_CONNECTIONS - 2 {
            let mut client = TcpStream::connect(address).await.unwrap();
            login(&mut client).await;
            members.push(client);
        }
        // It is told why.
        let mut refused = TcpStream::connect(address).await.unwrap();
        handshake(&mut refused).await;
        send_request(&mut refused, 0x01, vec![PackValue::Map(vec![])]).await;
        let (code, message) = read_failure(&mut refused).await;
        assert_eq!(code, "Neo.TransientError.Request.NoThreadsAvailable");
        assert!(message.contains("all 64 connections"), "{message}");
        let mut byte = [0];
        assert!(matches!(refused.read(&mut byte).await, Ok(0) | Err(_)));
        drop(refused);
        // Silent ones wait in the probes' places and lose them, the oldest first.
        let mut idle = Vec::new();
        for _ in 0..PROBE_PLACES + 1 {
            idle.push(TcpStream::connect(address).await.unwrap());
        }
        let closed = idle[0].read(&mut byte);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(2), closed).await;
        assert!(matches!(closed, Ok(Ok(0) | Err(_))));
        send_request(&mut member, 0x0F, vec![]).await;
        read_success(&mut member).await;
        server.abort();
    }

    async fn probe_login(address: std::net::SocketAddr) -> TcpStream {
        let mut client = TcpStream::connect(address).await.unwrap();
        handshake(&mut client).await;
        let agent = PackValue::String(format!("{}test", crate::session::PROBE_AGENT));
        let hello = PackValue::Map(vec![("user_agent".into(), agent)]);
        send_request(&mut client, 0x01, vec![hello]).await;
        read_success(&mut client).await;
        send_request(&mut client, 0x6a, vec![PackValue::Map(vec![])]).await;
        read_success(&mut client).await;
        client
    }

    fn run_fields(query: &str) -> Vec<PackValue> {
        let none = || PackValue::Map(vec![]);
        vec![PackValue::String(query.into()), none(), none()]
    }

    /// The places are for the probe of this computer, and are worth nothing to another client.
    #[tokio::test]
    async fn a_full_server_answers_its_probe_and_only_as_a_probe() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let limits = ConnectionLimits {
            max_connections: 2,
            ..ConnectionLimits::default()
        };
        let server = tokio::spawn(serve_with_connection_limits(
            listener,
            || StubEngine,
            limits,
            AuthMode::AllowAll,
        ));
        let mut members = Vec::new();
        for _ in 0..2 {
            let mut client = TcpStream::connect(address).await.unwrap();
            login(&mut client).await;
            members.push(client);
        }
        let full = "Neo.TransientError.Request.NoThreadsAvailable";
        // It says that it is a probe and wants to work: turned away.
        let begin = (0x11, vec![PackValue::Map(vec![])]);
        for (tag, fields) in [begin, (0x10, run_fields("MATCH (n) RETURN n"))] {
            let mut liar = probe_login(address).await;
            send_request(&mut liar, tag, fields).await;
            let (code, message) = read_failure(&mut liar).await;
            assert_eq!(code, full);
            assert!(message.contains("all 2 connections"), "{message}");
        }
        // Others hold every place and go on as probes: the oldest gives way, so a probe still
        // gets through.
        let mut held = Vec::new();
        for _ in 0..PROBE_PLACES {
            held.push(probe_login(address).await);
        }
        let mut probe = probe_login(address).await;
        send_request(&mut probe, 0x10, run_fields(crate::session::PROBE_QUERY)).await;
        read_success(&mut probe).await;
        let mut byte = [0];
        assert!(matches!(held[0].read(&mut byte).await, Ok(0) | Err(_)));
        // The members were never in danger.
        for member in &mut members {
            send_request(member, 0x0F, vec![]).await;
            read_success(member).await;
        }
        // Turned away on a place of the probes, a client does not keep it.
        for _ in 0..PROBE_PLACES + 2 {
            let mut client = TcpStream::connect(address).await.unwrap();
            handshake(&mut client).await;
            send_request(&mut client, 0x01, vec![PackValue::Map(vec![])]).await;
            assert_eq!(read_failure(&mut client).await.0, full);
            held.push(client);
        }
        server.abort();
    }

    /// A flood from elsewhere cannot push out a probe that is logging on.
    #[tokio::test]
    async fn strangers_give_way_first_and_do_not_evict_the_probe() {
        let local = |address: &str| is_local(address.parse().unwrap());
        assert!(local("127.0.0.1:1") && local("[::1]:1") && local("[::ffff:127.0.0.1]:1"));
        assert!(!local("10.0.0.7:1") && !local("[2001:db8::1]:1"));
        let waiting = Unproven::default();
        let (_probe, mut probe_evicted) = waiting.enter(true, 1);
        let (_stranger, mut stranger_evicted) = waiting.enter(false, 2);
        assert!(waiting.evict_oldest(false));
        assert!(stranger_evicted.try_recv().is_ok());
        assert!(!waiting.evict_oldest(false), "only the probe is left");
        assert!(probe_evicted.try_recv().is_err());
        assert!(waiting.evict_oldest(true), "another local one may");
    }

    #[tokio::test]
    async fn a_message_before_login_has_a_small_limit_of_its_own() {
        let (server, mut client) = tokio::io::duplex(1 << 20);
        let task = tokio::spawn(async move {
            handle_connection(server, StubEngine, 256 << 20, AuthMode::AllowAll).await
        });
        handshake(&mut client).await;
        // Two full chunks of a message whose end never comes.
        let part = encode_message(&vec![0x91; 2 * 65_535]);
        client.write_all(&part[..part.len() - 2]).await.unwrap();
        let failure =
            tokio::time::timeout(std::time::Duration::from_secs(2), read_failure(&mut client))
                .await
                .expect("refused at once, not at the login deadline");
        assert_eq!(failure.0, "Neo.ClientError.Request.Invalid");
        assert!(failure.1.contains("65536"), "{}", failure.1);
        task.await.unwrap().unwrap();
        // The same bytes are welcome once the client logged on.
        let (server, mut client) = tokio::io::duplex(1 << 20);
        let _task = tokio::spawn(async move {
            handle_connection(server, StubEngine, 256 << 20, AuthMode::AllowAll).await
        });
        login(&mut client).await;
        let big = PackValue::Map(vec![("x".into(), PackValue::String("x".repeat(200_000)))]);
        let run = vec![
            PackValue::String("RETURN 1".into()),
            big,
            PackValue::Map(vec![]),
        ];
        send_request(&mut client, 0x10, run).await;
        read_success(&mut client).await;
    }

    #[tokio::test]
    async fn drain_closes_idle_sessions_and_stops_admission() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve_until(
            listener,
            || StubEngine,
            ConnectionLimits::default(),
            AuthMode::AllowAll,
            async move {
                let _ = stopped.await;
            },
            std::time::Duration::from_secs(5),
        ));
        let mut idle = TcpStream::connect(address).await.unwrap();
        login(&mut idle).await;
        let mut handshaking = TcpStream::connect(address).await.unwrap();
        handshaking.write_all(&MAGIC).await.unwrap();
        stop.send(()).unwrap();
        for client in [&mut idle, &mut handshaking] {
            let mut rest = Vec::new();
            let closed = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                client.read_to_end(&mut rest),
            )
            .await
            .expect("idle session closed by the drain");
            // Closing with unread handshake bytes may surface as a reset.
            match closed {
                Ok(_) => assert!(rest.is_empty()),
                Err(err) => assert_eq!(err.kind(), std::io::ErrorKind::ConnectionReset),
            }
        }
        let open = tokio::time::timeout(std::time::Duration::from_secs(2), server)
            .await
            .expect("drain completes once sessions close")
            .unwrap()
            .unwrap();
        assert_eq!(open, 0);
        assert!(TcpStream::connect(address).await.is_err());
    }

    #[tokio::test]
    async fn drain_lets_an_open_transaction_commit_then_refuses_new_work() {
        let (server, mut client) = tokio::io::duplex(4096);
        let (drain, draining) = tokio::sync::watch::channel(Drain::No);
        let task = tokio::spawn(handle_connection_with_drain(server, StubEngine, draining));
        login_and_begin(&mut client).await;
        drain.send(Drain::Started).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!task.is_finished(), "a transaction is not idle");
        send_request(
            &mut client,
            0x10,
            vec![
                PackValue::String("RETURN 1".into()),
                PackValue::Map(vec![]),
                PackValue::Map(vec![]),
            ],
        )
        .await;
        read_success(&mut client).await;
        send_request(
            &mut client,
            0x2f,
            vec![PackValue::Map(vec![("n".into(), PackValue::Int(-1))])],
        )
        .await;
        read_success(&mut client).await;
        // COMMIT and a pipelined BEGIN arrive together; only COMMIT runs.
        let mut pipeline = Vec::new();
        pack(
            &PackValue::Struct {
                tag: 0x12,
                fields: vec![],
            },
            &mut pipeline,
        );
        let mut bytes = encode_message(&pipeline);
        let mut begin = Vec::new();
        pack(
            &PackValue::Struct {
                tag: 0x11,
                fields: vec![PackValue::Map(vec![])],
            },
            &mut begin,
        );
        bytes.extend_from_slice(&encode_message(&begin));
        client.write_all(&bytes).await.unwrap();
        read_success(&mut client).await;
        let mut refusal = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.read_to_end(&mut refusal),
        )
        .await
        .expect("close after refusing new work")
        .unwrap();
        let (code, message) = decode_failure(&refusal);
        assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
        assert!(message.contains("not executed"));
        task.await.unwrap().unwrap();
    }

    /// Serves until `stop` is sent, with a grace period of `grace_ms`.
    async fn stoppable<E: QueryEngine + Send + 'static>(
        make: impl Fn() -> E + Send + Sync + 'static,
        grace_ms: u64,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Sender<()>,
        tokio::task::JoinHandle<std::io::Result<usize>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve_until(
            listener,
            make,
            ConnectionLimits::default(),
            AuthMode::AllowAll,
            async move {
                let _ = stopped.await;
            },
            std::time::Duration::from_millis(grace_ms),
        ));
        (address, stop, server)
    }

    async fn told_to_retry(client: &mut TcpStream) {
        let (code, message) = read_failure(client).await;
        assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
        assert!(message.contains("rolled back"), "{message}");
        assert!(matches!(client.read(&mut [0]).await, Ok(0) | Err(_)));
    }

    #[tokio::test]
    async fn the_end_of_the_grace_period_ends_an_open_transaction_and_says_so() {
        let (address, stop, server) = stoppable(|| StubEngine, 100).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        login_and_begin(&mut client).await;
        stop.send(()).unwrap();
        told_to_retry(&mut client).await;
        assert_eq!(server.await.unwrap().unwrap(), 0);
    }

    #[tokio::test]
    async fn the_end_of_the_grace_period_cancels_a_query_but_not_a_commit() {
        let engine = Busy::default();
        let (gone, release, events) = (
            Arc::clone(&engine.gone),
            Arc::clone(&engine.release),
            Arc::clone(&engine.events),
        );
        // Each session has its own flag for a client that left, as the real engine.
        let first = Mutex::new(Some(engine));
        let (shared_release, shared_events) = (Arc::clone(&release), Arc::clone(&events));
        let make = move || {
            let own = first.lock().unwrap().take();
            own.unwrap_or_else(|| Busy {
                gone: Arc::default(),
                release: Arc::clone(&shared_release),
                events: Arc::clone(&shared_events),
            })
        };
        let (address, stop, server) = stoppable(make, 100).await;
        let mut commits = TcpStream::connect(address).await.unwrap();
        login_and_begin(&mut commits).await;
        let mut runs = TcpStream::connect(address).await.unwrap();
        login(&mut runs).await;
        send_request(&mut commits, 0x12, vec![]).await;
        until(&events, "commit").await;
        runs.write_all(&run_message()).await.unwrap();
        until(&events, "run").await;
        stop.send(()).unwrap();
        told_to_retry(&mut runs).await;
        assert!(!gone.load(Ordering::Acquire), "a commit is not interrupted");
        assert!(!server.is_finished(), "it is waited for");
        release.store(true, Ordering::Release);
        read_success(&mut commits).await;
        let more = commits.read(&mut [0]).await;
        assert!(matches!(more, Ok(0)), "nothing after the answer: {more:?}");
        assert_eq!(server.await.unwrap().unwrap(), 0);
    }

    /// An engine whose RUN ends when `release` says so, as `ends` says.
    struct Lasts {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<std::sync::atomic::AtomicBool>,
        ends: (crate::session::Lasting, bool),
    }
    impl QueryEngine for Lasts {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            self.entered.notify_one();
            while !self.release.load(Ordering::Acquire) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            if !self.ends.1 {
                return Err(EngineError {
                    code: "Neo.ClientError.Statement.ExecutionTimedOut".into(),
                    message: "stopped".into(),
                });
            }
            Ok(crate::session::QueryResult {
                fields: vec![],
                rows: vec![],
                summary: vec![],
                memory: None,
            })
        }
        fn lasting(&self) -> crate::session::Lasting {
            self.ends.0
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn what_took_effect_is_answered_or_said_to_stay_but_never_to_be_rolled_back() {
        use crate::session::Lasting::*;
        const PULL: u8 = 0x3F;
        // The statement; alone or in a transaction; the PULL with it, after it or never.
        for (ends, alone, pull) in [
            ((Answered, true), true, "with"),
            ((Answered, true), true, "after"),
            ((Answered, true), true, "never"),
            ((Answered, false), true, "with"),
            ((Answered, true), false, "with"),
            ((Partly, true), true, "with"),
            ((Partly, false), true, "with"),
            ((No, true), true, "with"),
        ] {
            let what = format!("{ends:?} alone={alone} PULL {pull}");
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let own = (Arc::clone(&entered), Arc::clone(&release));
            let make = move || Lasts {
                entered: Arc::clone(&own.0),
                release: Arc::clone(&own.1),
                ends,
            };
            let (address, stop, server) = stoppable(make, 0).await;
            let mut client = TcpStream::connect(address).await.unwrap();
            if alone {
                login(&mut client).await;
            } else {
                login_and_begin(&mut client).await;
            }
            client.write_all(&run_message()).await.unwrap();
            let all = || vec![PackValue::Map(vec![])];
            if pull == "with" {
                send_request(&mut client, PULL, all()).await;
            }
            entered.notified().await;
            stop.send(()).unwrap();
            // The grace period is over well before the statement is.
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            release.store(true, Ordering::Release);
            match ends {
                (No, _) => {
                    told_to_retry(&mut client).await;
                    assert_eq!(server.await.unwrap().unwrap(), 0, "{what}");
                    continue;
                }
                (Answered, false) => {
                    let (code, _) = read_failure(&mut client).await;
                    assert_eq!(
                        code, "Neo.ClientError.Statement.ExecutionTimedOut",
                        "{what}"
                    );
                }
                (_, true) => read_success(&mut client).await,
                (Partly, false) => {}
            }
            if pull == "after" {
                send_request(&mut client, PULL, all()).await;
            }
            if ends.1 && alone && pull != "never" {
                read_success(&mut client).await;
            } else if ends != (Answered, false) {
                let (code, message) = read_failure(&mut client).await;
                let unknown = "Neo.ClientError.Transaction.CommitOutcomeUnknown";
                assert_eq!(code, unknown, "{what}");
                assert!(message.contains("committed. The rest"), "{message}");
            }
            assert_eq!(server.await.unwrap().unwrap(), 0, "{what}");
        }
    }

    /// An engine with so many rows, of so many bytes.
    struct Endless(usize, usize);
    impl QueryEngine for Endless {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<crate::session::QueryResult, EngineError> {
            let row = || vec![PackValue::String("x".repeat(self.1))];
            Ok(crate::session::QueryResult {
                fields: vec!["x".into()],
                rows: (0..self.0).map(|_| row()).collect(),
                summary: vec![("type".into(), PackValue::String("r".into()))],
                memory: None,
            })
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_client_that_stopped_reading_does_not_hold_the_shutdown() {
        let (address, stop, server) = stoppable(|| Endless(64, 1 << 20), 100).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        login(&mut client).await;
        client.write_all(&run_message()).await.unwrap();
        read_success(&mut client).await;
        send_request(&mut client, 0x3F, vec![PackValue::Map(vec![])]).await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let asked = std::time::Instant::now();
        stop.send(()).unwrap();
        assert_eq!(server.await.unwrap().unwrap(), 0);
        assert!(asked.elapsed() < LAST_CALL, "{:?}", asked.elapsed());
    }

    #[tokio::test]
    async fn a_slow_client_that_reads_is_told_in_the_middle_of_a_page() {
        let (address, stop, server) = stoppable(|| Endless(1000, 64 << 10), 100).await;
        let mut client = TcpStream::connect(address).await.unwrap();
        login(&mut client).await;
        client.write_all(&run_message()).await.unwrap();
        read_success(&mut client).await;
        send_request(&mut client, 0x3F, vec![PackValue::Map(vec![])]).await;
        stop.send(()).unwrap();
        // 4 MB a second: the page takes 16 seconds. The system lets the server write again only
        // when some hundred KB were read, so a much slower client is not told in time.
        let mut read = Vec::new();
        while !server.is_finished() {
            let mut some = vec![0; 400_000];
            let count = client.read(&mut some).await.unwrap();
            read.extend_from_slice(&some[..count]);
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(server.await.unwrap().unwrap(), 0);
        client.read_to_end(&mut read).await.unwrap();
        let end = String::from_utf8_lossy(&read[read.len() - 200..]).into_owned();
        assert!(end.contains("DatabaseUnavailable"), "{end}");
        assert!(read.len() < 40 << 20, "{}", read.len());
    }

    #[tokio::test]
    async fn an_accepted_socket_asks_a_silent_client_if_it_is_there() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (_client, accepted) =
            tokio::join!(tokio::net::TcpStream::connect(address), listener.accept());
        let stream = accepted.unwrap().0;
        prepare(&stream).unwrap();
        let socket = socket2::SockRef::from(&stream);
        assert!(socket.keepalive().unwrap() && socket.tcp_nodelay().unwrap());
        let minute = std::time::Duration::from_secs(60);
        assert_eq!(socket.tcp_keepalive_time().unwrap(), minute);
    }
}
