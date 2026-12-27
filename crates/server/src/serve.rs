//! Durable Bolt entry point for the named database registry.

use brainwire_bolt::auth::AuthMode;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use tokio::net::TcpListener;

use crate::config;
use crate::credentials::Credentials;
use crate::databases::Databases;
use crate::disk_reserve;
use crate::engine::DbEngine;

pub fn run(
    explicit_config: Option<&Path>,
    cluster_config: Option<&Path>,
    standby_config: Option<&Path>,
    allow_unauthenticated_remote: bool,
    refuse_empty: bool,
) -> Result<(), String> {
    let cwd = std::env::current_dir().map_err(|e| format!("config: {e}"))?;
    let implicit = config::find_file(&cwd);
    let env: BTreeMap<String, String> = std::env::vars().collect();
    let loaded = config::load(explicit_config.or(implicit.as_deref()), &env)
        .map_err(|e| format!("config: {e}"))?;
    if let Some(warning) = config::memory_overcommit_warning(&loaded) {
        eprintln!("warning: {warning}; review explicit budgets before serving");
    }
    crate::process_memory::avoid_huge_pages(loaded.config.memory.limit.0);
    if let Some(warning) = config::small_memory_warning(&loaded) {
        eprintln!("{warning}");
    }
    let mut credentials = Credentials::load(&loaded.config)?;
    let memory_pressure = crate::memory_pressure::PressureGuard::shared();
    eprintln!(
        "memory pressure admission: {:?} {:?} (sampled cgroup usage; not an RSS ceiling)",
        memory_pressure.status(),
        memory_pressure.usage(),
    );
    let cluster_config = cluster_config
        .map(crate::cluster::ClusterConfig::load)
        .transpose()?;
    if cluster_config.is_some() && loaded.config.server.request_ledger {
        return Err("experimental request ledger is standalone only".into());
    }
    let standby_config = standby_config
        .map(crate::standby::StandbyConfig::load)
        .transpose()?;
    if standby_config.is_some() && (cluster_config.is_some() || loaded.config.server.request_ledger)
    {
        return Err("a standby copies a standalone server without the request ledger".into());
    }
    let (paired, data_dir) = (
        standby_config.is_some(),
        loaded.config.server.data_dir.clone(),
    );
    let protected = matches!(credentials.auth, AuthMode::Required(_));
    let max_message = usize::try_from(loaded.config.server.max_message.0)
        .map_err(|_| "server.max_message exceeds platform address size")?;
    let max_decoded_message = usize::try_from(loaded.config.server.max_decoded_message.0)
        .map_err(|_| "server.max_decoded_message exceeds platform address size")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        // A statement holds a thread while it runs or waits for memory; the COMMIT that
        // frees the memory must still find one.
        .max_blocking_threads(loaded.config.server.max_connections.max(448) + 64)
        .build()
        .map_err(|e| format!("cannot start server runtime: {e}"))?;
    let grace = std::time::Duration::from_millis(loaded.config.server.shutdown_grace_ms);
    let mut log = None;
    let started_log = &mut log;
    let result = runtime.block_on(async move {
        // Bind before opening the stores, so a port conflict does not leave a
        // partly initialized server that appears to be accepting queries.
        let listener = TcpListener::bind(&loaded.config.server.listen)
            .await
            .map_err(|e| format!("cannot bind {}: {e}", loaded.config.server.listen))?;
        let address = listener.local_addr().map_err(|e| e.to_string())?;
        let metrics = match loaded.config.server.metrics_listen.as_str() {
            "" => None,
            at => Some(TcpListener::bind(at).await.map_err(|e| format!("cannot bind server.metrics_listen {at}: {e}"))?),
        };
        validate_listener_security(address, protected, allow_unauthenticated_remote)?;
        let data_dir = &loaded.config.server.data_dir;
        // A standby starts empty.
        let copies = |c: &crate::standby::StandbyConfig| c.role == crate::standby::Role::Standby;
        if refuse_empty && !standby_config.as_ref().is_some_and(copies) {
            has_default(data_dir, &loaded.config.server.default_database)?;
        }
        let audit = loaded
            .config
            .audit
            .options(&loaded.config.server.default_database)
            .map(|options| brainwire_bolt::audit::Log::start(options).map(Arc::new))
            .transpose()?;
        *started_log = audit.clone();
        credentials.watch(audit.clone())?;
        let Credentials { auth, tls, .. } = credentials;
        // Unknown on other systems: neither released nor kept.
        let free_bytes = || brainwire_store::db::volume_bytes(data_dir).map(|(free, _)| free);
        disk_reserve::release(data_dir, free_bytes());
        let copies = match &standby_config {
            Some(standby) if standby.role == crate::standby::Role::Standby => {
                let stop = termination().map_err(|e| format!("cannot install signal handlers: {e}"))?;
                let listener = (listener, metrics);
                serve_standby(&loaded.config, standby, listener, (auth, tls, audit), stop, grace).await?;
                return Ok(None);
            }
            Some(standby) => {
                let pair = crate::standby::prepare(data_dir, standby).await?;
                let at = standby.listen.ok_or("standby configuration: no `listen`")?;
                let link = TcpListener::bind(at).await.map_err(|e| format!("cannot bind {at} for the standby: {e}"))?;
                Some((standby, pair, link))
            }
            None => None,
        };
        let (replica, databases) = if let Some(cluster) = &cluster_config {
            let peer_listener = TcpListener::bind(&cluster.listen).await.map_err(|_| "cannot bind private peer listener")?;
            let (replica, databases) = crate::cluster::Replica::start(&loaded.config, cluster, peer_listener).await?;
            (Some(replica), databases)
        } else {
            let databases = Arc::new(Databases::open_for_standby(
                &loaded.config,
                copies.as_ref().map(|(standby, ..)| (standby.retention_secs, standby.min_free.0)),
            )?);
            databases.start_index_workers();
            (None, databases)
        };
        if let Err(e) = disk_reserve::keep(data_dir, free_bytes()) {
            eprintln!("warning: cannot keep the disk reserve: {e}");
        }
        brainwire_cypher::limit_query_text(
            usize::try_from(loaded.config.server.max_query_text.0).unwrap_or(usize::MAX),
        );
        if loaded.config.server.query_spill_mib > 0 {
            brainwire_cypher::configure_spill(
                loaded.config.server.data_dir.join(".spill").join("query"),
                loaded.config.server.query_spill_mib << 20,
            )
            .map_err(|e| {
                format!(
                    "cannot prepare the query spill directory in {}: {e} (the data directory \
                     must be writable by the server's user; the image runs as UID 10001)",
                    loaded.config.server.data_dir.display()
                )
            })?;
        }
        databases
            .query_pool()
            .set_admission_wait(std::time::Duration::from_millis(
                loaded.config.server.admission_wait_ms,
            ));
        crate::housekeeping::start(&databases);
        warm_up(&databases);
        if !crate::process_memory::init_allocator() {
            eprintln!("warning: allocator background decay unavailable; idle memory returns only on activity");
        }
        let cgroup = crate::memory_pressure::CgroupQueryHeadroom::start()
            .map_err(|error| format!("cannot start cgroup memory sampler: {error}"))?;
        let shared_admission = if loaded.config.memory.limit.0 > 0 {
            let memory = crate::process_memory::ProcessMemory::new(loaded.config.memory.limit.0);
            crate::process_memory::install(Arc::clone(&memory));
            let ceiling = Arc::clone(&memory);
            let admission = brainwire_core::admission::MemoryAdmission::new(Arc::new(move || ceiling.headroom()));
            databases.query_pool().set_shared_admission(Arc::clone(&admission));
            let ceiling = Arc::clone(&memory);
            databases.query_pool().set_process_headroom(move || {
                cgroup.as_ref().map_or(usize::MAX, |sample| sample.bytes()).min(ceiling.headroom())
            });
            databases.query_pool().set_process_memory(
                usize::try_from(loaded.config.memory.limit.0).unwrap_or(usize::MAX),
                || crate::process_memory::resident_bytes().and_then(|rss| usize::try_from(rss).ok()),
            );
            let ledger = Arc::clone(&admission);
            // The sampler must not keep databases open during graceful shutdown.
            let observed = Arc::downgrade(&databases);
            let relieved = Arc::downgrade(&databases);
            memory.start(move || {
                let Some(databases) = observed.upgrade() else {
                    return "databases=closed".to_owned();
                };
                let (cache, memtables) = databases.memory_usage();
                let query = databases.query_pool().usage();
                format!(
                    "cache={cache} memtables={memtables} bulk={} query_reserved={} query_rejections={} query_waits={} query_waits_refused={}",
                    databases.bulk().held().0, query.reserved_bytes, query.rejections, query.waits, query.waits_refused
                )
            }, |relieving| crate::memory_pressure::PressureGuard::shared().excess(relieving),
            move |excess| {
                let Some(databases) = relieved.upgrade() else { return };
                match excess {
                    Some(excess) => {
                        databases.bulk().relieve();
                        let before = databases.resources().shed_bytes();
                        let shed = usize::try_from(excess).unwrap_or(usize::MAX);
                        let capacity = databases.resources().shed_cache(shed);
                        if databases.resources().shed_bytes() != before { eprintln!("brainwire memory: process near memory.limit or cgroup near its limit; block cache capacity lowered to {capacity} to give memory back"); }
                    }
                    None => {
                        if databases.resources().shed_bytes() > 0 {
                            databases.resources().restore_cache();
                            if databases.resources().shed_bytes() == 0 {
                                eprintln!("brainwire memory: pressure cleared; block cache capacity restored");
                            }
                        }
                    }
                }
            }, move || ledger.take_shortage());
            Some(admission)
        } else {
            if let Some(cgroup) = cgroup {
                databases.query_pool().set_process_headroom(move || cgroup.bytes());
            }
            None
        };
        let copies = copies
            .map(|(config, pair, link)| {
                let policy = loaded.config.server.auth_file.clone();
                crate::standby::Primary::start(config, link, &databases, (data_dir, policy), pair)
            })
            .transpose()?;
        if let Some(listener) = metrics {
            start_metrics(listener, crate::metrics::Source {
                databases: Arc::downgrade(&databases),
                data_dir: data_dir.clone(),
                max_connections: loaded.config.server.max_connections,
                memory_limit: loaded.config.memory.limit.0,
                started: std::time::Instant::now(),
                audit: audit.clone(),
                standby: copies.clone().map(crate::standby::Side::Primary),
            })?;
        }
        // Registered after the stores open, so a signal during recovery still
        // stops at once (crash-safe), and before the first accept.
        let stop = termination().map_err(|e| format!("cannot install signal handlers: {e}"))?;
        let stop = crate::standby::stop_or_replaced(stop, copies);
        let leaving = replica.clone();
        let stop = async move {
            stop.await;
            if let Some(replica) = leaving {
                replica.hand_over().await;
            }
        };
        let stores = Arc::clone(&databases);
        let default_name = loaded.config.server.default_database.clone();
        println!(
            "brainwire serve {} transport={} databases={:?} cache={} memtables={} query={} ingress={} limit={} (query reservations refused near the process RSS limit)",
            listener.local_addr().map_err(|e| e.to_string())?,
            if tls.is_some() { "tls" } else { "plaintext" },
            databases.names(),
            loaded.config.memory.cache,
            loaded.config.memory.memtables,
            loaded.config.memory.query,
            loaded.config.memory.ingress,
            loaded.config.memory.limit,
        );
        let open = brainwire_bolt::server::serve_with_listener_options(
            listener,
            move || {
                if let Some(replica) = &replica {
                    DbEngine::new_replicated(Arc::clone(&databases), default_name.clone(), Arc::clone(replica))
                } else if protected {
                    DbEngine::new_protected(Arc::clone(&databases), default_name.clone())
                } else {
                    DbEngine::new(Arc::clone(&databases), default_name.clone())
                }
            },
            brainwire_bolt::server::ConnectionLimits {
                max_message_bytes: max_message,
                max_decoded_message_bytes: max_decoded_message,
                ingress_memory_bytes: usize::try_from(loaded.config.memory.ingress.0).map_err(|_| "memory.ingress exceeds platform address size")?,
                io_timeout: std::time::Duration::from_millis(loaded.config.server.io_timeout_ms),
                max_connections: loaded.config.server.max_connections,
                ..Default::default()
            },
            auth,
            stop,
            grace,
            brainwire_bolt::server::ListenerOptions {
                ledger: shared_admission,
                tls,
                ingress_wait: std::time::Duration::from_millis(loaded.config.server.admission_wait_ms),
                audit,
                proxies: loaded.config.server.proxy_protocol_from.clone(),
                max_connections_per_peer: loaded.config.server.max_connections_per_peer,
            },
        )
        .await
        .map_err(|e| format!("Bolt server stopped: {e}"))?;
        Ok::<_, String>(Some((open, stores)))
    });
    // Sessions that did not end roll back when their tasks drop; an engine call
    // that did not hear its cancellation is not awaited past this bound.
    runtime.shutdown_timeout(std::time::Duration::from_secs(1));
    if let Some(log) = log {
        log.stop();
    }
    let Some((open, stores)) = result? else {
        return Ok(());
    };
    // Said before the stores close: that may end the process on the spot.
    if open > 0 {
        eprintln!(
            "brainwire: {open} session(s) did not end within {} s after the shutdown grace of {} ms; \
             their clients do not know how their last request ended",
            brainwire_bolt::server::LAST_CALL.as_secs(),
            grace.as_millis()
        );
    }
    close_stores(stores);
    if paired {
        // The other server was promoted: this one did not stop because it was told to.
        crate::standby::refuse_standby_directory(&data_dir)?;
    }
    if open > 0 {
        return Err("the shutdown left work without an answer".into());
    }
    eprintln!("brainwire: drained; all sessions closed");
    Ok(())
}

fn start_metrics(listener: TcpListener, source: crate::metrics::Source) -> Result<(), String> {
    let at = listener.local_addr().map_err(|e| e.to_string())?;
    let warning = if at.ip().is_loopback() {
        ""
    } else {
        "; it has no login, keep it on a private network"
    };
    eprintln!("brainwire: metrics at http://{at}/metrics{warning}");
    tokio::spawn(crate::metrics::serve(listener, source));
    Ok(())
}

/// Clients can log in to a standby, so that a health probe finds it alive, and nothing more.
struct NoQueries;

impl NoQueries {
    fn refuse<T>() -> Result<T, brainwire_bolt::session::EngineError> {
        Err(brainwire_bolt::session::EngineError {
            code: "Neo.TransientError.General.DatabaseUnavailable".into(),
            message: "this server is a standby and answers no queries; use the primary".into(),
        })
    }
}

impl brainwire_bolt::session::QueryEngine for NoQueries {
    fn set_access(
        &mut self,
        _: brainwire_bolt::auth::AccessContext,
    ) -> Result<(), brainwire_bolt::session::EngineError> {
        Ok(())
    }
    fn begin(&mut self, _: Option<&str>) -> Result<(), brainwire_bolt::session::EngineError> {
        Self::refuse()
    }
    fn begin_with_timeout(
        &mut self,
        _: Option<&str>,
        _: bool,
        _: Option<&str>,
        _: Option<brainwire_core::acl::ReadVisibility>,
        _: Option<std::time::Duration>,
    ) -> Result<(), brainwire_bolt::session::EngineError> {
        Self::refuse()
    }
    fn route(
        &mut self,
        _: Option<&str>,
    ) -> Result<brainwire_bolt::session::Route, brainwire_bolt::session::EngineError> {
        Self::refuse()
    }
    fn commit(&mut self) -> Result<Option<String>, brainwire_bolt::session::EngineError> {
        Self::refuse()
    }
    fn abort(&mut self) -> Result<(), brainwire_bolt::session::EngineError> {
        Ok(())
    }
    fn run(
        &mut self,
        _: Option<&str>,
        _: &str,
        _: &brainwire_bolt::packstream::PackValue,
    ) -> Result<brainwire_bolt::session::QueryResult, brainwire_bolt::session::EngineError> {
        Self::refuse()
    }
}

/// The other half of `serve`: no graph is opened as a database.
async fn serve_standby(
    config: &config::Config,
    standby: &crate::standby::StandbyConfig,
    (listener, metrics): (TcpListener, Option<TcpListener>),
    (auth, tls, audit): (
        AuthMode,
        Option<tokio_rustls::TlsAcceptor>,
        Option<Arc<brainwire_bolt::audit::Log>>,
    ),
    stop: impl std::future::Future<Output = ()>,
    grace: std::time::Duration,
) -> Result<(), String> {
    let data_dir = &config.server.data_dir;
    let resources = crate::databases::resources(config)?;
    let copies = crate::standby::Standby::start(standby, data_dir, resources)?;
    if let Some(listener) = metrics {
        let source = crate::metrics::Source {
            databases: std::sync::Weak::new(),
            data_dir: data_dir.clone(),
            max_connections: config.server.max_connections,
            memory_limit: config.memory.limit.0,
            started: std::time::Instant::now(),
            audit: audit.clone(),
            standby: Some(crate::standby::Side::Standby(Arc::downgrade(
                &copies.shared,
            ))),
        };
        start_metrics(listener, source)?;
    }
    let at = listener.local_addr().map_err(|e| e.to_string())?;
    println!("brainwire serve {at} as the standby of {}", standby.peer);
    let served = brainwire_bolt::server::serve_with_listener_options(
        listener,
        || NoQueries,
        brainwire_bolt::server::ConnectionLimits {
            max_connections: config.server.max_connections,
            ..Default::default()
        },
        auth,
        stop,
        grace,
        brainwire_bolt::server::ListenerOptions {
            ledger: None,
            tls,
            ingress_wait: std::time::Duration::from_millis(config.server.admission_wait_ms),
            audit,
            proxies: config.server.proxy_protocol_from.clone(),
            max_connections_per_peer: config.server.max_connections_per_peer,
        },
    )
    .await;
    if !copies.stop().await {
        eprintln!("brainwire: a copy still works; exiting without closing it (what it holds is already synced)");
        // SAFETY: as in `close_stores`.
        unsafe { libc::_exit(1) }
    }
    served
        .map(drop)
        .map_err(|e| format!("Bolt server stopped: {e}"))
}

/// Reads the table files once, in the background, so the first queries after a start find them
/// in the file cache of the system. At most the size of the block cache: a larger graph is not
/// read whole, and the pages are the first thing the system gives back.
fn warm_up(databases: &Databases) {
    let mut files: Vec<_> = databases
        .names()
        .iter()
        .filter_map(|name| databases.get(name)?.table_files().ok())
        .flatten()
        .collect();
    files.sort_by_key(|(_, size)| *size);
    let mut left = databases.resources().cache_bytes() as u64;
    let read = move || {
        for (path, size) in files {
            if size > left {
                break;
            }
            left -= size;
            // A file a compaction has just replaced is not missed.
            if let Ok(mut file) = std::fs::File::open(path) {
                let _ = std::io::copy(&mut file, &mut std::io::sink());
            }
        }
    };
    let _ = std::thread::Builder::new()
        .name("brainwire-warm-up".into())
        .spawn(read);
}

/// `--refuse-empty`: a disk that lost its graphs, or was not mounted, would otherwise be served
/// as a new, empty database that looks healthy.
fn has_default(data_dir: &Path, name: &str) -> Result<(), String> {
    if data_dir.join(name).join("CURRENT").is_file() {
        return Ok(());
    }
    Err(format!(
        "refusing to start: {} holds no graph named {name}. Check that the data disk is mounted, \
         restore a backup, or start once without --refuse-empty to create it",
        data_dir.display()
    ))
}

/// Engine worker threads release their store handles after their sessions
/// end. Close RocksDB on this thread before `exit()` runs C++ static
/// destructors: a store closing concurrently with them aborts the process.
fn close_stores(stores: Arc<Databases>) {
    // A running housekeeping pass stops at its next step and lets the stores go.
    stores.housekeeping().stop();
    // ponytail: fixed bound; a running engine call honours query_timeout_ms cooperatively.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while Arc::strong_count(&stores) > 1 {
        if std::time::Instant::now() >= deadline {
            eprintln!("brainwire: a running engine call still holds the stores; exiting without closing them (acknowledged commits are already synced)");
            // SAFETY: `_exit` skips destructors, as the previous abrupt
            // termination did; no Rust or RocksDB state is touched afterwards.
            unsafe { libc::_exit(1) }
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(stores);
}

/// The first SIGTERM or SIGINT starts the drain. A further signal keeps the
/// handler installed, so forced stop is SIGKILL (the orchestrator's default).
fn termination() -> std::io::Result<impl std::future::Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        eprintln!("brainwire: shutdown requested; draining sessions");
    })
}

fn validate_listener_security(
    address: SocketAddr,
    protected: bool,
    allow_unauthenticated_remote: bool,
) -> Result<(), String> {
    if address.ip().is_loopback() || protected || allow_unauthenticated_remote {
        return Ok(());
    }
    Err("refusing unauthenticated non-loopback Bolt listener; configure server.auth_file or explicitly opt in with --allow-unauthenticated-remote on an isolated development network".into())
}

#[cfg(test)]
#[path = "query_pressure_bolt_test.rs"]
mod query_pressure_bolt_test;

#[cfg(test)]
mod tests {
    use super::validate_listener_security;
    use std::net::SocketAddr;

    fn address(value: &str) -> SocketAddr {
        value.parse().unwrap()
    }

    #[test]
    fn unauthenticated_listeners_are_loopback_only_by_default() {
        assert!(validate_listener_security(address("127.0.0.1:7687"), false, false).is_ok());
        assert!(validate_listener_security(address("[::1]:7687"), false, false).is_ok());
        assert!(validate_listener_security(address("0.0.0.0:7687"), false, false).is_err());
        assert!(validate_listener_security(address("[::]:7687"), false, false).is_err());
        assert!(validate_listener_security(address("192.0.2.10:7687"), false, false).is_err());
    }

    #[test]
    fn remote_listener_requires_auth_or_clear_development_opt_in() {
        assert!(validate_listener_security(address("0.0.0.0:7687"), true, false).is_ok());
        assert!(validate_listener_security(address("0.0.0.0:7687"), false, true).is_ok());
    }
}
