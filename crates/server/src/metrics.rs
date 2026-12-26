//! `server.metrics_listen`: `GET /metrics` in the Prometheus text format, for a monitor on a
//! private network. It has no login, so it gives numbers only.
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::databases::Databases;

const MAX_REQUEST: usize = 8 << 10;
const MAX_CONNECTIONS: usize = 8;
const TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct Source {
    /// Not kept open by a scrape during shutdown.
    pub databases: Weak<Databases>,
    pub data_dir: PathBuf,
    pub max_connections: usize,
    pub memory_limit: u64,
    pub started: Instant,
    pub audit: Option<Arc<brainwire_bolt::audit::Log>>,
    pub standby: Option<crate::standby::Side>,
}

pub(crate) async fn serve(listener: TcpListener, source: Source) {
    let source = Arc::new(source);
    let places = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            // Out of file descriptors, most likely: not a reason to spin.
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
            continue;
        };
        let source = Arc::clone(&source);
        tokio::spawn(async move {
            let _place = place;
            let _ = tokio::time::timeout(TIMEOUT, answer(stream, source)).await;
        });
    }
}

async fn answer(mut stream: TcpStream, source: Arc<Source>) -> std::io::Result<()> {
    let mut request = Vec::with_capacity(512);
    while !request.windows(4).any(|end| end == b"\r\n\r\n") {
        if request.len() >= MAX_REQUEST || stream.read_buf(&mut request).await? == 0 {
            return Ok(());
        }
    }
    let line = request.split(|b| *b == b'\r').next().unwrap_or_default();
    let mut words = line.split(|b| *b == b' ');
    let (method, path) = (words.next(), words.next().unwrap_or_default());
    let path = path.split(|b| *b == b'?').next().unwrap_or_default();
    let (status, body) = if method != Some(b"GET") {
        ("405 Method Not Allowed", String::new())
    } else if path != b"/metrics" {
        ("404 Not Found", String::new())
    } else {
        // Reads files and RocksDB properties.
        match tokio::task::spawn_blocking(move || render(&source)).await {
            Ok(body) => ("200 OK", body),
            Err(_) => ("500 Internal Server Error", String::new()),
        }
    };
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body.as_bytes()).await?;
    stream.shutdown().await
}

fn render(source: &Source) -> String {
    let mut out = String::new();
    let mut metric = |name: &str, kind: &str, help: &str, values: &[(&str, f64)]| {
        let _ = writeln!(
            out,
            "# HELP brainwire_{name} {help}\n# TYPE brainwire_{name} {kind}"
        );
        for (labels, value) in values {
            let _ = writeln!(out, "brainwire_{name}{labels} {value}");
        }
    };
    let one = |value: u64| [("", value as f64)];
    let version = format!("{{version=\"{}\"}}", env!("CARGO_PKG_VERSION"));
    metric(
        "info",
        "gauge",
        "The release that runs.",
        &[(&version, 1.0)],
    );
    metric(
        "uptime_seconds",
        "gauge",
        "Time since the start.",
        &[("", source.started.elapsed().as_secs_f64())],
    );

    let bolt = brainwire_bolt::metrics::snapshot();
    metric(
        "connections_open",
        "gauge",
        "Bolt connections open now.",
        &one(bolt.connections_open),
    );
    metric(
        "connections_max",
        "gauge",
        "The limit, server.max_connections.",
        &one(source.max_connections as u64),
    );
    metric(
        "connections_refused_total",
        "counter",
        "Connections turned away at the limit.",
        &one(bolt.connections_refused),
    );
    let reasons =
        brainwire_bolt::metrics::Closed::ALL.map(|(_, reason)| format!("{{reason=\"{reason}\"}}"));
    let closed: Vec<_> = reasons
        .iter()
        .zip(bolt.connections_closed)
        .map(|(reason, count)| (reason.as_str(), count as f64))
        .collect();
    metric(
        "connections_closed_total",
        "counter",
        "Connections that ended, by who or what ended them. Those turned away at the limit are not here.",
        &closed,
    );
    if let Some(expires) = crate::credentials::certificate_expires() {
        metric(
            "tls_certificate_expiry_timestamp_seconds",
            "gauge",
            "When the TLS certificate in force expires, in seconds since 1970.",
            &one(expires),
        );
    }
    metric(
        "logins_refused_total",
        "counter",
        "Logins with a wrong name or password.",
        &one(bolt.logins_refused),
    );
    metric(
        "failures_total",
        "counter",
        "Requests that failed. client: the query; transient: worth a retry; database: a fault of the server.",
        &[
            ("{class=\"client\"}", bolt.client_errors as f64),
            ("{class=\"transient\"}", bolt.transient_errors as f64),
            ("{class=\"database\"}", bolt.database_errors as f64),
        ],
    );

    metric(
        "threads_refused_total",
        "counter",
        "Threads the system did not start. Their requests failed and can be tried again.",
        &one(brainwire_core::threads::refused_total()),
    );

    if let Some(audit) = &source.audit {
        let counts = audit.counts();
        metric(
            "audit_lines_total",
            "counter",
            "Lines written to the audit log.",
            &one(counts.written),
        );
        metric(
            "audit_lines_lost_total",
            "counter",
            "Lines the audit log lost. queue: more came than it could write; disk: the file could not be written.",
            &[
                ("{reason=\"queue\"}", counts.lost_queue as f64),
                ("{reason=\"disk\"}", counts.lost_disk as f64),
            ],
        );
    }

    if let Some(databases) = source.databases.upgrade() {
        metric(
            "graphs",
            "gauge",
            "Graphs in service.",
            &one(databases.names().len() as u64),
        );
        metric(
            "graphs_damaged",
            "gauge",
            "Graphs on disk that could not be opened.",
            &one(databases.damaged().len() as u64),
        );
        let (cache, memtables) = databases.memory_usage();
        metric(
            "cache_bytes",
            "gauge",
            "Block cache in use.",
            &one(cache as u64),
        );
        metric(
            "memtable_bytes",
            "gauge",
            "Writes held in memory, already in the log.",
            &one(memtables as u64),
        );
        let query = databases.query_pool().usage();
        metric(
            "query_memory_bytes",
            "gauge",
            "Memory queries reserve now.",
            &one(query.reserved_bytes as u64),
        );
        metric(
            "query_memory_limit_bytes",
            "gauge",
            "The budget, memory.query.",
            &one(query.limit_bytes as u64),
        );
        metric(
            "queries_waiting",
            "gauge",
            "Queries that wait for memory now.",
            &one(query.waiting as u64),
        );
        metric(
            "query_memory_refusals_total",
            "counter",
            "Requests for query memory that were refused.",
            &one(query.rejections as u64),
        );
    }

    if let Some(status) = source.standby.as_ref().and_then(|side| side.status()) {
        let now = status.written_ms;
        metric(
            "standby_connected",
            "gauge",
            "1 while the primary and its standby talk.",
            &one(status.connected.into()),
        );
        if let Some(contact) = status.contact_ms {
            metric(
                "standby_last_contact_seconds",
                "gauge",
                "Time since the other side last answered or asked.",
                &[("", now.saturating_sub(contact) as f64 / 1e3)],
            );
        }
        metric(
            "standby_copies_total",
            "counter",
            "Whole copies of a graph made since the start.",
            &one(status.seeds),
        );
        if status.role == Some(crate::standby::Role::Standby) {
            let states = ["following", "copying", "waiting", "failing"].map(|state| {
                let count = status.graphs.values().filter(|g| g.state == state).count();
                (format!("{{state=\"{state}\"}}"), count as f64)
            });
            metric(
                "standby_graphs",
                "gauge",
                "Graphs by what their copy does.",
                &states
                    .each_ref()
                    .map(|(labels, count)| (labels.as_str(), *count)),
            );
            let behind = status.graphs.values().map(|g| g.behind()).max();
            metric(
                "standby_lag_operations",
                "gauge",
                "Operations the copy furthest behind lacks.",
                &one(behind.unwrap_or(0)),
            );
            // A graph that was never whole here has no age; it counts as `copying` or `failing`.
            let lag = status.graphs.values().filter_map(|g| g.lag_seconds(now));
            metric(
                "standby_lag_seconds",
                "gauge",
                "Age of the oldest copy: what the primary committed before is in every copy.",
                &[("", lag.fold(0.0, f64::max))],
            );
            metric(
                "standby_checked_bytes_total",
                "counter",
                "Content compared with the primary's.",
                &one(status.checked_bytes),
            );
            metric(
                "standby_differences_total",
                "counter",
                "Copies found to differ from the primary. Any is a reason to look at both disks.",
                &one(status.mismatches),
            );
        }
    }

    if let Some(resident) = crate::process_memory::resident_bytes() {
        metric(
            "memory_resident_bytes",
            "gauge",
            "Memory of the process.",
            &one(resident),
        );
    }
    metric(
        "memory_limit_bytes",
        "gauge",
        "The ceiling, memory.limit; 0 is none.",
        &one(source.memory_limit),
    );
    if let Some((free, total)) = brainwire_store::db::volume_bytes(&source.data_dir) {
        metric(
            "disk_free_bytes",
            "gauge",
            "Free space of the data volume.",
            &one(free),
        );
        metric(
            "disk_total_bytes",
            "gauge",
            "Size of the data volume.",
            &one(total),
        );
    }

    let name = "brainwire_statement_seconds";
    let _ = writeln!(
        out,
        "# HELP {name} Time the server worked on each finished statement, without the time its client took to read.\n# TYPE {name} histogram"
    );
    let mut count = 0;
    let bounds = brainwire_bolt::metrics::BUCKETS_MS
        .iter()
        .map(|ms| (*ms as f64 / 1e3).to_string())
        .chain(["+Inf".into()]);
    for (bound, n) in bounds.zip(bolt.statements) {
        count += n;
        let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {count}");
    }
    let sum = bolt.statement_time.as_secs_f64();
    let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {count}");
    out
}
