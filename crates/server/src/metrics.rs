//! `server.metrics_listen`: `GET /metrics` in the Prometheus text format, for a monitor on a
//! private network. It has no login, so it gives numbers only.
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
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
    let resident = crate::process_memory::resident_bytes();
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
        let resources = databases.resources();
        let (pinned, records) = resources.pinned_and_records();
        let (bulk, bulk_sessions) = databases.bulk().held();
        let parts = [
            (
                "{part=\"blocks\"}",
                cache.saturating_sub(memtables + records) as f64,
            ),
            ("{part=\"records\"}", records as f64),
            ("{part=\"memtables\"}", memtables as f64),
            ("{part=\"queries\"}", query.reserved_bytes as f64),
            ("{part=\"messages\"}", bolt.message_bytes as f64),
            ("{part=\"scans\"}", resources.readahead_bytes() as f64),
            ("{part=\"bulk_load\"}", bulk as f64),
        ];
        metric(
            "memory_part_bytes",
            "gauge",
            "Memory by who holds it. blocks, records and memtables share memory.cache; queries reserve what they may use.",
            &parts,
        );
        if let Some(resident) = resident {
            let known: f64 = parts.iter().map(|(_, bytes)| bytes).sum();
            metric(
                "memory_unaccounted_bytes",
                "gauge",
                "Resident memory over the sum of the parts: threads, open files, the allocator. 0 when queries reserve more than they use.",
                &[("", (resident as f64 - known).max(0.0))],
            );
        }
        metric(
            "cache_pinned_bytes",
            "gauge",
            "The part of the block cache that running reads hold.",
            &one(pinned as u64),
        );
        let reads = resources.block_reads();
        let reads: Vec<_> = reads
            .iter()
            .flat_map(|r| {
                [("cache", r.hits), ("disk", r.misses)].map(|(from, n)| (r.kind, from, n))
            })
            .map(|(kind, from, n)| (format!("{{kind=\"{kind}\",from=\"{from}\"}}"), n as f64))
            .collect();
        let reads: Vec<_> = reads.iter().map(|(l, n)| (l.as_str(), *n)).collect();
        metric(
            "block_reads_total",
            "counter",
            "Blocks read, from the cache or from disk, by kind. Long scans read past the cache and are not counted.",
            &reads,
        );
        metric(
            "bulk_sessions",
            "gauge",
            "Bulk loads open now.",
            &one(bulk_sessions as u64),
        );
        metric(
            "bulk_early_flushes_total",
            "counter",
            "Times a bulk load wrote its rows to disk early because memory was short.",
            &one(databases.bulk().early_flushes.load(Relaxed)),
        );
        // Over every graph in service: the fullest one, the sum, and how many are slowed.
        let (mut files, mut pending, mut slowed) = (0, 0, 0);
        for graph in databases
            .names()
            .iter()
            .filter_map(|name| databases.get(name))
        {
            let (at_level0, bytes, slow) = graph.write_backlog();
            files = files.max(at_level0);
            pending += bytes;
            slowed += u64::from(slow);
        }
        metric(
            "level0_files_max",
            "gauge",
            "Files that wait at level 0 in the fullest family of any graph. Writes slow down at 40 and stop at 64.",
            &one(files),
        );
        metric(
            "compaction_pending_bytes",
            "gauge",
            "Data that waits to be compacted, over every graph.",
            &one(pending),
        );
        metric(
            "graphs_writes_slowed",
            "gauge",
            "Graphs whose writes are slowed or stopped now because the disk does not keep up.",
            &one(slowed),
        );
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
        metric(
            "query_memory_waits_total",
            "counter",
            "Times a query waited for memory.",
            &one(query.waits as u64),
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

    metric(
        "messages_waiting",
        "gauge",
        "Messages of clients that wait for memory now.",
        &one(bolt.messages_waiting),
    );
    let refused: Vec<_> = brainwire_bolt::metrics::REASONS
        .iter()
        .chain(&["other"])
        .map(|reason| format!("{{reason=\"{reason}\"}}"))
        .collect();
    let refused: Vec<_> = refused
        .iter()
        .zip(bolt.memory_refused)
        .map(|(labels, n)| (labels.as_str(), n as f64))
        .collect();
    metric(
        "memory_refusals_total",
        "counter",
        "Requests refused for want of memory, by the reason the client got.",
        &refused,
    );
    metric(
        "query_spill_bytes",
        "gauge",
        "Bytes that sorts, groups and DISTINCT hold on disk now.",
        &one(brainwire_cypher::spill_bytes()),
    );
    metric(
        "query_spill_files_total",
        "counter",
        "Files they wrote.",
        &one(brainwire_cypher::spill_files_created()),
    );
    if let Some(bytes) = crate::process_memory::allocator_bytes() {
        let states = bytes.map(|(state, n)| (format!("{{state=\"{state}\"}}"), n as f64));
        let states: Vec<_> = states.iter().map(|(l, n)| (l.as_str(), *n)).collect();
        metric(
            "allocator_bytes",
            "gauge",
            "The allocator's view. allocated: in use; active: pages that hold it; resident: pages it keeps; retained: address space only.",
            &states,
        );
    }
    if let Some(container) = crate::config::memory_defaults::container_memory() {
        metric(
            "container_memory_bytes",
            "gauge",
            "The container's view. used: everything it is charged for; file: file pages, which the kernel can take back; dirty: those still to be written.",
            &[
                ("{kind=\"used\"}", container.used as f64),
                ("{kind=\"file\"}", container.file as f64),
                ("{kind=\"dirty\"}", container.dirty as f64),
            ],
        );
        metric(
            "container_at_limit_total",
            "counter",
            "Times the container reached its limit and the kernel had to take pages back.",
            &one(container.at_limit),
        );
    }
    if let Some(resident) = resident {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Every number an operator needs to say who holds the memory is there, with no name in it.
    #[test]
    fn the_page_tells_who_holds_the_memory_and_names_nobody() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().to_path_buf();
        let databases = Arc::new(Databases::open_all(&config).unwrap());
        let db = databases.create("private-name").unwrap();
        let mapping =
            r#"{"version":"1","nodes":[{"label":"Secret","properties":["name"]}],"edges":[]}"#;
        db.apply_ontology(&serde_json::from_str(mapping).unwrap())
            .unwrap();
        let begin = || brainwire_cypher::QueryTransaction::begin(&db).unwrap();
        let mut tx = begin();
        tx.run(
            "UNWIND range(1, 2000) AS i CREATE (:Secret {entity_id: toString(i)})",
            &Default::default(),
        )
        .unwrap();
        tx.commit().unwrap();
        db.flush_all().unwrap();
        for _ in 0..2 {
            begin()
                .run(
                    "MATCH (n:Secret) RETURN count(n.entity_id)",
                    &Default::default(),
                )
                .unwrap();
        }
        let page = render(&Source {
            databases: Arc::downgrade(&databases),
            data_dir: dir.path().into(),
            max_connections: 1,
            memory_limit: 1 << 30,
            started: Instant::now(),
            audit: None,
            standby: None,
        });
        let value = |name: &str| -> f64 {
            page.lines()
                .find_map(|line| line.strip_prefix(&format!("brainwire_{name} ")))
                .unwrap_or_else(|| panic!("no {name} in {page}"))
                .parse()
                .unwrap()
        };
        let parts = [
            "blocks",
            "records",
            "memtables",
            "queries",
            "messages",
            "scans",
            "bulk_load",
        ];
        let known: f64 = parts
            .iter()
            .map(|p| value(&format!("memory_part_bytes{{part=\"{p}\"}}")))
            .sum();
        assert!(known > 0.0);
        let resident = value("memory_resident_bytes");
        let rest = value("memory_unaccounted_bytes");
        assert!(
            (resident - known - rest).abs() < 1.0 || rest == 0.0,
            "{page}"
        );
        assert!(
            value("block_reads_total{kind=\"data\",from=\"cache\"}") > 0.0,
            "{page}"
        );
        for reason in brainwire_bolt::metrics::REASONS {
            value(&format!("memory_refusals_total{{reason=\"{reason}\"}}"));
        }
        for name in [
            "query_spill_bytes",
            "level0_files_max",
            "graphs_writes_slowed",
            "bulk_sessions",
        ] {
            value(name);
        }
        for private in ["private-name", "Secret", "entity_id"] {
            assert!(!page.contains(private), "{private}");
        }
    }
}
