//! Built-in housekeeping (docs/guides/housekeeping.md): one low-priority background thread
//! that keeps the data directory clean. Each run, per database: flush the memtables of an
//! idle database (so the WAL a restart replays stays short), compact families full of
//! level-0 files or tombstones, and trim RocksDB info logs; then sweep virtual-graph cache
//! snapshots, spill files and the credentials of dropped virtual graphs. Every
//! `scan_interval_secs`: find (and repair) orphaned entries and report empty schema
//! declarations, dropping them after a grace period when `schema_prune` is on.
//!
//! A run holds the registry only while it works and checks for shutdown between steps; it
//! never takes a lock a query or a commit waits on. `dbms.housekeeping.*` (online_admin.rs)
//! report and trigger the same routines.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use brainwire_store::housekeeping::{OrphanReport, SchemaItem, ORPHAN_SCAN_CHUNK};

use crate::config::HousekeepingSection;
use crate::databases::Databases;

/// The routines, in the order `status` lists them.
pub(crate) const ROUTINES: [&str; 8] = [
    "flush",
    "compaction",
    "info_logs",
    "orphans",
    "schema",
    "vgraph_cache",
    "vgraph_spill",
    "vgraph_credentials",
];

/// What one routine did in its last run.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Routine {
    pub last_run: Option<u64>,
    pub items: u64,
    pub bytes: u64,
    pub detail: String,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Status {
    pub routines: BTreeMap<&'static str, Routine>,
    pub runs: u64,
    pub last_run: Option<u64>,
    pub last_millis: u64,
    pub next_run: Option<u64>,
    pub next_scan: Option<u64>,
    pub reclaimed_total: u64,
    pub last_error: Option<String>,
}

/// What a run remembers for the next one.
#[derive(Default)]
struct Memory {
    /// Each database's RocksDB sequence at the previous run: unchanged means idle.
    sequences: HashMap<String, u64>,
    /// `(graph, kind, name)` of each prunable empty declaration, and since when it is.
    empty_since: HashMap<(String, String, String), Instant>,
    last_scan: Option<Instant>,
    /// How long the last scan took: a huge store is scanned less often (`SCAN_SHARE`).
    scan_took: Duration,
    /// Each database's sequence when a scan last found every entry in order.
    clean_at: HashMap<String, u64>,
}

pub(crate) struct Housekeeping {
    config: HousekeepingSection,
    /// One run at a time (the background loop or a procedure).
    memory: Mutex<Memory>,
    status: Mutex<Status>,
    stop: AtomicBool,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20))
}

/// Scans take at most one part in this many of the time, however large the store is.
const SCAN_SHARE: u32 = 20;

/// The time from the end of one scan to the next: the setting, or longer after a long scan.
fn scan_interval(configured_secs: u64, took: Duration) -> Duration {
    Duration::from_secs(configured_secs).max(took * SCAN_SHARE)
}

/// What cannot wait for a scan of an hour: abandoned bulk sessions hold disk, and a store that
/// refuses commits for lack of space gets back what its WAL holds.
fn urgent(databases: &Databases) {
    databases.bulk().sweep();
    for name in databases.names() {
        if let Some(db) = databases.get(&name) {
            if db.low_disk().is_some() && db.wal_bytes() > 0 {
                if let Err(e) = db.flush_all() {
                    eprintln!("housekeeping: {name}: flush: {e}");
                }
            }
        }
    }
}

impl Housekeeping {
    pub(crate) fn new(config: HousekeepingSection) -> Self {
        Self {
            config,
            // The first full scan comes one interval after startup, not at once: a restart
            // loop must not rescan a huge store every time.
            memory: Mutex::new(Memory {
                last_scan: Some(Instant::now()),
                ..Memory::default()
            }),
            status: Mutex::default(),
            stop: AtomicBool::new(false),
        }
    }

    /// Ends the background loop and makes a running pass stop at its next step.
    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    pub(crate) fn status(&self) -> Status {
        self.status
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// One pass over every database; `scan` forces the full scans. Returns the status after it.
    pub(crate) fn run(&self, databases: &Databases, scan: bool) -> Status {
        let mut memory = self.memory.lock().unwrap_or_else(|p| p.into_inner());
        let started = Instant::now();
        let at = now();
        let forced = scan;
        let every = scan_interval(self.config.scan_interval_secs, memory.scan_took);
        let scan = forced
            || (self.config.scan_interval_secs > 0
                && memory.last_scan.is_none_or(|t| t.elapsed() >= every));
        let mut scanning = Duration::ZERO;
        let mut done: BTreeMap<&'static str, Routine> = BTreeMap::new();
        let mut errors = Vec::new();
        let mut note = |routine: &'static str, items: u64, bytes: u64, detail: String| {
            let r = done.entry(routine).or_default();
            r.last_run = Some(at);
            r.items += items;
            r.bytes += bytes;
            if !detail.is_empty() {
                if !r.detail.is_empty() {
                    r.detail.push_str("; ");
                }
                r.detail.push_str(&detail);
            }
        };
        for name in databases.names() {
            if self.stopping() {
                break;
            }
            let Some(db) = databases.get(&name) else {
                continue;
            };
            // Idle: nothing written since the previous run.
            let sequence = db.latest_sequence();
            let idle = memory.sequences.insert(name.clone(), sequence) == Some(sequence);
            // Commits are refused for lack of space, and the WAL and deleted rows hold some:
            // give it back without waiting for the writers that keep trying.
            let low = db.low_disk();
            let settle = idle || low.is_some();
            if settle && db.wal_bytes() > 0 {
                let before = db.wal_bytes();
                match db.flush_all() {
                    Ok(()) => {
                        let freed = before.saturating_sub(db.wal_bytes());
                        note("flush", 1, freed, format!("{name}: WAL {}", mib(before)));
                    }
                    Err(e) => errors.push(format!("{name}: flush: {e}")),
                }
            } else {
                note("flush", 0, 0, String::new());
            }
            if settle && !self.stopping() {
                let needs = db.compaction_needs(
                    self.config.compact_l0_files,
                    self.config.compact_tombstone_percent,
                );
                match needs {
                    Ok(needs) => {
                        note("compaction", 0, 0, String::new());
                        for need in needs {
                            if self.stopping() {
                                break;
                            }
                            let before = db.family_sst_bytes(&need.family).unwrap_or(0);
                            // A compaction writes the family anew before it deletes the old.
                            if db.low_disk().is_some_and(|free| before > free) {
                                errors.push(format!(
                                    "{name}: compaction: {} is larger than the free space",
                                    need.family
                                ));
                                continue;
                            }
                            match db.compact_family(&need.family) {
                                Ok(()) => {
                                    let after = db.family_sst_bytes(&need.family).unwrap_or(0);
                                    note(
                                        "compaction",
                                        1,
                                        before.saturating_sub(after),
                                        format!("{name}.{} ({})", need.family, need.reason),
                                    );
                                }
                                Err(e) => errors.push(format!("{name}: compaction: {e}")),
                            }
                        }
                    }
                    Err(e) => errors.push(format!("{name}: compaction: {e}")),
                }
            }
            let (files, bytes) = db.prune_info_logs(self.config.rocksdb_log_keep as usize);
            note("info_logs", files, bytes, String::new());
            if scan && !self.stopping() {
                let repair = self.config.orphan_repair && databases.maintenance_writes();
                let sequence = db.latest_sequence();
                if forced || memory.clean_at.get(&name) != Some(&sequence) {
                    let began = Instant::now();
                    let between_chunks = || {
                        urgent(databases);
                        self.stopping()
                    };
                    match db.find_orphans_chunked(repair, ORPHAN_SCAN_CHUNK, &between_chunks) {
                        Ok(r) => {
                            if r.found() == 0 && !self.stopping() {
                                memory.clean_at.insert(name.clone(), sequence);
                            }
                            note("orphans", r.found(), 0, orphan_detail(&name, &r));
                        }
                        Err(e) => errors.push(format!("{name}: orphans: {e}")),
                    }
                    scanning += began.elapsed();
                } else {
                    // Nothing was written since a scan found it in order.
                    note("orphans", 0, 0, String::new());
                }
                let protected = databases.hybrid_names(&name);
                match db.schema_report(&protected) {
                    Ok(items) => {
                        let pruned = self.prune_after_grace(
                            &mut memory,
                            databases,
                            &name,
                            &db,
                            &protected,
                            &items,
                        );
                        let empty = items.iter().filter(|i| i.kind != "index").count() as u64;
                        let mut detail = String::new();
                        if empty > 0 {
                            detail = format!("{name}: {empty} empty");
                        }
                        match pruned {
                            Ok(p) if !p.is_empty() => {
                                detail += &format!(", dropped {}", names(&p));
                            }
                            Ok(_) => {}
                            Err(e) => errors.push(format!("{name}: schema prune: {e}")),
                        }
                        note("schema", empty, 0, detail);
                    }
                    Err(e) => errors.push(format!("{name}: schema report: {e}")),
                }
            }
        }
        if scan {
            memory.last_scan = Some(Instant::now());
            memory.scan_took = scanning;
        }
        if !self.stopping() {
            for (routine, (items, bytes, detail)) in databases.sweep_virtual() {
                note(routine, items, bytes, detail);
            }
        }
        let millis = started.elapsed().as_millis() as u64;
        let mut status = self.status.lock().unwrap_or_else(|p| p.into_inner());
        let reclaimed: u64 = done.values().map(|r| r.bytes).sum();
        status.runs += 1;
        status.last_run = Some(at);
        status.last_millis = millis;
        status.reclaimed_total += reclaimed;
        status.next_run = self
            .config
            .enabled
            .then(|| now() + self.config.interval_secs);
        status.next_scan = (self.config.enabled && self.config.scan_interval_secs > 0).then(|| {
            memory.last_scan.map_or(now(), |t| {
                let every = scan_interval(self.config.scan_interval_secs, memory.scan_took);
                now() + every.saturating_sub(t.elapsed()).as_secs()
            })
        });
        status.last_error = (!errors.is_empty()).then(|| errors.join("; "));
        for (routine, r) in done {
            status.routines.insert(routine, r);
        }
        let summary: Vec<String> = status
            .routines
            .iter()
            .filter(|(_, r)| r.last_run == Some(at) && (r.items > 0 || r.bytes > 0))
            .map(|(k, r)| format!("{k}={}/{}", r.items, mib(r.bytes)))
            .collect();
        eprintln!(
            "housekeeping: run {} took {millis} ms{}; reclaimed {}{}{}",
            status.runs,
            if scan { " (with scan)" } else { "" },
            mib(reclaimed),
            if summary.is_empty() {
                String::new()
            } else {
                format!(" ({})", summary.join(", "))
            },
            status
                .last_error
                .as_ref()
                .map_or(String::new(), |e| format!("; errors: {e}")),
        );
        status.clone()
    }

    /// Tracks since when each prunable item is empty and, with `schema_prune`, drops those
    /// empty for the whole grace period.
    fn prune_after_grace(
        &self,
        memory: &mut Memory,
        databases: &Databases,
        graph: &str,
        db: &brainwire_store::db::Database,
        protected: &BTreeSet<String>,
        items: &[SchemaItem],
    ) -> Result<Vec<SchemaItem>, String> {
        let key = |i: &SchemaItem| (graph.to_string(), i.kind.to_string(), i.name.clone());
        let current: BTreeSet<_> = items.iter().filter(|i| i.prunable()).map(key).collect();
        memory
            .empty_since
            .retain(|k, _| k.0 != graph || current.contains(k));
        for k in &current {
            memory
                .empty_since
                .entry(k.clone())
                .or_insert_with(Instant::now);
        }
        if !self.config.schema_prune || !databases.maintenance_writes() {
            return Ok(vec![]);
        }
        let grace = Duration::from_secs(self.config.schema_prune_grace_secs);
        let due: BTreeSet<(String, String)> = memory
            .empty_since
            .iter()
            .filter(|(k, since)| k.0 == graph && since.elapsed() >= grace)
            .map(|(k, _)| (k.1.clone(), k.2.clone()))
            .collect();
        if due.is_empty() {
            return Ok(vec![]);
        }
        let dropped = db
            .prune_schema(protected, Some(&due))
            .map_err(|e| e.to_string())?;
        for item in &dropped {
            memory.empty_since.remove(&key(item));
        }
        Ok(dropped)
    }

    /// The emptiness age of a reported item, in seconds.
    pub(crate) fn empty_for(&self, graph: &str, item: &SchemaItem) -> Option<u64> {
        let memory = self.memory.lock().unwrap_or_else(|p| p.into_inner());
        memory
            .empty_since
            .get(&(graph.to_string(), item.kind.to_string(), item.name.clone()))
            .map(|t| t.elapsed().as_secs())
    }
}

fn names(items: &[SchemaItem]) -> String {
    items
        .iter()
        .map(|i| format!("{} {}", i.kind, i.name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn orphan_detail(graph: &str, r: &OrphanReport) -> String {
    if r.found() == 0 {
        return String::new();
    }
    format!(
        "{graph}: index {} pk {} acl {} edge {}, repaired {}",
        r.index, r.pk, r.acl, r.edge, r.repaired
    )
}

/// Starts the background loop; it holds only a weak reference, so it never keeps the stores
/// open, and ends when they close or `stop` is called.
pub(crate) fn start(databases: &Arc<Databases>) {
    let config = databases.housekeeping().config.clone();
    if !config.enabled {
        eprintln!("housekeeping: disabled (housekeeping.enabled = false)");
        return;
    }
    let weak: Weak<Databases> = Arc::downgrade(databases);
    let interval = Duration::from_secs(config.interval_secs);
    let spawned = std::thread::Builder::new()
        .name("housekeeping".into())
        .spawn(move || {
            let mut next = Instant::now() + interval;
            loop {
                std::thread::sleep(Duration::from_millis(200).min(interval));
                let Some(databases) = weak.upgrade() else {
                    return;
                };
                let hk = databases.housekeeping();
                if hk.stopping() {
                    return;
                }
                // Cheap: a pass over the open bulk sessions, not over data.
                databases.bulk().sweep();
                if Instant::now() >= next {
                    hk.run(&databases, false);
                    next = Instant::now() + interval;
                }
            }
        });
    match spawned {
        Ok(_) => eprintln!(
            "housekeeping: every {} s, full scan every {} s, schema prune {}",
            config.interval_secs,
            config.scan_interval_secs,
            if config.schema_prune {
                format!("after {} s", config.schema_prune_grace_secs)
            } else {
                "off".into()
            }
        ),
        Err(e) => eprintln!("housekeeping: cannot start: {e}"),
    }
}

use brainwire_bolt::packstream::PackValue;
use brainwire_core::value::Value;

/// The `dbms.housekeeping.*` procedures and their columns (online_admin.rs runs them).
pub(crate) const PROCEDURES: [(&str, &[&str]); 8] = [
    (
        "dbms.housekeeping.status",
        &[
            "routine",
            "lastRun",
            "nextRun",
            "items",
            "bytesReclaimed",
            "detail",
        ],
    ),
    (
        "dbms.housekeeping.run",
        &[
            "routine",
            "lastRun",
            "nextRun",
            "items",
            "bytesReclaimed",
            "detail",
        ],
    ),
    (
        "dbms.housekeeping.schemaReport",
        &[
            "graph",
            "kind",
            "name",
            "prunable",
            "reason",
            "emptyForSeconds",
        ],
    ),
    ("dbms.housekeeping.pruneSchema", &["graph", "kind", "name"]),
    ("dbms.housekeeping.dropLabel", &["graph", "kind", "name"]),
    (
        "dbms.housekeeping.dropRelationshipType",
        &["graph", "kind", "name"],
    ),
    (
        "dbms.housekeeping.verify",
        &["graph", "kind", "found", "repaired"],
    ),
    (
        "dbms.housekeeping.repair",
        &["graph", "kind", "found", "repaired"],
    ),
];

fn int(v: u64) -> PackValue {
    PackValue::Int(i64::try_from(v).unwrap_or(i64::MAX))
}

fn s(v: impl Into<String>) -> PackValue {
    PackValue::String(v.into())
}

fn time(v: Option<u64>) -> PackValue {
    v.map_or(PackValue::Null, int)
}

fn status_rows(status: &Status) -> Vec<Vec<PackValue>> {
    let mut rows = vec![vec![
        s("run"),
        time(status.last_run),
        time(status.next_run),
        int(status.runs),
        int(status.reclaimed_total),
        s(format!(
            "last run {} ms; next scan {}{}",
            status.last_millis,
            status.next_scan.map_or("off".into(), |t| t.to_string()),
            status
                .last_error
                .as_ref()
                .map_or(String::new(), |e| format!("; errors: {e}"))
        )),
    ]];
    for routine in ROUTINES {
        let r = status.routines.get(routine).cloned().unwrap_or_default();
        let next = if matches!(routine, "orphans" | "schema") {
            status.next_scan
        } else {
            status.next_run
        };
        rows.push(vec![
            s(routine),
            time(r.last_run),
            time(next),
            int(r.items),
            int(r.bytes),
            s(r.detail),
        ]);
    }
    rows
}

fn orphan_rows(graph: &str, r: &OrphanReport, repaired: bool) -> Vec<Vec<PackValue>> {
    [
        ("index", r.index),
        ("pk", r.pk),
        ("acl", r.acl),
        ("edge", r.edge),
    ]
    .into_iter()
    .map(|(kind, found)| {
        vec![
            s(graph),
            s(kind),
            int(found),
            int(if repaired {
                r.repaired_by_kind.get(kind).copied().unwrap_or(0)
            } else {
                0
            }),
        ]
    })
    .collect()
}

/// Runs `dbms.housekeeping.<name>`; `graph` is the session's graph (the `drop*` procedures
/// act on it). The caller checked the caller is an admin and evaluated the arguments.
pub(crate) fn procedure(
    name: &str,
    args: &[Cow<Value>],
    databases: &Databases,
    graph: &str,
) -> Result<Vec<Vec<PackValue>>, String> {
    let hk = databases.housekeeping();
    let want = |n: usize| {
        if args.len() == n {
            Ok(())
        } else {
            Err(format!("{name} takes {n} argument(s), got {}", args.len()))
        }
    };
    let writes = || {
        if databases.maintenance_writes() {
            Ok(())
        } else {
            Err(format!(
                "{name} changes the store; this server's stores are replicated or use the request ledger"
            ))
        }
    };
    let dbs = || {
        databases
            .names()
            .into_iter()
            .filter_map(|n| databases.get(&n).map(|db| (n, db)))
    };
    Ok(match name {
        "dbms.housekeeping.status" => {
            want(0)?;
            status_rows(&hk.status())
        }
        "dbms.housekeeping.run" => {
            want(0)?;
            status_rows(&hk.run(databases, true))
        }
        "dbms.housekeeping.schemaReport" => {
            want(0)?;
            let mut rows = vec![];
            for (g, db) in dbs() {
                for item in db
                    .schema_report(&databases.hybrid_names(&g))
                    .map_err(|e| e.to_string())?
                {
                    let age = hk.empty_for(&g, &item);
                    rows.push(vec![
                        s(&g),
                        s(item.kind),
                        s(&item.name),
                        PackValue::Bool(item.prunable()),
                        s(&item.kept),
                        time(age),
                    ]);
                }
            }
            rows
        }
        "dbms.housekeeping.pruneSchema" => {
            want(0)?;
            writes()?;
            let mut rows = vec![];
            for (g, db) in dbs() {
                for item in db
                    .prune_schema(&databases.hybrid_names(&g), None)
                    .map_err(|e| format!("{g}: {e}"))?
                {
                    rows.push(vec![s(&g), s(item.kind), s(item.name)]);
                }
            }
            eprintln!(
                "housekeeping: pruneSchema dropped {} declaration(s)",
                rows.len()
            );
            rows
        }
        "dbms.housekeeping.dropLabel" | "dbms.housekeeping.dropRelationshipType" => {
            want(1)?;
            writes()?;
            let Value::Str(target) = &*args[0] else {
                return Err(format!("{name} takes the name as a string"));
            };
            let kind = if name.ends_with("dropLabel") {
                "label"
            } else {
                "relationshipType"
            };
            let db = databases
                .get(graph)
                .ok_or_else(|| format!("{graph} is not a stored graph"))?;
            let protected = databases.hybrid_names(graph);
            let only = BTreeSet::from([(kind.to_string(), target.clone())]);
            let dropped = db
                .prune_schema(&protected, Some(&only))
                .map_err(|e| e.to_string())?;
            if dropped.is_empty() {
                // Say why: it has data, is not declared, or is kept for a reason.
                let report = db.schema_report(&protected).map_err(|e| e.to_string())?;
                let why = report
                    .iter()
                    .find(|i| i.kind == kind && i.name == *target)
                    .map_or_else(
                        || format!("{target} is not declared, or has data"),
                        |i| format!("{target} is kept: {}", i.kept),
                    );
                return Err(format!("cannot drop {kind} {why}"));
            }
            eprintln!("housekeeping: {graph}: dropped {kind} {target}");
            dropped
                .into_iter()
                .map(|i| vec![s(graph), s(i.kind), s(i.name)])
                .collect()
        }
        _ => {
            want(0)?;
            let repair = name.ends_with("repair");
            if repair {
                writes()?;
            }
            let mut rows = vec![];
            for (g, db) in dbs() {
                let r = db.find_orphans(repair).map_err(|e| format!("{g}: {e}"))?;
                if repair && r.repaired > 0 {
                    eprintln!("housekeeping: {}", orphan_detail(&g, &r));
                }
                rows.extend(orphan_rows(&g, &r, repair));
            }
            rows
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_does_not_trigger_a_full_scan() {
        let hk = Housekeeping::new(HousekeepingSection::default());
        let memory = hk.memory.lock().unwrap();
        let due = memory
            .last_scan
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(hk.config.scan_interval_secs));
        assert!(!due);
    }
    #[test]
    fn a_long_scan_makes_the_next_one_later() {
        let hours = |h: u64| Duration::from_secs(h * 3600);
        assert_eq!(scan_interval(6 * 3600, Duration::from_secs(300)), hours(6));
        assert_eq!(scan_interval(6 * 3600, hours(1)), hours(20));
    }

    #[test]
    fn a_graph_nobody_wrote_to_is_not_scanned_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::config::Config::default();
        config.server.data_dir = dir.path().join("data");
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        let databases = Databases::open_all(&config).unwrap();
        let hk = databases.housekeeping();
        // A scan that is due; whether it read the default graph.
        let read = || {
            hk.memory.lock().unwrap().last_scan = None;
            hk.run(&databases, false);
            hk.memory.lock().unwrap().scan_took > Duration::ZERO
        };
        assert!(read());
        assert!(!read());
        let db = databases.get("default").unwrap();
        let mut txn = db.begin();
        brainwire_store::catalog::create_label(&mut txn, "Doc").unwrap();
        txn.commit().unwrap();
        assert!(read());
        assert!(!read());
        hk.run(&databases, true);
        assert!(hk.memory.lock().unwrap().scan_took > Duration::ZERO);
    }
}
