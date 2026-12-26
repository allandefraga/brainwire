# Housekeeping

A running server keeps its data directory clean by itself. One background
thread wakes every `interval_secs` (5 minutes by default) and, for each
database, tidies the storage engine; less often it scans the graph for
leftovers. It works beside queries and writes: it never takes a lock they wait
on, every graph change it makes is an ordinary transaction, and it stops at the
next step when the server shuts down.

```mermaid
flowchart TD
    T[timer: every interval_secs] --> D{for each database}
    D --> I{written since the last run?}
    I -- no, idle --> F[flush memtables<br/>WAL becomes obsolete]
    F --> C{level-0 files or<br/>tombstones above threshold?}
    C -- yes --> K[compact that family]
    I -- yes --> E{commits refused<br/>for lack of disk?}
    E -- yes --> F
    E -- no --> L
    C -- no --> L
    K --> L[trim RocksDB info logs]
    L --> S{scan due?<br/>every scan_interval_secs}
    S -- yes --> O[find orphans<br/>repair them]
    O --> R[schema report:<br/>empty labels, types, indexes]
    R --> P{schema_prune on and<br/>empty for the grace period?}
    P -- yes --> X[drop them in one<br/>catalog transaction]
    S -- no --> V
    P -- no --> V
    X --> V[virtual graphs: unused cache snapshots,<br/>spill files, credentials of dropped graphs]
    V --> G[status + one log line]
```

## What it cleans

| Routine | What | When |
| --- | --- | --- |
| `flush` | Memtables of a database with no write since the previous run are flushed to SST files. RocksDB then deletes the WAL, so a restart replays almost nothing. Acknowledged data is never dropped: a WAL file goes only after every family with data in it is on disk. | every run: idle databases, and any whose commits are [refused for lack of disk](../durability.md#what-is-written-and-when-a-commit-is-acknowledged) |
| `compaction` | A column family with `compact_l0_files` level-0 files, or whose deletions are `compact_tombstone_percent` of its entries (at least 1,000), is compacted down to the last level. A family larger than the free space of a nearly full volume is left alone and named in the log. Automatic compactions continue beside it. SST files written with many deletions (an ontology reset, a large `DETACH DELETE`) are also marked for compaction by RocksDB at once. | every run: idle databases, and any whose commits are [refused for lack of disk](../durability.md#what-is-written-and-when-a-commit-is-acknowledged) |
| `info_logs` | RocksDB keeps `rocksdb_log_keep` info logs (`LOG`, `LOG.old.*`) and rotates one at `rocksdb_log_max_size`; housekeeping removes any older ones (for example those an earlier version left). | every run |
| `orphans` | Scalar index, primary-key (`entity_id`), ACL and adjacency entries that point to a node that no longer exists. Deleted when `orphan_repair` is on, each batch in a transaction that checks the node is still missing. An orphaned edge loses both directions and its relationship-index entries. At most 100,000 of each kind per scan. The scan reads at most 1,000,000 keys per transaction and stops between chunks when the server shuts down. It remembers which nodes exist in one bit each (3 MB for 25 million nodes, never more than 256 MiB). | every scan; the first one `scan_interval_secs` after startup, not at startup |
| `schema` | Labels with no node, relationship types with no edge, and scalar indexes with no entry. Dropped only with `schema_prune = true`, after `schema_prune_grace_secs`, or when an admin asks. | every scan |
| `vgraph_cache` | Cache snapshot directories no virtual graph attaches, unfinished build directories, and the cache of a graph that is no longer served. A directory whose build is running is skipped. | every run |
| `vgraph_spill` | DuckDB spill directories under `.vgraphs/.spill/serve` that no open source uses (the server also empties it at start). `vgraph` commands spill under `cli/`, which is never touched. | every run |
| `vgraph_credentials` | Credentials and failure records of virtual graphs whose definition is gone (for example dropped with `brainwire vgraph drop` beside the server). | every run |

### What is never dropped

- a label or relationship type with any data, or one a hybrid link names;
- names that start with `_` (internal);
- a label a remaining relationship type connects, or one that owns an event
  stream;
- an empty index on a label that has data (reported; drop it with `DROP INDEX`).

Dropping a label also drops its scalar and full-text indexes, and dropping a
relationship type its property indexes. The catalog version goes up, as with
any catalog change. A later ontology can declare the same name again.

Writes (repair and drops) run only on a standalone store: a replica's catalog
changes go through the replication log, and the experimental request ledger
fingerprints every commit, so there housekeeping only reports.

## Configuration

In `brainwire.toml`, or as `BRAINWIRE_HOUSEKEEPING_<KEY>` environment
variables. `brainwire config show` lists the values and where each came from.

```toml
[housekeeping]
enabled = true
interval_secs = 300             # idle flush, compaction, info logs, virtual graph files
compact_l0_files = 8            # 0 turns this trigger off
compact_tombstone_percent = 30  # 0 turns this trigger off
scan_interval_secs = 21600      # orphans and schema report; 0 turns scans off
orphan_repair = true
schema_prune = false            # drop empty labels/types automatically
schema_prune_grace_secs = 86400 # ...after they stayed empty this long
rocksdb_log_keep = 10
rocksdb_log_max_size = "16MiB"
bulk_session_idle_secs = 900          # drop an online bulk session with no call for this long
bulk_publish_drain_timeout_secs = 60  # how long a bulk publish waits for running work
```

`bulk_session_idle_secs` and `bulk_publish_drain_timeout_secs` belong to
[online bulk load sessions](../online-bulk-load.md): the first removes a session
and its scratch files after that many seconds without a call (checked every
few hundred milliseconds and at each `db.bulk.begin`); the second bounds how long
a publish waits for running work before it gives the database back untouched.

A scan reads the whole graph: 50 million nodes and relationships took 5 minutes on a busy laptop.
So it skips a graph nobody wrote to since a scan found it in order, and scans never take more than
one part in 20 of the time: after one that took an hour, the next comes 20 hours later, whatever
`scan_interval_secs` says. `dbms.housekeeping.run()` always reads everything. While a scan runs, the
server still drops abandoned bulk sessions and frees space on a full disk.

The grace period protects the window between an ontology apply and the first
load: a label is not dropped the moment it is declared. It counts from when
this server first saw the declaration empty, so a restart starts it again.

## Procedures

Instance admins (or anyone on an unprotected development server) can call:

| Procedure | Returns |
| --- | --- |
| `CALL dbms.housekeeping.status()` | `routine, lastRun, nextRun, items, bytesReclaimed, detail`: one `run` row (runs so far, total bytes reclaimed, last duration, next scan, errors) and one row per routine for its last run. Times are Unix seconds. |
| `CALL dbms.housekeeping.run()` | Runs a full pass now, scans included, and returns the status. |
| `CALL dbms.housekeeping.schemaReport()` | `graph, kind, name, prunable, reason, emptyForSeconds` for every empty declaration. |
| `CALL dbms.housekeeping.pruneSchema()` | Drops every prunable declaration in every graph now (no grace period: the admin asked). Returns `graph, kind, name` of each. |
| `CALL dbms.housekeeping.dropLabel('Name')` | Drops one label of the session's graph, with its indexes, if it has no node. Fails with the reason otherwise. |
| `CALL dbms.housekeeping.dropRelationshipType('NAME')` | The same for a relationship type with no edge. |
| `CALL dbms.housekeeping.verify()` | `graph, kind, found, repaired` per orphan kind (`index`, `pk`, `acl`, `edge`); changes nothing. |
| `CALL dbms.housekeeping.repair()` | Finds and deletes orphans now. |

A drop is safe against concurrent writes: emptiness is checked inside the same
transaction that rewrites the catalog, and that transaction depends on the node
range of each label (and, when a relationship type is dropped, on every edge
write). A node or edge committed meanwhile makes the drop conflict; it is
refused, and the automatic prune tries again at the next scan. A writer that
began before the drop conflicts once and retries against the new catalog.

Each run writes one line to the server log:

```text
housekeeping: run 12 took 41 ms (with scan); reclaimed 50.2 MiB (flush=1/50.0 MiB, info_logs=27/0.2 MiB, schema=6/0.0 MiB)
```

## Verify it step by step

1. Start a server with fast settings on a copy of a data directory:

   ```sh
   BRAINWIRE_HOUSEKEEPING_INTERVAL_SECS=5 \
   BRAINWIRE_HOUSEKEEPING_SCAN_INTERVAL_SECS=30 \
   brainwire serve
   ```

   The log says `housekeeping: every 5 s, full scan every 30 s, schema prune off`.
2. Count what is there before: `ls data/<graph> | grep -c LOG.old` and the size
   of `data/<graph>/*.log` (the WAL).
3. Leave the server idle for two intervals. A `housekeeping: run N` line shows
   the WAL flushed (`flush=1/...`) and the info logs trimmed; the `*.log` files
   shrink to (almost) nothing and at most `rocksdb_log_keep` `LOG*` files stay.
4. `CALL dbms.housekeeping.schemaReport()` lists the leftovers of old
   ontologies with `prunable = true`, and why anything else is kept.
5. `CALL dbms.housekeeping.verify()` reports orphans; `repair()` deletes them;
   `verify()` again returns zeros.
6. `CALL dbms.housekeeping.pruneSchema()` (or `dropLabel` for one name); then
   `CALL db.labels()` no longer lists them, and `MATCH` queries on the
   remaining data return what they did before.
7. `CALL dbms.housekeeping.status()` shows what each routine cleaned, the
   bytes reclaimed and the next run.
8. Stop the server and run `brainwire db check <graph>`: it passes.

Killing the server in the middle of a run is safe: flushes and compactions are
RocksDB's own crash-safe operations, repairs and drops are single transactions
(applied whole or not at all), and the files it deletes are derived data. The
next run picks up where the killed one stopped.
