# Durability, memory and disk

How a stored Brainwire graph keeps acknowledged writes, how it uses memory and
disk, and how to check both yourself. Everything below is read from the code
(`crates/store/src/db.rs`, `crates/store/src/txn.rs`,
`crates/store/src/bulk.rs`, `crates/server/src/serve.rs`,
`crates/server/src/process_memory.rs`, `crates/server/src/config.rs`); the last
section records one measured run.

Virtual graphs keep no RocksDB store and are not covered here.

## RocksDB in one picture

Each named graph is one RocksDB database (RocksDB 11.8 through the `rocksdb`
0.25 crate). All graphs of one process share one block cache and one memtable
budget, so ten graphs fit the budget of one.

```mermaid
flowchart LR
  subgraph process["brainwire serve"]
    C["Block cache<br/>memory.cache<br/>(LRU)"]
    W["Write buffer manager<br/>memory.memtables<br/>(charged inside the cache)"]
    Q["Query pool<br/>memory.query"]
    I["Bolt ingress<br/>memory.ingress"]
    G["RSS guard<br/>memory.limit"]
  end
  subgraph data["server.data_dir"]
    A["default/ (RocksDB)"]
    B["other/ (RocksDB)"]
  end
  W --> C
  C --- A
  C --- B
  G -. samples RSS .-> process
```

A graph has these column families (`COLUMN_FAMILIES` in `db.rs`): `meta`,
`node`, `pk`, `out`, `in`, `lbl`, `idx`, `ident`, `event`, `acl`, `note`.
Some formats add one: `relationship_index_v1` (`server.relationship_indexes`),
`typed_properties_v1` (typed graphs), `temporal_values_v1` (from the first commit that
stores a date, a time or a duration; it holds nothing), `scalar_index_v3` (from the first
[index in the form of v0.46](indexes.md); it holds nothing), `request_ledger`
(`server.request_ledger`) and `bulk_load_pending_v1` (only while a bulk load
is being published). A server that does not know one of them refuses to open the graph and
names it. So once a graph holds a date, going back to a release without stored dates takes a
backup from before; a graph that never held one opens in either. The same goes for an index
made by v0.46 or later.

Every family uses the same table options (`table_options` in `db.rs`):

| Option | Value | Why |
| --- | --- | --- |
| Block size | 16 KiB | |
| Index and filter blocks | in the shared cache, partitioned, high priority; L0 and top level pinned | reader memory stays inside `memory.cache` for stores larger than the cache |
| Bloom filter | 10 bits per key, whole key, none on the last level | point reads skip SSTs; the last level holds keys that exist |
| Compression | LZ4, Zstd on the bottommost level | |
| Memtables per family | up to 4 | ingestion does not stall on one flush |
| L0 slowdown / stop | 40 / 64 files | |
| Background jobs | CPU count clamped to 4–16, 4 subcompactions | flushes and compactions run beside writes |

## Write-ahead log

### What is written, and when a commit is acknowledged

A transaction stages its writes in memory (the overlay). At commit it turns
them into one RocksDB `WriteBatch` and adds the commit sequence marker
(`meta` key `commit/sequence`, 9 bytes: version 1 and the sequence, big
endian). The batch goes to the WAL with `sync = true` and then to the
memtables. The client gets its acknowledgement only after that synced write
returns.

Concurrent commits share one fsync (group commit, `Committer` in `txn.rs`):

```mermaid
sequenceDiagram
  participant T1 as Commit A
  participant T2 as Commit B
  participant L as Committer lock
  participant R as RocksDB (WAL, then memtable)
  T1->>L: check conflicts, take sequence 41, queue batch
  T2->>L: check conflicts, take sequence 42, queue batch
  Note over T1: no group being written: A leads
  T1->>L: take the whole queue [41, 42]
  T1->>R: one batch, sync=true (outside the lock)
  R-->>T1: synced
  T1->>L: publish sequence 42, wake waiters
  L-->>T2: 42 published
  Note over T1,T2: both acknowledge now
```

- The leader concatenates the queued batches into one (`concat`), so the group
  is one WAL record and one fsync. The marker of the last member wins, so the
  durable marker is the group's last sequence.
- A commit returns only once `seq` (the last published sequence) covers its
  own. Test builds assert, on every acknowledgement, that RocksDB counted a
  WAL sync after the write (`assert_synced`).
- Commits that cannot join a group write alone under the lock, also with
  `sync = true`: full-text index builds, identified requests (request ledger)
  and commits that change full-text statistics. The bulk loader publishes its
  ingested SSTs the same way (`publish_external`).
- If a synced write returns an error, or a group leader panics, the store is
  quarantined (`unknown_write`): every later commit fails with
  "uncertain storage write requires reopen" until the process reopens the
  store. The write may or may not be on disk; the client must treat it as an
  unknown outcome, never as a failure to retry blindly.
- Before any of this, a commit checks the volume's free space. With less than
  the WAL cap below plus its own batch free, it is refused with
  `Neo.TransientError.General.DiskSpaceExhausted` and rolled back; nothing was
  written, reads go on, and writes resume once space is back. A transaction that
  removes more than it adds may go down to half of that, so deleting data is a way
  out of a full volume that cannot grow (`CALL dbms.housekeeping.run()` then gives
  the space back sooner). The check is not a
  reservation: if a compaction, a query spill or another process takes the rest,
  the write fails and the store is quarantined as above.

Because RocksDB applies one write batch atomically, a crash leaves each commit
(and each group) either fully present or absent.

### Where it lives and how big it gets

The WAL is the `NNNNNN.log` files inside the graph directory. Its size is
bounded by `max_total_wal_size`, set in `open_config`:

```
max_total_wal_size = max(2 × memory.memtables, 64 MiB)
```

Past that, RocksDB flushes the families that pin the oldest WAL file. This cap
matters because every commit writes `meta`, whose memtable rarely fills on its
own; without it a WAL file would live until every family flushed.

| `memory.memtables` | WAL cap |
| --- | --- |
| 16 MiB | 64 MiB |
| 64 MiB | 128 MiB |
| 256 MiB (the 4 GiB container default, and the cap of derived values) | 512 MiB |
| 1 GiB (only if you set it) | 2 GiB |

### When it is truncated

A WAL file is deleted once every family with data in it has been flushed to an
SST (the WAL TTL and size-limit options are left at RocksDB's defaults, which
delete obsolete WAL files at once). There is no separate truncation step and
no setting for it. Only the storage library can keep them, for an
[experimental standby](standby.md).

```mermaid
flowchart LR
  A["commit batch"] -->|sync=true| B["WAL 000123.log"]
  A --> C["memtables (per family)"]
  C -->|full, write-buffer budget reached,<br/>or WAL over max_total_wal_size| D["flush: L0 SST"]
  D --> E["WAL file no longer needed: deleted"]
  D --> F["compaction: L0 → L1 → … (Zstd at the bottom)"]
```

### Starting after a crash

| What the server finds | What it does |
|---|---|
| A log torn at its end (the crash cut the last write) | Opens. Only a write that was never acknowledged is dropped |
| A half-published bulk load | Finishes it or undoes it, then opens |
| A full volume | Deletes `.disk-reserve` (64 MiB), opens, and refuses writes until there is space |
| A log damaged before commits that were acknowledged | Refuses to open and names the file |
| An older log that is missing, or no log at all | Refuses to open and says which |
| A damaged or missing file of the database | Refuses to open and names the file |

The last three are damage from outside (a bad disk, a deleted file). Opening would lose
acknowledged writes without saying so; restore a checkpoint instead. Two cases cannot be told
from a crash and open without the writes that are gone: the *newest* log deleted while older ones
are left, and the newest log emptied or cut short. So never delete or truncate `.log` files, and
keep clean-up jobs for `*.log` away from the data directory.

With several databases in the data directory, only the damaged one is left out: the server
starts, logs `DAMAGED`, serves the others, and answers
`Neo.DatabaseError.Database.UnableToStartDatabase` for that one until it is restored and the
server restarted. If the default database is the damaged one the server does not start, because
its readiness check reads it.

The reserve is written on a volume with at least 1 GiB free. It is not a substitute for
monitoring: free some space or grow the volume.

### Which disk to use

Use a local disk or a block volume attached to one host at a time. Network file systems
(NFS, SMB) are not supported. If a host loses its network for longer than the lock lasts,
a second engine can open the same directory, and the first one can write to it when it
comes back. In 1 of 8 simulated runs over NFS that destroyed the data.

On a local volume (ext4), more than 900 simulated power cuts lost no acknowledged commit and left nothing
half done. Most of them (2026-12-25) hit writes, deletes, index changes, checkpoints, bulk loads,
`CREATE` and `DROP DATABASE`, `CALL { } IN TRANSACTIONS` and vector index builds. The same test
with syncs turned off lost data at the first cut, so it does notice. It assumes a disk that keeps
what it says it synced.

Another 400 forced kills (SIGKILL) in the middle of bulk loads, index builds and `CREATE` or
`DROP DATABASE` lost nothing and left nothing half done either. See the
[measured results](#measured-results-2026-12-11).

### Replay on start

Opening a store (`Database::open_config`) runs these steps, in order, every
time, whether the last stop was clean or a SIGKILL:

```mermaid
flowchart TD
  O["DB::open_cf_descriptors"] --> R["RocksDB replays every live WAL file<br/>into memtables, flushes them to L0<br/>and starts a new empty WAL"]
  R --> B["bulk::recover: delete bulk-load.tmp/,<br/>finish or drop a half-published bulk load;<br/>remove an interrupted checkpoint"]
  B --> S["load commit/sequence marker<br/>(the last durable commit)"]
  S --> T["typed-format check"]
  T --> F["fulltext::rebuild: load persisted<br/>full-text statistics (recount if missing)"]
  F --> Ready["serve accepts connections"]
```

A clean stop does not flush memtables first, so a clean restart also replays
the WAL. Replay time therefore grows with the WAL, which is at most the cap
above. Signal handlers are installed only after the stores open: a SIGTERM
during replay stops the process at once, and the next start replays again.

Ids are allocated in blocks of 1,024 whose end is committed before any id in
the block is used (`alloc.rs`), so a crash skips unused ids and never reuses
one.

## Memory

### The configuration keys

Every key is `[section] key` in TOML or `BRAINWIRE_<SECTION>_<KEY>` in the
environment; the environment wins per field. `brainwire config show` prints the
effective value and its source.

| Key | Environment | Default when memory is detected | What it bounds |
| --- | --- | --- | --- |
| `memory.cache` | `BRAINWIRE_MEMORY_CACHE` | 1/4 of the container limit; on a host with no limit, 1/4 of its memory up to 2 GiB | RocksDB block cache: data, index and filter blocks of every graph, plus the memtable reservation. Minimum 64 MiB. |
| `memory.memtables` | `BRAINWIRE_MEMORY_MEMTABLES` | 1/16, at most 256 MiB | RocksDB write buffer manager for every graph. Charged **inside** the cache and must be smaller than it. Also sets the WAL cap. |
| `memory.query` | `BRAINWIRE_MEMORY_QUERY` | 1/4 of the container limit; 1/8 on a host with no limit | Shared pool of accounted query reservations (overlays, sorts, aggregations, results). |
| `memory.ingress` | `BRAINWIRE_MEMORY_INGRESS` | 1/8, at most 512 MiB | Assembled Bolt messages and decoded PackStream storage across all connections. |
| `memory.limit` | `BRAINWIRE_MEMORY_LIMIT` | 90% of detected memory | Sampled RSS admission threshold (the memory guard). `0` disables it. |
| `memory.virtual` | `BRAINWIRE_MEMORY_VIRTUAL` | 0 (no shared total) | DuckDB memory every virtual graph and virtual-graph cache build shares (virtual builds). |
| `memory.total` | `BRAINWIRE_MEMORY_TOTAL` | 0 (unset) | One ceiling for the whole process; see below. |
| `server.query_timeout_ms` | `BRAINWIRE_SERVER_QUERY_TIMEOUT_MS` | 30,000 | Cooperative query deadline. |
| `server.admission_wait_ms` | `BRAINWIRE_SERVER_ADMISSION_WAIT_MS` | 900,000 | Longest wait for memory before a query is refused; `0` refuses at once. |
| `server.fulltext_build_threads` | `BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS` | 0 (half the cores, at most 4) | Threads of one online full-text build batch. |

Detected memory is the smallest cgroup limit (Linux) or physical memory. With
nothing detected, the legacy defaults are cache 2 GiB, memtables 256 MiB, query
2 GiB, ingress 256 MiB and no guard. See [memory defaults](memory-defaults.md)
for the detection rules.

### One ceiling: `memory.total`

Set `memory.total` (for example `BRAINWIRE_MEMORY_TOTAL=3GiB` in a 4 GiB
container) and every budget you leave unset becomes a share of it:

| Budget | Share of `memory.total` | 4 GiB example |
| --- | --- | --- |
| `memory.cache` (block cache, memtables charged inside) | 1/4 (up to 2 GiB with no container limit) | 1 GiB |
| `memory.memtables` (inside the cache) | 1/16, at most 256 MiB | 256 MiB |
| `memory.query` (query pool) | 1/8 | 512 MiB |
| `memory.ingress` (Bolt input) | 1/8, at most 512 MiB | 512 MiB |
| `memory.virtual` (DuckDB of every virtual graph and cache build) | 1/4 | 1 GiB |
| `server.virtual_duckdb_memory_mib` (one virtual graph) | 1/4 of `memory.virtual`, at most its own value | 256 MiB |
| `memory.limit` (RSS guard) | 9/10 | 3.6 GiB |

The budgets add up to 3/4 of the total; the rest is left for what no budget
counts (RocksDB native overhead, allocator slack, thread stacks). Past the
budgets nothing grows: the query pool, the Bolt ingress and the shared DuckDB
total refuse (`MemoryPoolExhausted`, `virtual graph memory exhausted`), and the
guard refuses new queries when RSS reaches 95% of `memory.limit`
(`Neo.TransientError.General.MemoryPressure`) instead of letting the kernel
kill the process. A key you set explicitly keeps its value; the explicit ones
must fit in the total (cache + query + ingress + virtual, and the limit), or the
server does not start. `brainwire config show` prints `memory.total` as the
source of each derived value.

Fixed in code (not configurable): id block 1,024, conflict history 1,000,000
keys and 64 MiB per graph (`MAX_CONFLICT_HISTORY_BYTES`), the RocksDB options
in the table above.

### How the memory guard works

```mermaid
flowchart TD
  S["sampler thread every 100 ms:<br/>RSS from /proc/self/statm (Linux)"] --> W{"RSS ≥ 80% of memory.limit?"}
  W -- crossing up --> P["log 'above 80%' with cache, memtables, query usage<br/>and purge jemalloc arenas"]
  W --> X{"RSS ≥ 95%?"}
  X -- yes --> RF["new RUNs and query-pool growth refused:<br/>Neo.TransientError.General.MemoryPressure"]
  X -- no --> OK["admit; headroom = limit − RSS"]
  RF --> RB["refused transaction rolled back;<br/>nothing written"]
```

- The guard samples; it is not a hard RSS ceiling. RocksDB's native
  allocations, page cache and allocator slack are outside every budget; the
  container memory limit is what the kernel enforces.
- A refusal happens before the write reaches the committer, so a refused
  transaction leaves no data (verified below).
- On Linux the server also refuses at 95% of the visible cgroup limit
  (`memory_pressure.rs`). Clean page cache does not count, whether the kernel
  lists it as active or inactive: it is dropped before anything is killed.
  Anonymous memory, shared memory and dirty pages count.
- Above 80% of `memory.limit`, or when a cgroup refuses, the server shrinks the
  block cache and purges the allocator every second until RSS is below 75% and
  the cgroup is at 90% or less, then restores the cache. An idle server reopens
  by itself.

### What uses memory under writes

- **Block cache.** Grows to `memory.cache` with reads and with the memtable
  reservation; a quarter of it holds [hot nodes](memory-defaults.md#hot-nodes-and-relationship-lists). The guard's log line prints `cache=` (block cache usage,
  memtable reservation included) and `memtables=`.
- **Memtables.** When the total reaches `memory.memtables`, RocksDB flushes
  (the write buffer manager is created with `allow_stall = false`, so one busy
  graph does not stall the others).
- **Committer history.** Up to 64 MiB per graph of recently written keys for
  conflict checks.
- **Allocator.** jemalloc keeps freed memory for reuse for up to 10 seconds; the
  guard purges it at 80%, and at any level as soon as a query or a message waits
  because the process has no room.

## Disk

### Layout of a data directory

```
<server.data_dir>/                 /data in the image
  default/                         one RocksDB directory per graph
    000123.log                     WAL (live files only)
    000456.sst …                   SST files, all families mixed
    MANIFEST-000789                SST set and levels; CURRENT points to it
    CURRENT  IDENTITY  LOCK
    OPTIONS-000790                 last two RocksDB option files
    LOG  LOG.old.<micros>          RocksDB diagnostic log, one old file per open
    bulk-load.tmp/                 bulk-loader scratch, removed at open
    checkpoint.pending             names the checkpoint being made, removed when it ends
  other/                           another graph
  .vgraphs/  .hybrid/              virtual and hybrid graph definitions
  .brainwire-cluster.json          quorum metadata, only in a cluster
  .checkpoints/                    checkpoints, if `server.checkpoint_dir` is this directory
  .disk-reserve                    64 MiB given back when a full volume would stop the start
<server.checkpoint_dir>/           checkpoints, if configured (hard links on the same volume)
```

`brainwire db files <name>` lists every file with its kind, family and level;
`brainwire db metrics <name>` prints per-family key estimates, live data size,
memtable size and L0 file count. Both need the server stopped.

### How size grows and shrinks

- A write lands in the WAL and a memtable. A flush writes it to an L0 SST
  (LZ4); compaction merges it down the levels and rewrites the bottommost
  level with Zstd. Deleted and overwritten keys disappear only when a
  compaction reaches them.
- During heavy writes the directory is larger than at rest: the WAL (up to
  its cap), L0 files awaiting compaction, and the inputs of a running
  compaction until it finishes. In the run below the directory peaked at
  1.2× its final size.
- RocksDB deletes obsolete SSTs and WAL files itself after each flush or
  compaction. There is no manual cleanup step. `LOG.old.*` files accumulate,
  one per open (150–460 KiB each here), up to RocksDB's default of 1,000.
- Checkpoints hard-link SSTs: they cost little at first and keep old SSTs alive
  after the live store compacts them away. Remove old checkpoints yourself.

## How to verify

The harness `crates/server/tests/durability_stress.py` runs the whole test
against a container it creates, on a volume it creates, and removes both at
the end (`--keep` leaves the volume). It never touches other containers.

What one round does:

```mermaid
sequenceDiagram
  participant H as harness
  participant C as container (own volume)
  H->>C: docker run … serve (memory.limit set)
  H->>C: probe until ready (recovery time)
  H->>C: verify everything acknowledged so far
  par 8 writers
    H->>C: autocommit: 1 Company + N Customers + N WORKS_AT
    C-->>H: ack → batch recorded as acknowledged
  and sampler every 2 s
    H->>C: RSS, peak RSS, cgroup memory, WAL, SST, directory size
  end
  H->>C: docker kill --signal KILL (mid-write)
  Note over H: batches without an ack are "uncertain"
```

After the last round it restarts once more, verifies, stops the server
gracefully and runs `brainwire db check` offline.

Pass criteria:

1. Every acknowledged batch is complete: N Customers, N relationships and its
   Company.
2. Every uncertain batch is complete or entirely absent.
3. A batch refused with `MemoryPressure` is absent; no batch that was never
   sent exists.
4. Index lookups (`Customer.segment`, `Company.industry`) return the same
   counts as the scan, for 200 random acknowledged batches and every uncertain
   one.
5. `db check` reports `"status": "ok"`.

### Steps

1. Pick an image. A release image:

   ```sh
   export IMAGE=ghcr.io/allandefraga/brainwire:<tag>
   docker pull "$IMAGE"
   ```

   Or a local build: `docker build -t brainwire:local .` and
   `export IMAGE=brainwire:local`.

2. Install the Python driver in a virtual environment:

   ```sh
   python3 -m venv /tmp/bw-venv && /tmp/bw-venv/bin/pip install neo4j
   ```

3. Check free disk (the harness stops writing below `--min-free-gib`,
   default 26) and run:

   ```sh
   /tmp/bw-venv/bin/python -u crates/server/tests/durability_stress.py \
     --image "$IMAGE" --writers 8 --batch 500 --seconds 60 --kills 3 \
     --memory 2g --cache 256MiB --memtables 64MiB --query 256MiB \
     --limit 1536MiB --guard-limit 512MiB --report /tmp/bw-durability.json
   ```

4. Read the output. Each restart prints a line such as

   ```
   round 2: recovered in 4.21s: {"customers": 1900000, …, "errors": [], "error_count": 0}
   ```

   and the run ends with `PASS` (exit code 0) or `FAIL` (exit code 1, with the
   first 20 errors in the line before it).

5. Inspect the report: `rounds[].recovery_seconds`, `rounds[].guard_log`
   (the guard's log lines), `samples[]` (one row every 2 s with `rss_mib`,
   `peak_rss_mib`, `cgroup_mib`, `wal_mib`, `sst_mib`, `sst_files`,
   `dir_mib`), `db_check`, `final_dir_mib` and `rocksdb_log` (flush,
   compaction and WAL-recovery counts from RocksDB's `LOG` files).

   ```sh
   python3 -c 'import json; r = json.load(open("/tmp/bw-durability.json")); \
     print(r["pass"], r["db_check"]["status"], max(s["rss_mib"] for s in r["samples"]), \
     max(s["wal_mib"] for s in r["samples"]))'
   ```

What to expect with these settings: `wal_mib` stays below 128 (the cap for
64 MiB memtables); `rss_mib` levels off instead of climbing round after round;
recovery takes seconds; the guard round logs `above 80% of memory.limit` and
may refuse batches (`refused_batches`), which must be absent afterwards.

To look at a kept volume by hand (server stopped):

```sh
docker run --rm -v <volume>:/data "$IMAGE" db files default
docker run --rm -v <volume>:/data "$IMAGE" db metrics default
docker run --rm -v <volume>:/data "$IMAGE" db check default --json
docker run --rm -v <volume>:/data --entrypoint du "$IMAGE" -sh /data/default
docker volume rm <volume>
```

## Measured results (2026-12-11)

| | |
| --- | --- |
| Machine | Apple M5, 10 cores, 32 GiB; Docker Desktop VM with 10 CPUs and 23.4 GiB |
| Other load | a separate application stack shared the host (load average 35–50) |
| Image | `ghcr.io/allandefraga/brainwire:v0.38.0-beta.3`; the store and server memory code are unchanged from there to `v0.39.0-beta.1`, whose image was not published |
| Container | `--memory 2g`; cache 256 MiB, memtables 64 MiB, query 256 MiB; `memory.limit` 1536 MiB, then 512 MiB in the guard round |
| Workload | 8 writers, autocommit batches of 1 Company + 500 Customers (256-byte random payload) + 500 relationships |
| Kills | 3 SIGKILLs after 60 s of writes each, 1 in the guard round |

| Round | Acknowledged batches (cumulative) | Restart to ready | Peak RSS | Peak cgroup memory | Peak WAL | Peak directory |
| --- | --- | --- | --- | --- | --- | --- |
| 0 | 2,124 | 2.86 s (empty store) | 523 MiB | 918 MiB | 80 MiB | 530 MiB |
| 1 | 3,788 | 5.34 s | 781 MiB | 1,191 MiB | 83 MiB | 596 MiB |
| 2 | 5,286 | 4.21 s | 767 MiB | 1,157 MiB | 66 MiB | 641 MiB |
| 3 (guard, 512 MiB) | 5,609 | 3.53 s | 410 MiB | 725 MiB | 72 MiB | 693 MiB |
| final | — | 5.39 s | | | | 572 MiB at rest |

Result: **pass**.

- 5,616 acknowledged batches: all complete after every restart
  (2,810,500 Customers and 2,810,500 relationships at the end).
- 24 batches were in flight at the kills; 5 landed whole, 19 were absent;
  none partial.
- 224 index probes per verification agreed with the scans.
- `db check`: `ok` (299 s for 2.8 million nodes on the loaded host). Graceful
  stop: 1.5 s.
- RocksDB logged 118 flushes, 60 compactions and 175 SST deletions, and
  replayed 26 WAL files across 7 opens (offline commands included). After the last restart
  one empty WAL file remained and 45 SSTs.
- RSS levelled at about 770–780 MiB from the second round on, with a 320 MiB
  cache-plus-memtable budget: the rest is RocksDB native memory outside the
  cache, query execution and allocator slack. It did not grow across rounds.
- Guard round: RSS crossed 80% of 512 MiB within seconds. The server logged
  `above 80% of memory.limit; allocator purge requested rss=431960064 …
  cache=62593534 memtables=58746880 query_reserved=16732940`. RSS stayed
  below the 95% refusal line, so no batch was refused in this round. The round
  stopped after 10 s, not 60, because host free disk reached the harness floor
  (other host activity, not this store). In an earlier run with the same
  limit, the post-restart verification (a full-scan aggregate over about 6.4
  million nodes) was refused with `MemoryPressure reason=process_limit`, and the
  transaction was rolled back; the harness now verifies only under the normal
  limit.
- Throughput was host-bound: an earlier run on a quieter host acknowledged
  5,355 batches (2.7 million Customers) in the first 60 s, against 2,124 here.

Not covered by this harness: power loss or a kernel crash (SIGKILL leaves the
page cache to the kernel; simulated power cuts were
tested [apart](#which-disk-to-use)), a WAL larger
than 128 MiB (larger `memory.memtables`), and stores larger than the host's page cache.
Kills in the middle of bulk loads, index builds and `CREATE` or `DROP DATABASE` were tested apart
too: 400, with nothing lost or half done.
