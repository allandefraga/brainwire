# Reading the status panel

The status panel shows one reading of a running server: memory, disk,
RocksDB, virtual graphs and indexes. A platform's observability card and the
terminal workspace's Memory and Disk panes show the same data, fetched over
Bolt with `CALL db.memory()`, `CALL db.storage()`, `CALL dbms.vgraph.list()`,
`CALL db.hybrid.status()` and `CALL db.showIndexes()`. The first two need
`instance_admin: true`. See [connected workspace](../connected-status.md) for
the columns, [durability](../durability.md) for the WAL,
[memory defaults](../memory-defaults.md) for the budgets and
[housekeeping](housekeeping.md) for the background thread.

The worked example below is a real reading from a small server (4 GiB
container). The numbers in `[brackets]` are the ones the panel prints.

## The write path, and where each field sits

```mermaid
flowchart LR
  W[commit] -->|sync| WAL["WAL *.log<br/><b>walBytes</b>"]
  W --> M["memtable (per family)<br/><b>memtableBytes</b>"]
  M -->|full / budget / idle flush| IM["immutable memtable<br/><b>immutableMemtables</b>"]
  IM --> L0["L0 SST files<br/><b>levels[0]</b>"]
  L0 -->|compaction| L6["L1 .. L6<br/><b>levels[1..6]</b>"]
  L0 & L6 -.-> P["<b>pendingCompactionBytes</b><br/><b>liveDataBytes</b>"]
  L0 & L6 --> S["<b>sstFiles / sstBytes</b><br/><b>newestSstAt</b>"]
  S & WAL --> D["<b>directoryBytes</b> (+ logs)"]
```

A commit is acknowledged after the WAL `fsync`, then lands in the memtable. A
full memtable becomes immutable and is flushed to a new level-0 SST. Compaction
merges SSTs down the levels. The WAL file is deleted once every family with
data in it has been flushed.

## Memory

| Field | Meaning |
| --- | --- |
| Version, edition | The build (`0.39.0-beta.1`, `community`) |
| Query pool, reserved of limit | `poolReservedBytes` of `poolLimitBytes` (`memory.query`): what running queries have reserved now. Example: **2 MB of 512 MB** |
| Peak | `poolPeakBytes`: highest reservation since the server started. Example: **512 MB**, the whole pool |
| Refusals | `poolRejections`: reservations the pool refused since start. Example: **1** |
| Process | `processRssBytes` of `processLimitBytes`: resident memory against the container (cgroup) or host limit. Example: **1.9 GB of 3.6 GB** |

Query reservations are a conservative estimate per `RUN`, held until the
transaction ends and shared by all graphs. They are not RSS, and the pool is
not per graph. Peak and refusals reset on restart.

**A refusal** means a query asked for more than was left, so it got
`Neo.TransientError.General.MemoryPressure` and nothing ran. Peak equal to the
limit with one refusal, as here, is one query that hit the cap once; it is
harmless alone. Act when refusals keep growing between readings: lower
concurrency or batch size, or raise `memory.query`. Retry only after backoff.

The process limit contains the other budgets:

```mermaid
flowchart TB
  subgraph L["process limit (processLimitBytes)"]
    subgraph C["block cache: memory.cache (1/4)"]
      MT["memtables: memory.memtables (1/16)"]
    end
    Q["query pool: memory.query (1/4)"]
    I["Bolt ingress: memory.ingress (1/8, max 512 MiB)"]
    V["virtual DuckDB: memory.virtual (opt-in)"]
    O["everything else: allocator, threads, native libraries"]
  end
  G["RSS guard memory.limit (90%): warn 80% of it, refuse new RUNs at 95%"] -.-> L
```

Memtables are inside the cache; do not add them twice. A 4 GiB
container gets 1 GiB cache (256 MiB memtables), 1 GiB query and 512 MiB ingress;
the example's 512 MB pool is that of a 2 GiB container.

| Reading | Healthy | Act |
| --- | --- | --- |
| RSS / limit | well under 80% of the guard (90% of the limit) | sustained above 80% of the guard: the server warns and purges; at 95% new queries are refused. Reduce load or raise the container |
| Refusals | 0, or flat | growing between readings |
| Peak / limit | any, once | peak at the limit **and** refusals growing |

## Disk

| Field | Source |
| --- | --- |
| `directoryBytes` | every file under the graph's directory: SSTs, WAL, logs, metadata. **157.2 MB** |
| `sstFiles`, `sstBytes` | live SST files. **19**, **154.4 MB** |
| `walBytes` | the `*.log` files: writes not yet flushed. **0 B** |
| `newestSstAt` | modification time of the newest SST, Unix ms: the last flush or compaction. `1796986814555` is **2026-12-11 11:00:14 UTC** |
| `virtualGraphBytes` | `data_dir/.vgraphs`: virtual-graph definitions, cache snapshots and spill files. **15 MB** |
| `volumeFreeBytes`, `volumeTotalBytes` | the volume holding the graph. **608.9 GB of 910.7 GB** |
| `processRssBytes`, `processLimitBytes` | as in Memory |

`walBytes = 0` means every acknowledged write is already in an SST: the idle
flush of housekeeping ran (it flushes databases with no write since the
previous run, every `interval_secs`, 300 by default). It is the best state for
a restart, which replays only the WAL. A WAL that stays large while writes
have stopped means housekeeping is off or failing. While writing, the WAL is
capped at `max_total_wal_size = max(2 x memory.memtables, 64 MiB)`, so 512 MiB
at 4 GiB; RocksDB forces a flush past that.

`newestSstAt` far in the past on a graph that takes writes means nothing has
flushed. On an idle graph an old value is normal.

`virtualGraphBytes` is the server's, not the selected graph's. Housekeeping
removes cache snapshots and spill directories no source uses.

## Column families

Each family is a separate LSM tree in the same RocksDB database.

| Family | Stores |
| --- | --- |
| `default` | RocksDB's built-in family; Brainwire writes nothing to it, so it is empty |
| `meta` | catalog (ontology), commit sequence marker, id allocation, counters. Written by every commit, small |
| `node` | node records (labels, properties). Usually the largest |
| `pk` | primary-key lookup: key value to node |
| `out`, `in` | adjacency: outgoing and incoming relationships of each node, plus relationship properties |
| `idx` | property indexes, and full-text postings |
| `acl` | per-node ACL metadata ([node ACL](../node-acl.md)) |
| `lbl`, `ident`, `event`, `note` | created with every graph, with the same options as the others, but **no write path in the current source writes them**: the transaction code, the Cypher engine, the bulk loader (it ingests only `node`, `pk`, `acl`, `idx`, `out`, `in`) and the server never put a key there. Only the replication, cluster and materialize code lists them, to copy or compare every family. They are normally empty |

If one of them shows bytes (for example `ident` with 4 L0 files, about 977 KB, on a live server), the current code did not write it. The likely causes are data created by another Brainwire version or tool, or a copy of a graph from a snapshot or replica. Treat it as data to ask about, not as a fault: it is small, it compacts like any family, and nothing in the current build reads it.

Some formats add `relationship_index_v1`, `typed_properties_v1`,
`request_ledger` and, only while a bulk load is publishing,
`bulk_load_pending_v1`.

| Column | Meaning |
| --- | --- |
| `memtableBytes` | in-memory writes not yet flushed. **2 KB** is an empty memtable |
| `immutableMemtables` | full memtables waiting for a flush. Normally 0 |
| `levels` | SST files and bytes per level L0..L6 |
| `liveDataBytes` | RocksDB's estimate of the data still live, ignoring overwritten and deleted versions |
| `pendingCompactionBytes` | RocksDB's estimate of the bytes compaction must still rewrite to bring the tree within its targets |

**Memtable, immutable memtable, SST.** A memtable is the in-memory buffer a
family writes into (up to 4 per family, all charged to `memory.memtables`).
When it fills, or the WAL cap or the write-buffer budget is reached, or
housekeeping flushes an idle graph, it freezes (immutable) and is written as
an SST file: an immutable sorted file on disk, LZ4-compressed (Zstd at the
bottom level), with a Bloom filter on all but the last level.

**Levels.** A flush always creates an L0 file. L0 files are written
independently, so their key ranges **overlap**, and a read may check several.
Compaction merges L0 into L1 and so on down; from L1 on, files in a level do
not overlap. Brainwire's compaction ends in L6, where most data should
settle: the example's `idx` and `acl` sit wholly in L6.

**Why `node` has 76.7 MB in L0 but 44.7 MB live.** L0 holds three files with
versions of nodes that were overwritten or deleted since; L6 already holds
44.7 MB, which is the live size. The extra L0 bytes are stale versions waiting
for compaction, not lost data. `pk` shows the same: 23.3 MB in L0 and 0.56 MB
live, because its keys are rewritten far more than they grow. Compaction
reclaims it; the total of 154.4 MB falls then.

**Pending compaction.** **0** means the tree is within its targets. It grows
during ingestion and should fall afterwards.

| Reading | Healthy | Act |
| --- | --- | --- |
| L0 files per family | below `housekeeping.compact_l0_files` (8). The store does not set RocksDB's L0 trigger, so RocksDB's default of 4 applies: a family sitting at exactly 4 files with `pendingCompactionBytes` 0 is at the trigger, not broken, and compacts on its own as more arrive or when housekeeping runs | stays at or above 8 on an idle graph: housekeeping compacts it every `interval_secs`; if it does not, check the log. Writes slow at 40 files and stop at 64 |
| `pendingCompactionBytes` | 0 when idle, large only during a load | high and not falling after a load; with L0 near 40, writes are being throttled |
| `immutableMemtables` | 0 to 1 | at 3 or more: writes outrun the flush (4 is the cap, then writes stall) |
| `walBytes` | 0 idle; under the WAL cap while writing | idle and not 0; or close to the cap constantly |
| `sstBytes` vs sum of `liveDataBytes` | within about 2x | far above after compaction |
| `volumeFreeBytes` | enough for the data to compact: keep at least the size of `directoryBytes` free | under about 20% free, or under one `directoryBytes` |

The example is healthy: few L0 files (2 to 3 per family), no pending work,
empty memtables and WAL, and 66% of the volume free. Its L0 files are the
residue of the last load and will compact on a housekeeping run.

## Virtual graphs and attachment

`dbms.vgraph.list()` returns one row per virtual graph definition on the
server (not per stored graph).

| Field | Values |
| --- | --- |
| kind | the source: `duckdb`, `ducklake`, `files`, `redshift`, `databricks`, `unity`, `fabric` |
| status | `ok`: served, queries work. `credentials_required`: a warehouse source whose credentials were not set since the last start (credentials are never stored on disk). `failed`: the source did not open or a check failed. `not_loaded`: defined but not yet served |
| credentials | `present`, `required`, or `not_needed` (the kind takes none, or the environment supplies them) |

`attached` is not a column of that list. It comes from the stored graph's
attachment set (`db.hybrid.status()`): a virtual graph is attached when a
hybrid definition on a stored graph names it. A virtual graph with status `ok`
that is **not attached** is healthy and queryable on its own, but queries on
the stored graph cannot reach it. In the example, the four attached graphs
(`fed-unity-...`, `fed-fabric-...`, `fed-redshift-...`, `lake`) are joined to
the stored graph; `t6-databricks` and `t6-redshift` are `ok` but unattached,
which is normal for ones kept for direct use or tests. A graph that should be
attached but is not is the thing to act on.

A warehouse kind at `credentials_required` after a restart needs
`dbms.vgraph.setCredentials` again. `failed` carries the reason in
`db.hybrid.status().detail`.

## Indexes

`db.showIndexes()` lists each declaration with a state: `READY` or
`RANGE READY` (usable), `POPULATING` (online backfill still running, queries
scan), `DECLARED` (no build, queries scan) and `VALUE TOO LARGE` (relationship
index stopped, queries scan). **4 of 4 ready** means every declared index
serves queries. Act on anything else that stays that way after a load. See
[connected workspace](../connected-status.md#index-declarations-and-readiness).
