# Reads on a stored graph larger than the cache

This guide covers Cypher reads (lookups, expansions, joins, counts and
aggregates) when the RocksDB store is larger than the block cache: a fixed
memory budget in front, the rest of the graph on disk.

## What keeps reader memory inside the budget

```text
            memory.cache (one shared LRU cache)   
 ┌──────────────────────────────────────────────────────────────┐
 │ memtables (memory.memtables, charged inside)                  │
 │ pinned: top-level index/filter partitions, L0 index/filter    │
 │ index + filter partitions (inserted with high priority)       │
 │ data blocks                                                   │
 └──────────────────────────────────────────────────────────────┘
                     │ miss
                     ▼
        SST files on disk (OS page cache, not counted)
```

- **Index and filter blocks are charged to the block cache.** Previously every
  open SST kept its whole index in table-reader memory outside
  `memory.cache`, so that memory grew with the data. Now index and filter
  blocks are partitioned and live in the cache; a read loads only the
  partitions it touches. This bounds memory; it is not a speedup (on the
  benchmark below the storage options made no measurable difference in
  latency). The cache is an LRU cache (since 0.40.0; HyperClockCache
  before), because lowering its capacity under memory pressure evicts at once.
  High priority puts these blocks in the LRU's high-priority pool.
- **Bloom filters on upper levels only** (10 bits per key, whole key). The last
  level, which holds most keys, has none: graph reads look up keys that exist.
  Filters exist for files written by recent flushes and compactions above the
  last level. There is no prefix extractor: every range scan already stops at
  an explicit upper bound, and a prefix extractor would change what an
  unbounded seek returns.
- **A label scan's own value answers its property and visibility reads.** A
  `MATCH (n:Label)` scan already holds each node's stored bytes; `n.prop`,
  `WHERE n.prop …`, grouping, aggregates, `ORDER BY` and the ACL check of that
  node decode those bytes instead of reading the row again, and a restricted
  reader's visibility is decided once per scanned node. Nothing is copied or
  retained, so the query budget is unchanged. This is where the measured gain
  comes from.
- **A node bound by a lookup or an expansion reads its row once.** For a node
  found by entity id, an index or an expansion, a binding that reads the row
  more than once (`UNWIND $ids AS id MATCH (n:L {entity_id: id}) RETURN n.a,
  n.b, …`, a restricted reader's ACL check plus properties) makes the step
  read the row once per binding from then on, pinned, and decode every read
  from it; a step whose bindings stop reading the row stops. Reads after a
  `SET`, `ORDER BY` or aggregation in the same statement run after the
  binding and read the row again, so they see the statement's writes.

These table options apply to SST files RocksDB writes from now on, as it
flushes and compacts; there is no separate rewrite step. A store written by an
older build opens and reads identically (the test
`a_store_written_with_the_previous_table_options_reads_identically` checks it
file by file). An older binary can open a store written with these options,
but measured about 1.8 times slower on ACL-heavy reads; plan a downgrade with
that in mind.

**Upgrading a large store.** Index and filter blocks now count against
`memory.cache`, including those of files written by 0.29, until compaction
rewrites them. A cache sized only for data blocks on a large store will see
more misses after the upgrade; this case was not measured. Size the cache for
data plus index and filter blocks (the table below) before upgrading.

## Recipe: 8 GiB of cache, the rest on disk

| Key | Value | Why |
| --- | --- | --- |
| `memory.cache` | `8GiB` | Data blocks, index and filter partitions, pinned L0 metadata, memtables |
| `memory.memtables` | `512MiB` (read-mostly) to `1GiB` (heavy ingest) | Charged inside the cache, not added to it |
| `memory.query` | `2GiB` | Query reservations; separate from the cache |
| `memory.ingress` | `512MiB` | Bolt input; separate |
| container limit | cache + query + ingress + 2 GiB | RocksDB native allocations, pinned overshoot, allocator, connections |

What the cache holds, per 100 GiB of SST data with the default 16 KiB blocks
and about 100 bytes per key (estimates from the RocksDB formats, not
measurements):

| Part | Size | Behavior |
| --- | --- | --- |
| Top-level index and filter partitions | ~2 MiB | Pinned |
| L0 index and filter blocks | ~3 MiB per L0 file per family; normally a few files, up to 64 files per family while ingest stalls (~170 MiB per family, ~0.5–1 GiB across the busy families) | Pinned |
| Index partitions | ~150 MiB if all are hot | Evictable |
| Filter partitions | 1.25 bytes per upper-level key, ~125 MiB for 100M keys | Evictable, loaded on demand |
| Data blocks | the rest | Evictable |

The cache is not strict-capacity: pinned blocks and memtable reservations can
push its usage, and the process RSS, above `memory.cache` during an ingest
stall. Keep the container headroom above, or a cache much larger than the
pinned L0 bound; small caches (64–256 MiB) can be dominated by it.

The OS page cache also holds recently read SST files. It is not part of the
process RSS budget and the kernel reclaims it under pressure; on a machine
whose RAM is smaller than the data, reads that miss both caches go to disk.

## Counts and restricted scans

Whole-label counts come from exact metadata, and a label
whose every source table the reader cannot read is skipped without a scan. A
restricted reader still checks one ACL row per scanned node, but reads those
rows in id order beside the node rows instead of one lookup each.

## Hops in memory

A quarter of `memory.cache` keeps [hot nodes and relationship lists](memory-defaults.md#hot-nodes-and-relationship-lists),
so a hop does not search RocksDB blocks again, and a last hop that is only counted builds no
rows. CPU per query, 200,000 nodes and 3 million relationships that fit a 1 GiB cache,
`crates/cypher/examples/hops.rs`, Linux container with 2 CPUs, median of seven runs alternating
0.45 and this version on a busy machine:

| Query (`KNOWS`, from the given ids) | 0.45 | Now | Times less |
| --- | --- | --- | --- |
| 500 nodes by id, a property | 5.5 ms | 5.2 ms | 1.1 |
| 1 hop from 300 nodes, `count(*)` | 12.0 ms | 2.9 ms | 4.1 |
| 1 hop from 300 nodes, `sum(b.age)` | 37 ms | 6.1 ms | 6.1 |
| 2 hops from 40 nodes, `count(*)` | 28 ms | 2.8 ms | 10 |
| 2 hops from 40 nodes, `sum(b.age)` | 296 ms | 53 ms | 5.5 |
| 2 hops from 40 nodes, one row each (38,516) | 182 ms | 89 ms | 2.0 |
| 3 hops from 5 nodes, `count(*)` | 58 ms | 3.7 ms | 16 |
| 3 hops from 5 nodes, `sum(b.age)` | 474 ms | 117 ms | 4.0 |
| 3 hops from 5 nodes, `count(DISTINCT b)` | 119 ms | 65 ms | 1.8 |
| `*1..3` from 5 nodes, `count(*)` | 76 ms | 6.1 ms | 12 |

With a cache much smaller than the graph the gain goes away: with 64 MiB, three hops with a
property cost 5 to 9% more than in 0.45, and three hops with a count 1.3 times less (two runs
each).

## Large sorts, group-bys and DISTINCT

When a grouping, a `DISTINCT` or an `ORDER BY`, with or without `LIMIT`, outgrows
its share of `memory.query`, it now writes partial results to temporary files under
`<data_dir>/.spill/query` and merges them, instead of refusing. The answer is
the same as in memory. The files are removed when the query ends, fails or
times out, and at startup. `server.query_spill_mib` caps the total size on
disk (16 GiB by default; 0 turns spilling off, which brings back the refusal).
A result on disk is streamed to the client. What still has to fit in memory: one
group's `collect()` list or `DISTINCT` set, and a result followed by `UNION`.
One collected list must fit in `memory.query` even when the query slices it
(`collect(x)[0..N]`); the error names the limit.

`EXPLAIN <query>` now works on stored graphs too: it returns the plan without
running it, and shows how each pattern finds its nodes (`Scan`, `EntityEq`,
`IndexEq(status)` and so on).

## Sizing a large store (light process, large disk)

```mermaid
flowchart LR
  Q["queries"] --> P["process: cache ≤ 2 GiB<br/>memtables ≤ 256 MiB<br/>query pool"]
  P -->|miss| OS["OS page cache<br/>(compressed SST blocks,<br/>not counted in RSS)"]
  OS -->|miss| D["disk: SST files<br/>LZ4 upper levels, Zstd last level"]
```

The process stays small; the data lives on disk, and the operating system
caches what is hot. Use these settings as a starting point and test them with your data and queries.

| Setting | Value | Why |
| --- | --- | --- |
| `memory.cache` | 1–2 GiB (default caps at 2 GiB) | index and filter partitions plus hot data blocks; long scans bypass it |
| `memory.memtables` | 128–256 MiB (default caps at 256 MiB) | charged inside the cache; larger only speeds bulk writes |
| `memory.query` | 1/4 of the container | per-query allocation pool; large sorts, group-bys and DISTINCT spill to disk above it (`server.query_spill_mib`) |
| `memory.limit` | 90% of the container (detected) | above 80% the server sheds the cache and purges the allocator every second |
| container memory | 4–8 GiB for the process, plus what you want as page cache | the page cache is what makes a disk-bound store fast |
| disk | local NVMe, at least 2x the store for compaction headroom | the last level holds about 90% of the data |

Compression is per level (LZ4 above, Zstd on the last level) and index and
filter blocks are partitioned, so table-reader memory does not grow with the
data. Exact counts (`CALL db.counts()`) and whole-label `count()` cost no scan;
`db.storage()` reports per-family size and estimated keys.

Measured on a synthetic store (22 M nodes, 30 M relationships, 1.2 GB on disk,
`crates/store/examples/synth_graph.rs`), 0.40.0-beta.6 → beta.7, best of three:

| Query | beta.6 | beta.7 |
| --- | --- | --- |
| `MATCH (t:Ticket) RETURN count(t)` (20 M) | 0.95 s | < 1 ms |
| `MATCH (n) RETURN count(n)` | 4.4 s | < 1 ms |
| `MATCH ()-[r:OPENED_BY]->() RETURN count(r)` | 5.2 s | < 1 ms |
| restricted reader, label of a blocked table | 12–14 s (scan) | 1 ms |
| group by `t.status` over 20 M | 2.0 s | 2.1 s |
| 1 hop from a 20 k-degree hub; 3 and 4 hops | 4 ms; ≤ 1 ms | same |

Not measured: a store larger than the host's page cache.
