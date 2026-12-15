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
  latency). The cache is an LRU cache (since 0.40.0-beta.7; HyperClockCache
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

## Measured effect

Synthetic graph of 4M nodes and 4M relationships, about 590 MB of SST data,
three interleaved rounds per configuration. The whole store fit in the OS
page cache, so a block-cache miss cost decompression, not disk I/O:
**disk-bound latency was not measured**, and the 8 GiB recipe above is sized
from the formats, not from a run at that scale.

Label scans that read properties got 2.3–5 times faster for unrestricted and
ACL-restricted readers, at 64 MiB and at 1 GiB of cache; the gain comes from
the scan-bytes change, not from the table options. A 1,000-id read of 22
columns by entity id got 1.6–1.8 times faster unrestricted and 3.5 times
faster for a restricted reader. Label counts, batched
1-hop lookups and keyset pages did not change measurably. Every query returned
identical rows. Table and script: [stored-read benchmark](../benchmarks/stored-reads/README.md).

Not changed: a restricted reader still reads one ACL row per scanned node,
and `count(*)` by label scans the label (no exact per-label statistic exists).
