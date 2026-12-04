# Reads on a stored graph larger than the cache

This guide covers Cypher reads (lookups, expansions, joins, counts and
aggregates) when the RocksDB store is much larger than the block cache: a
fixed memory budget in front, the rest of the graph on disk.

## How the store keeps reads inside the budget

```text
            memory.cache (one shared block cache)
 ┌──────────────────────────────────────────────────────────────┐
 │ memtables (memory.memtables, charged inside)                  │
 │ index + filter partitions   high priority, evicted last       │
 │   └─ top-level index/filter and L0 blocks: pinned             │
 │ data blocks                 evicted first by large scans      │
 └──────────────────────────────────────────────────────────────┘
                     │ miss
                     ▼
        SST files on disk (OS page cache, not counted)
```

- **Index and filter blocks live in the block cache.** Previously every open
  SST kept its whole index outside the cache, so reader memory grew with the
  data. Now both are partitioned and charged to `memory.cache`; only the
  partitions a read touches are loaded. The small top-level partitions and L0
  blocks stay pinned, and index/filter blocks are cached with high priority.
- **Whole-key Bloom filters** (10 bits per key, about 1% false positives) let
  a point read skip upper-level SSTs that do not hold the key. The last level,
  which holds most keys, has none: graph reads look up keys that exist, and
  measured at a 64 MiB cache, full filters took about a quarter of it and
  slowed label and ACL-checked scans. There is no prefix extractor: every
  range scan already stops at an explicit upper bound, and a prefix extractor
  would change what an unbounded seek returns.
- **A label scan's own value answers its property and visibility reads.** A
  `MATCH (n:Label)` scan already holds each node's stored bytes; `n.prop`,
  `WHERE n.prop …`, grouping, aggregates, `ORDER BY` and the ACL check of that
  node decode those bytes instead of reading the row again, and a restricted
  reader's visibility decision is made once per scanned node. Nothing is
  copied or retained, so the query budget is unchanged. Expansion targets and
  `RETURN n` still read each row with a point read.

These table options apply to SST files written from now on. A store written
by an older build opens and reads identically (the test
`a_store_written_with_the_previous_table_options_reads_identically` checks it
file by file). To give its existing files filters and the partitioned index,
stop the server and run:

```sh
brainwire db compact <graph>
```

It rewrites every SST once and needs free disk for a second copy while it runs.
Older binaries can still open the compacted store.

## Recipe: 8 GiB of cache, the rest on disk

| Key | Value | Why |
| --- | --- | --- |
| `memory.cache` | `8GiB` | Data blocks, index and filter partitions, and memtables |
| `memory.memtables` | `512MiB` (read-mostly) to `1GiB` (heavy ingest) | Charged inside the cache, not added to it |
| `memory.query` | `2GiB` | Query reservations; separate from the cache |
| `memory.ingress` | `512MiB` | Bolt input; separate |
| container limit | cache + query + ingress + 2 GiB | RocksDB native allocations, allocator overhead, connections |

What the cache holds, per 100 GiB of SST data with the default 16 KiB blocks
and about 100 bytes per key (estimates from the RocksDB formats, not
measurements):

| Part | Size | Behavior |
| --- | --- | --- |
| Top-level index and filter partitions | ~2 MiB | Pinned |
| Index partitions | ~150 MiB if all are hot | High priority |
| Filter partitions | 1.25 bytes per upper-level key, ~125 MiB for 100M keys | High priority, loaded on demand |
| Data blocks | the rest | Evicted first |

The OS page cache also holds recently read SST files. It is not part of the
process RSS budget and the kernel reclaims it under pressure; on a machine
whose RAM is smaller than the data, reads that miss both caches go to disk.

## Measured effect

On a synthetic 4M-node, 4M-relationship graph (about 590 MB of SST data) with
a 64 MiB cache, label scans that read properties got 2.4–7 times faster
(grouping, aggregates, top-k), for unrestricted and ACL-restricted readers,
a restricted label count about 30% faster and a two-hop join count 10–20%
faster. Point lookups, single-node hops
and keyset pages were unchanged within noise. Every query returned identical
rows. These are interleaved runs on a busy shared host; the table and the
script to rerun them are in the [stored-read benchmark](../benchmarks/stored-reads/README.md).

Not yet changed: expansion targets and `RETURN n` read each row with a point
read, a restricted reader still reads one ACL row per scanned node, and
`count(*)` by label scans the label (no exact per-label statistic exists).
