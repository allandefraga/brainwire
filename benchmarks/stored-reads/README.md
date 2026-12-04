# Stored-graph read benchmark

Cypher read latency over Bolt on a stored graph larger than the block cache,
interleaved between builds. See [the guide](../../docs/stored-read-performance.md)
for what the store does and the configuration recipe.

```sh
export PYTHON=/path/to/python-with-neo4j-driver AUTH_FILE=policy.json
export BENCH_ARGS="--user reader --token-file tokens.json --token-key reader \
  --graph g --readers readers.json --labels A,B,C,D --rels AB,AC,DC \
  --group-prop brand --num-prop year --rank-prop rank"
M=BRAINWIRE_MEMORY_CACHE=64MiB,BRAINWIRE_MEMORY_MEMTABLES=16MiB
benchmarks/stored-reads/run.sh out 3 \
  old=/path/old-brainwire:/path/store-written-by-old:$M \
  new=/path/new-brainwire:/path/store-compacted-by-new:$M
```

Each round clones each store, starts `serve`, runs `bench.py`, samples RSS
every 200 ms and stops the server; `summarize.py` prints medians, peak RSS and
whether every query returned identical rows in every variant. "First" is the
first execution of each query after server start; earlier queries have
already warmed the block cache, and the OS page cache is not purged. `readers.json` maps a reader name to the
`brainwire_visibility` metadata a visibility delegate sends (`null` runs as the
session identity).

`bench.py` expects label A with relationships AB (A→B) and AC (A→C), and label
D with DC (D→C); B has a string property for grouping and a numeric one for
aggregates and top-k, A a numeric property for the join filter.

## Results

Synthetic graph: 4 labels of 1,000,000 nodes and 4 relationship types,
3,970,000 relationships, ACL lists on every node, about 590 MB of SST data,
all of it in the OS page cache (block-cache misses cost decompression, not
disk I/O). Three interleaved rounds per cache size, warm medians in ms, host
load 7–28. `old` = the v0.29.0-beta.1 binary on the store as it wrote it;
`new` = this change on the same store. Every query returned identical rows in
both. `restricted` is a visibility delegate reading as one principal with an
entry-strict policy.

| Query / reader | 64 MiB old | 64 MiB new | 1 GiB old | 1 GiB new |
| --- | ---: | ---: | ---: | ---: |
| count grouped by property / all | 292 | 118 | 533 | 70 |
| count grouped by property / restricted | 1,310 | 532 | 1,518 | 514 |
| avg/min/max of a property / all | 723 | 162 | 605 | 159 |
| avg/min/max of a property / restricted | 2,806 | 602 | 2,545 | 479 |
| count by label / all | 65 | 71 | 33 | 34 |
| count by label / restricted | 521 | 530 | 413 | 472 |
| 1-hop from 1,000 seeds / restricted | 145 | 141 | 33 | 41 |
| keyset page of 500 / restricted | 19 | 21 | 12 | 12 |

Read-before-upsert shape (`--row-props`): `UNWIND $ids AS id MATCH (n:A
{entity_id: id}) RETURN n.entity_id` plus 21 properties (9 present, 12 absent),
1,000 ids per statement, 20 executions per round, three interleaved rounds,
median ms per statement:

| Cache / reader | old | new |
| --- | ---: | ---: |
| 1 GiB / all | 26.6 | 14.7 |
| 1 GiB / restricted | 61.5 | 17.1 |
| 64 MiB / all | 27.8 | 16.9 |
| 64 MiB / restricted | 62.4 | 17.7 |

`RETURN n` for the same 1,000 ids did not change (12.6 → 13.5 ms and
15.7 → 16.3 ms at 1 GiB, within the spread). Expansion-heavy queries (1- to
3-hop, the join count) measured the same before and after this read-once
binding, within the spread.

The same new binary on a store whose files were rewritten with the new table
options measured within the round spread of these numbers: the table options
bound memory, they did not change latency here.
