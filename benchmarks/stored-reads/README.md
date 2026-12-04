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
first execution after server start: the OS page cache is not purged, so it is
cold for the block cache only. `readers.json` maps a reader name to the
`brainwire_visibility` metadata a visibility delegate sends (`null` runs as the
session identity).

`bench.py` expects label A with relationships AB (A→B) and AC (A→C), and label
D with DC (D→C); B has a string property for grouping and a numeric one for
aggregates and top-k, A a numeric property for the join filter.

## Results

Synthetic graph: 4 labels of 1,000,000 nodes and 4 relationship types,
3,970,000 relationships, ACL lists on every node, about 590 MB of SST data.
Block cache 64 MiB with 16 MiB memtables inside it (data about nine times the
cache). `old` = the v0.29.0-beta.1 binary on the store as it wrote it; `new` =
this change on the same store after `brainwire db compact`. Two interleaved
rounds, medians in milliseconds, on a shared 10-core machine with a load
average far above its core count: read these as directions, and rerun with
three or more rounds on an idle host before quoting them. `restricted` is a
visibility delegate reading as one principal with an entry-strict policy.

| Query | Reader | old first | old warm | new first | new warm |
| --- | --- | ---: | ---: | ---: | ---: |
| point lookup by entity id | all | 11.3 | 4.4 | 7.5 | 1.2 |
| point lookup by entity id | restricted | 1.2 | 1.3 | 1.2 | 1.0 |
| 1-hop from 1,000 seeds | all | 733 | 236 | 784 | 211 |
| 1-hop from 1,000 seeds | restricted | 218 | 256 | 292 | 174 |
| join A→C←D, count | all | 6,730 | 5,680 | 3,896 | 4,475 |
| join A→C←D, count | restricted | 28,723 | 25,888 | 23,818 | 23,277 |
| count by label | all | 97 | 90 | 87 | 77 |
| count by label | restricted | 1,685 | 1,450 | 1,006 | 1,034 |
| count grouped by property | all | 866 | 581 | 148 | 240 |
| count grouped by property | restricted | 2,634 | 2,676 | 954 | 843 |
| avg/min/max of a property | all | 1,811 | 1,573 | 199 | 213 |
| avg/min/max of a property | restricted | 5,324 | 5,805 | 942 | 2,109 |
| `ORDER BY prop DESC LIMIT 20` | all | 1,060 | 1,046 | 316 | 376 |
| `ORDER BY prop DESC LIMIT 20` | restricted | 3,867 | 3,843 | 1,737 | 1,402 |
| keyset page of 500 | all | 47 | 29 | 35 | 27 |
| keyset page of 500 | restricted | 35 | 22 | 53 | 26 |

Single-node 1/2/3-hop queries stayed at 1–4 ms in both (Bolt round trip
dominates; this graph has degree one to three). Every query returned
identical rows in both builds. Peak RSS during the suite: 152 MiB (old) and
170 MiB (new); the configured accounted budget (cache + query + ingress) was
several GiB, so both stayed inside it. Peak RSS here is dominated by query
and result memory, not by the cache.

With a comfortable 1 GiB cache (the whole store fits; one interleaved round),
warm medians old → new: count grouped by property 320 → 71 (all) and
2,009 → 921 (restricted); avg/min/max 1,016 → 175 and 5,152 → 876;
`ORDER BY … LIMIT 20` 708 → 143 and 4,194 → 815; join count 3,940 → 3,320 and
9,184 → 8,952; count by label 53 → 36 and 677 → 837; 1-hop from 1,000 seeds
45 → 48 and 54 → 80; point lookups and single-node hops unchanged at 1–2 ms.
Peak RSS 1,061 MiB (old) and 1,063 MiB (new), the cache being full.
