# Hybrid graphs: goals G1 to G6

Measures the goals of the [hybrid-graph design](../../docs/design/2026-12-04-hybrid-graphs.md):
a stored label A, a virtual label B, and a link L from A to B, against the same
query on an all-virtual graph, plus stored queries with and without the
attachment.

## Setup

Starting from a virtual graph definition `all.json` with labels A and B and an
edge type L from A to B:

```sh
# The virtual labels except A (and no edges touching A): the attached graph.
brainwire vgraph create lakev --mapping lake.json
# A alone, copied into the stored graph `hyb` with the bulk loader.
brainwire vgraph create seed --mapping seed.json
brainwire vgraph materialize seed --into hyb
# L becomes a link (its table, key and endpoints as in all.json).
brainwire hgraph attach hyb --definition hybrid.json
# The all-virtual graph for comparison.
brainwire vgraph create all --mapping all.json
```

Then, with a policy that grants the reader `hyb`, `lakev` and `all`:

```sh
BENCH_ARGS="--user U --token-file tokens.json --token-key K --readers readers.json \
  --hybrid hyb --virtual all --a A --b B --link L --prop p" \
AUTH_FILE=policy.json run.sh OUT 3 path/to/brainwire DATA_DIR hyb
```

`readers.json` maps reader names to `brainwire_visibility` maps: the first is
unrestricted, the second restricted (G5). Each round serves the data directory
as is and runs every goal, hybrid and all-virtual alternating per query; then
serves it with the attachment moved aside and runs G6 again. `run.sh` prints the
medians per variant.

To compare two builds on the same data directory, `ab.sh` runs every goal with
each binary in turn per round (then G6 without the attachment):

```sh
BENCH_ARGS="..." AUTH_FILE=policy.json \
  ab.sh OUT 3 DATA_DIR hyb base=path/to/old/brainwire new=path/to/new/brainwire
```

G3b, an unanchored count over every A (`MATCH (a:A)-[:L]->(b:B) RETURN
count(b)`), is measured beside the goals: it is the shape of rule 8, where the
bind join receives every stored key.

## Result, M2 with batched entity-id anchors (2026-12-07)

The release candidate (M2, warehouse sources and the batched stored `IN`
anchor merged) against v0.31.0-beta.1 (M1), `ab.sh` as above, 3 rounds,
medians in ms, on a quieter machine (load average 3.6 to 5.1 at the end of
each round).

| Goal | M1 hybrid | M1 all-virtual | candidate hybrid | candidate all-virtual | Target | met |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| G2 one key, cache off | 13.4 | 12.9 | 13.2 | 12.1 | ≤ 1.2x | yes (1.09x) |
| G3 10,000 ids, `count(b)` | 248.9 | 60.9 | 51.9 | 61.6 | ≤ 2x | yes (0.82x, 0.87x, 0.84x per round) |
| G4 lake first, `LIMIT 100` | 31.3 | 51.6 | 31.8 | 48.4 | ≤ 1.2x | yes (0.66x) |
| G5 restricted G2 / G3 / G4 | 13.5 / 297.4 / 32.6 | | 13.3 / 91.7 / 20.4 | | ≤ 1.25x unrestricted | G2 yes, G3 no (1.77x; all-virtual 1.47x), G4 yes |
| G6 count / keyset / point (with the attachment) | 29.2 / 3.9 / 0.5 | | 34.6 / 3.5 / 0.4 | | within 3% of without (32.7 / 3.9 / 0.4) | within noise |
| G3b every A, `count(b)` | 4,384 | 62.5 | 1,517 | 62.0 | none | |

G3 is now faster on the hybrid graph than on the all-virtual one: the 10,000
stored entity ids are resolved by batched point reads and the `IN` list is
probed through a hash index, so the stored side no longer dominates. With
G3 this fast, the restricted run's ACL work (in SQL and on the stored side)
is a larger share, and G5's G3 is over its 1.25x target. A separate 5-round
A/B of the stored G6 queries alone gave a count of 31.6 ms (M1) against
32.7 ms (candidate), slower in each round by 0.3 to 5 ms; keyset and point
lookups are equal.

## Result, M2 (2026-12-07)

The same dataset and setup (A stored, B virtual with 11 mapped properties, L a
link; DuckDB limited to 2 GiB, no cache), `ab.sh` with the M1
build (`base`, v0.31.0-beta.1) and the M2 build alternating, 3 rounds, medians
in ms. The machine was shared with other builds (load average 20 to 80 during
the run), so absolute times are high; compare within a column pair.

| Goal | M1 hybrid | M1 all-virtual | M2 hybrid | M2 all-virtual | Target | M2 met |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| G2 one key, cache off | 25.4 | 25.2 | 21.1 | 20.6 | ≤ 1.2x | yes (1.02x) |
| G3 10,000 ids, `count(b)` | 1,244 | 212 | 468 | 134 | ≤ 2x | no (2.6x per round, median) |
| G4 lake first, `LIMIT 100` | 56.2 | 190.5 | 52.1 | 117.6 | ≤ 1.2x | yes (0.44x) |
| G5 restricted G2 / G3 / G4 | 19.9 / 662 / 108 | | 21.0 / 525 / 33.6 | | ≤ 1.25x unrestricted | G2 yes, G3 1.12x yes, G4 yes |
| G6 count / keyset / point (with the attachment) | 64.4 / 7.3 / 1.1 | | 51.3 / 9.2 / 0.9 | | within 3% of without (46.7 / 7.7 / 1.0) | within noise, see below |
| G3b every A, `count(b)` | 12,731 (timed out at 30 s in 2 of 3 rounds) | 309 | 5,225 | 121 | none | |

G3 per round (hybrid / all-virtual): M1 5.9x, 3.7x, 5.9x; M2 2.2x, 5.9x,
2.6x. The hybrid side is 2.1x to 2.7x faster than M1 in every round: the
fragment returns one `(key, count)` row per stored key instead of every B
node with its 11 properties. What remains is the stored side: on a quieter
machine (load 17), `MATCH (a:A) WHERE a.entity_id IN $ids RETURN count(a)`
alone took 198 ms of G3's 286 ms (all-virtual count 110 ms): ten thousand
entity-id point reads in RocksDB, one at a time. Batched point reads
(`multi_get`) in the stored `IN` anchor are the next step for G3; they would
speed up the same query on a stored graph too.

G6 is the same stored queries on the same store; with and without the
attachment they differ by less than the spread between rounds (the M2 count
ran 58.9, 51.3, 40.0 ms with the attachment and 85.6, 46.7, 44.0 ms without).

Prefetch of the next bind batch was not built: in G3 there is one batch, and
in G3b the stored side (a scan of 1,000,000 A reading `entity_id`: 91 ms) is
a small part of a 2 to 6 s run, which DuckDB dominates with one scan of the
link and B tables per 65,536-key batch (a sample of the server during G3b
shows DuckDB's hash join and string decompression as the only busy code), so
overlapping the stored side would save a few percent at most. Fewer, larger
batches for partial aggregates were tried (up to 1,048,576 keys, memory
permitting) and measured slower in two interleaved rounds (unrestricted G3b
6.06 -> 9.75 s and 5.94 -> 11.48 s), so batches stay at 65,536 keys. Running
the fragment once without keys (one grouped statement over the whole link
table, then one hash lookup per stored row) is the next thing to try for
G3b. G1 is still not run: link tables are not cached.

## Result, M1 (2026-12-04)

Synthetic dataset: four labels and four relationship types of 1,000,000 rows
each, UUID keys, ACL lists, in a directory of DuckDB files, no local cache. A is
the label materialized as stored (3.4 s with the bulk loader), B a 1,000,000-row
virtual label, L the 1,000,000-row edge table between them. 3 interleaved
rounds, medians, a shared 10-core machine (load average 8 to 18), DuckDB limited
to 2 GiB.

| Goal | Query | Hybrid | All-virtual | Target | Met |
| --- | --- | ---: | ---: | --- | --- |
| G2 | one A by entity id, `-[:L]->(b:B) RETURN b`, cache off | 13.6 ms | 17.7 ms | ≤ 1.2x | yes (0.77x) |
| G1 | the same, cache on | not run | | p50 ≤ 20 ms, ≤ 1.2x | see below |
| G3 | 10,000 ids, `RETURN count(b)` (all-virtual: every A) | 267 ms | 80.9 ms | ≤ 2x | no (3.3x) |
| G4 | `(b:B)<-[:L]-(a:A) WHERE b.p = $v RETURN a.entity_id LIMIT 100` | 37.9 ms | 65.5 ms | ≤ 1.2x | yes (0.58x) |
| G5 | G2 / G3 / G4, restricted reader | 13.5 / 314 / 37.6 ms | 17.6 / 109 / 90.1 ms | ≤ 1.25x the unrestricted hybrid | yes (0.99x / 1.18x / 0.99x) |

G6, stored queries on A, the same server and store with and without the
attachment (no source pinned):

| Query | With attachment | Without | Target |
| --- | ---: | ---: | --- |
| `MATCH (a:A) RETURN count(a)` | 39.0 ms | 39.9 ms | within 3% |
| keyset page of 500 ids | 4.1 ms | 4.3 ms | within 3% |
| point lookup | 0.5 ms | 0.5 ms | within 3% |

G1 was not run: in M1 link tables are always read from the source (the local
cache does not copy them), so a cached run reads the same tables as G2 for the
link. G3 misses its target: the hybrid plan reads 10,000 stored ids, sends them
in one batch through the key table, and returns every matched B node whole to
the stored executor, which counts them; the all-virtual query is one DuckDB
aggregate. Partial aggregation in the fragment (M2) and returning only the
columns a query reads are the planned fixes.
