# Hybrid graphs: goals G1 to G6

Measures the M1 goals of the [hybrid-graph design](../../docs/design/2026-12-04-hybrid-graphs.md):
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

## Result (2026-12-04)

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
