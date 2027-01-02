# Benchmarks

Use this page to choose a test and find its results. The comparison with Neo4j
uses LDBC data and a graph we generate; every other workload is synthetic. Each result applies to the exact binary, data and environment named
in its report; an older report does not qualify the current version.

## Brainwire 0.46 and Neo4j Community

In short: Neo4j is ahead on several short reads, on small writes, on offline import and on a sorted
page with permissions. Brainwire is ahead on most of the analytical queries, on reads with many
clients, on counts with permissions, and on memory and disk.

Brainwire is commit `14023cd1`. Release 0.46.0 adds one engine fix after it, to the queue where queries
wait for memory; the social network reads before and after gave the same answers, with throughput ratios
of 0.99 to 1.05 ([the six runs](https://github.com/allandefraga/brainwire/releases/tag/v0.46.0)). Neo4j is Community 5.26, the long-term
release (5.26.33); we did not test the current 2026.11. Measured up to 2027-01-01.

### What to know before the numbers

- **We wrote the kit.** It is in [benchmarks/neo4j](benchmarks/neo4j/README.md). The data generator,
  the substitution parameters and the definitions of the social network reads come from the LDBC
  Social Network Benchmark (SNB), Interactive workload v1, published by the
  [Linked Data Benchmark Council](https://ldbcouncil.org). The Cypher is ours, and both engines get the same text.
- **The reads are based on LDBC SNB, not an official (audited) LDBC result.** We
  changed the schema and some queries, left out complex read 14 and ran no updates.
- **Same limits.** Each engine ran in a container with 4 CPUs, 4 GiB and no swap, on one Apple M5
  laptop, through Docker's Linux virtual machine, with the same Bolt driver.
- **Neo4j had a small page cache.** Its memory comes from its own `memory-recommendation` tool: a
  heap of 2 GiB and a page cache of 512 MiB. Its stores (1,525 MiB for the social network, 579 MiB
  for our graph) fit in the container but not in that cache. We tested neither a larger cache nor
  larger stores.
- **We had seen the queries.** After earlier measurements we made Brainwire faster where it was
  slow, and did nothing of the kind for Neo4j.
- **Five full runs of each engine,** in alternating order. Tables show medians. The ratio is
  Brainwire / Neo4j: for a time or a size, lower is better for Brainwire; for a rate (↑), higher is.
  In brackets is the 95% interval of the ratio. An engine is *ahead* when that interval leaves out
  1. Answers were compared wherever both engines finish, and all were equal.

### Social network reads

Based on LDBC SNB Interactive v1, scale factor 1: 3.2 million nodes and 17.3 million relationships.
**These are not LDBC Benchmark Results**: based on LDBC SNB, not an official (audited) LDBC result. One client, warm, median time.

**Neo4j ahead: 8 of 20**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IC4 | 4.43 | 8.39 | 1.89 (1.76 to 2.02) |
| IC1 | 4.18 | 6.21 | 1.48 (1.34 to 1.56) |
| IC2 | 12.3 | 16.5 | 1.33 (1.28 to 1.50) |
| IS2 | 1.94 | 2.43 | 1.25 (1.14 to 1.31) |
| IS6 | 0.63 | 0.75 | 1.19 (1.05 to 1.26) |
| IC11 | 5.08 | 5.87 | 1.16 (1.10 to 1.20) |
| IS5 | 0.58 | 0.62 | 1.07 (1.01 to 1.15) |
| IC3 | 510 | 542 | 1.06 (1.04 to 1.12) |

**No clear difference: 6 of 20**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IS7 | 0.61 | 0.64 | 1.06 (0.96 to 1.21) |
| IC9 | 438 | 441 | 1.01 (0.98 to 1.05) |
| IS4 | 0.63 | 0.63 | 1.00 (0.95 to 1.14) |
| IS3 | 1.26 | 1.19 | 0.94 (0.81 to 1.10) |
| IS1 | 0.70 | 0.66 | 0.94 (0.82 to 1.02) |
| IC8 | 1.33 | 1.23 | 0.93 (0.88 to 1.01) |

**Brainwire ahead: 6 of 20**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IC13 | 0.90 | 0.78 | 0.87 (0.75 to 0.97) |
| IC12 | 51.8 | 41.8 | 0.81 (0.77 to 0.86) |
| IC5 | 696 | 466 | 0.67 (0.65 to 0.69) |
| IC10 | 66.5 | 39.0 | 0.59 (0.57 to 0.65) |
| IC7 | 539 | 189 | 0.35 (0.33 to 0.35) |
| IC6 | 990 | 116 | 0.12 (0.12 to 0.12) |

- At p99, Neo4j is ahead in 6 of the 20, by up to 4.51 times (IC4).
- Right after a restart, Neo4j is ahead in 3, Brainwire in 14, and 3 show no clear difference. The cache of the virtual machine stays warm.
- In a mix of these reads, Brainwire answers 1.07, 1.20 and 1.21 times as many per second with 1, 8
  and 32 clients.
- After the warm reads the container of Brainwire holds 1,672 MiB and that of Neo4j 3,136 MiB, of
  which 2 GiB are the heap its tool recommends.
- We compare no load time here: one load was offline and the other online.

### Permissions, writes and recovery

LDBC SNB has no permissions, so these use a graph of our own: 1 million nodes and 4 million
relationships. This does not compare security features. Neo4j's fine-grained access control is in
its Enterprise edition, which we did not test. Here the permission is a predicate in its queries,
the best of the forms we tried. A principal is a name that a reader holds, such as a group.

**Neo4j ahead**

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Permission, top 10 by an index, 1 principal, ms | 1.23 | 4.18 | 3.40 (3.20 to 3.51) |
| Permission, top 10 by an index, 50 principals, ms | 1.49 | 4.68 | 3.14 (2.92 to 3.69) |
| Permission, top 10 by an index, 500 principals, ms | 2.40 | 6.09 | 2.54 (2.21 to 2.82) |
| Permission, one hop, 1 principal, ms | 1.05 | 1.31 | 1.25 (1.05 to 1.52) |
| Permission, neighbours of a hub, 1 principal, ms | 1.15 | 1.42 | 1.24 (1.11 to 1.94) |
| Permission, two hops, 1 principal, ms | 1.06 | 1.19 | 1.12 (1.01 to 1.72) |
| Permission, point read, 50 principals, ms | 1.11 | 1.21 | 1.09 (1.05 to 1.19) |
| Permission, three hops, 1 principal, ms | 1.06 | 1.13 | 1.07 (1.01 to 1.34) |
| Offline import, s | 12.5 | 16.8 | 1.35 (1.33 to 1.50) |
| Mix of short reads, 1 client, per second ↑ | 1,480 | 1,379 | 0.93 (0.89 to 0.98) |
| Small writes beside readers, per second ↑ | 1,360 | 1,078 | 0.79 (0.69 to 0.83) |
| Updates, per second ↑ | 3,804 | 2,585 | 0.68 (0.59 to 0.92) |

**No clear difference** (a selection)

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Creates, per second ↑ | 3,308 | 2,635 | 0.80 (0.70 to 1.05) |
| One counter that all clients update, per second ↑ | 2,351 | 1,938 | 0.82 (0.69 to 1.07) |
| Permission, one hop, 500 principals, ms | 2.15 | 2.26 | 1.05 (0.87 to 1.16) |
| Online load, relationships per second ↑ | 65,247 | 73,112 | 1.12 (0.97 to 1.19) |
| Top 10 by an index, no permissions, ms | 0.76 | 0.80 | 1.04 (0.94 to 1.09) |

**Brainwire ahead** (a selection)

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Permission, count, 50 principals, ms | 389 | 76.1 | 0.20 (0.19 to 0.22) |
| Permission, grouping, 50 principals, ms | 402 | 86.4 | 0.21 (0.21 to 0.23) |
| Store on disk after the offline import, MiB | 579 | 171 | 0.30 (0.30 to 0.30) |
| Text scan, ms | 119 | 38.5 | 0.32 (0.28 to 0.38) |
| Ready after a forced kill, s (3) | 5.03 | 1.75 | 0.35 (0.27 to 0.41) |
| Reads beside writers, p99, ms | 3.93 | 2.65 | 0.67 (0.65 to 0.71) |
| Mix of short reads, 32 clients, per second ↑ | 3,376 | 4,072 | 1.21 (1.19 to 1.26) |
| Online load, nodes per second ↑ | 31,674 | 54,959 | 1.74 (1.59 to 1.85) |

- **The sorted page with permissions.** Our query text carries a constant `AND true` where Neo4j's
  carries the predicate. In that form the query takes Brainwire about 4 ms even without
  permissions, against 0.80 ms without the constant. So most of this gap is probably not the
  permission check. [What a permission costs](#what-a-permission-costs) measures it: without the
  constant, the restricted top 10 at 10 percent visible takes 1.54 ms.
- With permissions, Neo4j is ahead in 8 of 24 cells, and 10 show no clear difference. All 8 are in
  the table.
- **Deletes:** Neo4j is ahead. Brainwire reaches 0.71 (0.60 to 0.93) of its rate. We give only the ratio, because the phase
  counts other operations too.
- **Offline import:** about 2 of our 16.8 s convert the CSV files outside the container's limits.
- **Disk:** 171 MiB is the store of the offline import. The reads use one loaded online, of 108 MiB.
- (3) **The work to recover was not equal.** Neo4j had confirmed 48,166 writes before the kill and
  Brainwire 29,501. Neither lost one. This is a killed process, not a power cut.

### What a permission costs

The table above compares us with Neo4j's hand-written predicate. This part asks a different question:
what does it cost to keep the hidden data in the store? It is experiment E2 of the
[kit](benchmarks/neo4j/README.md#e2-what-a-permission-costs). The same queries run in three ways:

- **(a)** a restricted reader on the full graph. The engine enforces the permission.
- **(b)** an unrestricted reader on a graph that the generator physically reduced to what that reader
  may see. This is a lower bound: it may read stored totals and skips the check.
- **(d)** Neo4j Community on the full graph, with the best of three hand-written predicates.

Same graph of 1 million nodes, 400,000 in the label that the queries read, 4 CPUs, 4 GiB. Five runs of
each engine. All 910 answers were equal in every run. Each reader sees an exact share of every label,
and the first nodes of a label (at most 20, the hubs) are visible to everyone. Ratios are (a) / (b), the
median of five runs; below 1 means the restricted reader was faster. The ms column is (a) at 10 percent
visible. The lowest and highest run of every cell are in the receipts, attached to the release.

| Query | ms | 100% | 50% | 10% | 1% | 0.1% | 50 principals | 500 principals |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Point read | 1.21 | 0.88 | 1.18 | 0.95 | 1.05 | 1.12 | 0.95 | 1.90 |
| One hop | 1.19 | 1.00 | 1.08 | 0.99 | 1.05 | 1.03 | 1.07 | 1.85 |
| Two hops | 1.28 | 0.98 | 1.01 | 1.11 | 1.02 | 1.02 | 1.16 | 1.89 |
| Three hops | 1.29 | 1.09 | 0.99 | 1.08 | 1.13 | 1.17 | 1.20 | 1.87 |
| Neighbours of a hub | 1.98 | 1.39 | 1.44 | 1.51 | 1.67 | 1.56 | 1.62 | 2.43 |
| Top 10 by an index | 1.54 | 0.93 | 0.98 | 1.11 | 1.50 | 42.5 | 1.15 | 1.94 |
| Grouping | 64.9 | 2.11 | 3.24 | 3.70 | 18.3 | 38.0 | 3.78 | 4.12 |
| Count of a label | 60.3 | 67.7 | 55.1 | 50.7 | 48.3 | 50.7 | 56.2 | 57.8 |
| Full-text search | 40.6 | 5.83 | 9.57 | 19.2 | 29.0 | 29.4 | 20.3 | 21.0 |
| Vector search (8 dimensions) | 12.8 | 1.18 | 1.98 | 5.62 | 14.1 | 31.3 | 6.13 | 6.23 |

- **Lookups and paths** (point read, one to three hops) cost at most 1.20 times the reduced graph for a
  reader with 1 or 50 principals, and about 1.9 times with 500, which adds about 1 ms per call. A hub's
  neighbours cost 1.39 to 1.67. Where little is visible the hops say little: at 10 percent, 19 of the 20
  two- and three-hop answers are empty, and most of the 1.2 ms is the cost of a call.
- **A count of a whole label** costs 48 to 68 times, at every share. The reduced graph reads one stored
  number, and the restricted reader reads the label. This is the worst case.
- **The top 10 by an index** stays within 1.15 down to 10 percent visible. At 0.1 percent it costs 42.5
  times, because the engine gives up on the index after 1,064 entries and reads the label instead.
- **Grouping and the two searches** cost more the less is visible, because part of their work follows
  the hidden rows: grouping 2.11 to 38.0, full-text search 5.83 to 29.4, vector search 1.18 to 31.3.
  For full-text search we require the same order, not the same scores.

Against Neo4j's best predicate, of 56 cells (query, share and principals), Neo4j is ahead in 11, by up
to 11.9 times (top 10 at 0.1 percent visible), Brainwire is ahead in 21, down to a ratio of 0.14 (count
and grouping with 50 principals), and 24 show no clear difference. Do not generalize the 0.14: Neo4j's
count is slower with 50 principals than with 500, with the same predicate, and we do not know why.

**We ran our side twice.** The first time, our queries carried a constant `true` where Neo4j's carries
its predicate. That kept Brainwire from reading the stored total for a count and the index in order for
a top 10: the restricted top 10 at 10 percent visible took 70.3 ms, and 1.54 ms without the constant.
It also made the count look cheap, at 3.7 to 44 times. Against Neo4j, those first runs had it ahead in 18
cells, Brainwire in 21 and 17 unclear, with our top 10 11 to 90 times slower. We saw these numbers,
removed the constant and ran our side five times again with the same engine. Neo4j's runs, whose text
was right, are the first ones, so here the two systems did not take turns. The receipts of
both runs are attached to the [v0.46.0 release](https://github.com/allandefraga/brainwire/releases/tag/v0.46.0).

**The hidden data and response time.** Time is outside the guarantee of the permission. A restricted
reader can learn from response times roughly how many hidden rows a scan passed. See
[Node visibility](docs/node-acl.md#what-it-costs).

**A larger check and the algorithms.** These are not compared with Neo4j.

- **The owner's check**, `brainwire acl verify`, on 1,000,000 nodes and 3,999,150 relationships, six
  readers and 65 queries each: 61 to 90 seconds per reader, the whole command with its copies of the
  graph, median of three rounds. It found no difference in any answer that could be compared.
- **Graph algorithms for a restricted reader**, based on LDBC Graphalytics, not an official (audited)
  LDBC result. On the graph kgs (832,247 vertices) every output was equal to the expected one. With half
  of the nodes visible the restricted reader waited 1.37 to 2.04 times as long as the reader of the
  reduced graph, and with a tenth 2.75 to 14.3 times: each call builds its graph again. Breadth-first
  search took 3.84 s against 0.27 s at 10 percent visible.

### Analytical queries

**These are not LDBC Benchmark Results**: based on LDBC SNB BI, scale factor 1, not an official
(audited) LDBC result. The query definitions come from the
[Linked Data Benchmark Council](https://ldbcouncil.org), and the Cypher is ours. We used the graph of
the social network reads, not BI data, with parameters drawn from it and no update batches. An
engine is ahead when its five rounds do not overlap those of the other. In brackets, the lowest and
highest round.

**Neo4j ahead: 4 of 20**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI12 | 2.14 (2.09 to 2.26) | 3.67 (3.60 to 3.77) | 1.72 |
| BI10 | 0.140 (0.133 to 0.155) | 0.195 (0.192 to 0.199) | 1.39 |
| BI19 | 7.82 (7.39 to 8.04) | 9.35 (9.34 to 9.61) | 1.20 |
| BI15 | 10.2 (10.1 to 10.4) | 12.0 (11.5 to 12.2) | 1.18 |

**The rounds overlap: 4 of 20**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI13 | 0.040 (0.037 to 0.046) | 0.046 (0.045 to 0.049) | 1.16 |
| BI1 | 1.44 (1.38 to 1.55) | 1.45 (1.41 to 1.46) | 1.01 |
| BI16 | 2.41 (2.35 to 2.53) | 2.32 (2.25 to 2.41) | 0.96 |
| BI5 | 0.023 (0.019 to 0.027) | 0.017 (0.015 to 0.021) | 0.74 |

**Brainwire ahead: 11 of 20**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI18 | 0.459 (0.439 to 0.488) | 0.409 (0.395 to 0.423) | 0.89 |
| BI9 | 0.189 (0.178 to 0.192) | 0.146 (0.142 to 0.153) | 0.77 |
| BI2 | 0.141 (0.132 to 0.149) | 0.085 (0.081 to 0.088) | 0.60 |
| BI4 | 8.07 (7.98 to 8.16) | 4.41 (4.31 to 4.54) | 0.55 |
| BI7 | 0.030 (0.030 to 0.031) | 0.014 (0.013 to 0.015) | 0.47 |
| BI20 | 0.304 (0.284 to 0.329) | 0.135 (0.132 to 0.137) | 0.44 |
| BI6 | 5.44 (5.35 to 5.87) | 2.32 (2.28 to 2.55) | 0.43 |
| BI3 | 0.099 (0.092 to 0.109) | 0.033 (0.030 to 0.034) | 0.33 |
| BI11 | 0.903 (0.828 to 0.945) | 0.168 (0.163 to 0.180) | 0.19 |
| BI14 | 2.71 (2.66 to 2.84) | 0.359 (0.342 to 0.391) | 0.13 |
| BI8, see the note | 6.18 (6.02 to 6.64) | 0.037 (0.034 to 0.043) | 0.006 |

**No comparison: 1 of 20**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI17 | did not finish | 1.92 (1.88 to 1.96) | none |

Four of them also have a second way to write the query, with the same answers:

| Second form | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI4 | 1.24 (1.18 to 1.29) | 1.59 (1.56 to 1.74) | 1.29 |
| BI10 | 0.197 (0.186 to 0.226) | 0.049 (0.046 to 0.068) | 0.25 |
| BI16 | 2.40 (2.39 to 2.45) | 2.30 (2.27 to 2.33) | 0.96 |
| BI19 | 10.9 (10.4 to 11.4) | 7.24 (7.15 to 7.37) | 0.66 |

- **BI17:** Neo4j ran out of memory with these settings, in both forms of the query. That is a limit
  of this configuration, not a speed-up, and our answers to BI17 are unchecked.
- **BI15, BI19 and BI20** time the query for the weighted relationships. The client finds the
  shortest path.
- **BI8:** our text leaves out the label of the message in its list patterns, because Brainwire refused label
  alternatives there when we wrote it (0.46 takes them). In five more rounds with both texts, labels help
  neither system: Neo4j takes 5.89 s without them and 6.32 s with them, Brainwire 0.035 and 0.039 s, with
  equal answers. Still, one query with a large gap is not typical.
- **BI8 and BI16** give an empty answer for some parameters: one of six for BI8, three of six for
  BI16.

### Graph algorithms

**These are not LDBC Benchmark Results**: based on LDBC Graphalytics, not an official (audited)
LDBC result. The algorithms, the graphs and the reference outputs come from the
[Linked Data Benchmark Council](https://ldbcouncil.org). There is no Neo4j here: we did
not install its separate algorithm library. We compared every vertex with the reference output, and
all 28 pairs of algorithm and graph were equal. Seconds from the call until the client holds the
value of every vertex, in a container with 4 CPUs and 4 GiB. Each is the median of five consecutive
calls on one loaded server, not of five full runs:

| Seconds | wiki-Talk | kgs | cit-Patents | datagen-7_5-fb | dota-league |
| --- | ---: | ---: | ---: | ---: | ---: |
| Breadth-first search | 16.75 | 12.50 | 9.46 | 17.63 | 11.29 |
| PageRank | 17.21 | 12.91 | 30.32 (4) | 18.16 | 11.94 |
| Connected components | 20.10 | 13.62 | 36.57 | 17.84 | 11.22 |
| Label propagation | 20.41 | 15.38 | 40.13 | 21.15 | 13.25 |
| Clustering coefficient | 20.66 | 21.08 | 39.80 | 27.01 | 147.54 |
| Weighted shortest distances (experimental) | none | 13.57 | none | 19.48 | 16.59 (4) |

(4) Needs 8 GiB; with 4 GiB the query is refused. "none" marks a graph without weights.
`graph.distances` and `directed: true` in `algo.triangleCount`, used for the clustering coefficient
of wiki-Talk and cit-Patents, are [experimental](docs/graph-algorithms.md).

### What this does not show

One laptop, five runs, one edition of Neo4j, no cluster, and partly generated data. Nothing here covers a graph larger than memory. With many
clients, the Python client can be the limit for both. Other data, memory settings or queries can
turn a result around. Run your own.

### Repeat it

Plug in the laptop, pull both images and read the [kit's guide](benchmarks/neo4j/README.md). Then, in
`benchmarks/neo4j`:

```sh
python3 -m venv .venv && .venv/bin/pip install neo4j==5.28.8 duckdb==2.0.1 falkordb==1.2.2 redis==6.4.0
# Our graph: permissions, writes, recovery
PYTHON=.venv/bin/python BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh S 5 results/S
# Social network reads: download the LDBC files yourself, then
.venv/bin/python -I snb.py DATA PARAMS data/snb-sf1
PYTHON=.venv/bin/python BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh 1 5 results/snb1 --dataset snb
```

It writes a report with every cell, the ones Neo4j wins included. The scripts of the analytical
queries and of the graph algorithms are not in the kit.

If you find something unfair to Neo4j, please
[open an issue](https://github.com/allandefraga/brainwire/issues).

## Memory sizing and matrix results

One million elements (434,781 nodes and 579,710 relationships): one label fed by three
sources and merged by two identifiers, a self relationship and a relationship with
properties. Loaded by a real data pipeline, not by a bulk file. Measured on 2026-12-22 with
the v0.42.0 image on an Apple M5 with 32 GB, container limited to 3 CPUs; v0.43 changes only
the text of storage and spill errors in the engine.

**Other builds and tests shared the machine.** Read the times as an order of magnitude; the
memory peaks and the pass or fail results do not depend on it.

| Memory limit | First load | Peak RSS, load | Incremental 1 | Peak RSS, all | p50 / p95 idle | p50 / p95 during a load |
| --- | --- | --- | --- | --- | --- | --- |
| 2 GB | 408 s | 479 MB | 316 s | 695 MB | 234 / 4,282 ms | 273 / 5,189 ms |
| 8 GB | 342 s | 641 MB | 339 s | 1,202 MB | 108 / 1,305 ms | 195 / 4,441 ms |

- **Incremental 1** changes about 22,000 rows and splits 725 merged nodes; the splits take
  most of its time. An identical second run writes nothing and takes 12 to 17 s.
- Dropping a label with 57,971 nodes took 30 s at 8 GB and 260 s at 2 GB.
- No out-of-memory stop at either size. 64 hostile reads from restricted callers returned no
  hidden row and no internal detail.

The 4 and 6 GB rows and the other data models are not measured yet at this volume.

```mermaid
flowchart LR
  A[Generate synthetic data] --> B[First load: bulk session]
  B --> C[Incremental changes]
  C --> D[Query mix: governed, virtual, hybrid]
  D --> E[Record peak RSS and p50/p95]
```

## Older results (labeled by version and date)

Everything in this section was measured on the version and date it names. It
does not describe v0.42 or later.

**The v0.9-era memory qualification was incomplete.** Previous 2, 4 and 8 GiB
qualification attempts stopped during loading or reading and did not complete the required
30-minute workload. They do not prove a safe process-memory ceiling or absence
of OOM. Start with the [v0.9 report](PRODUCTION-v0.9.md) and
[production readiness roadmap](docs/production-readiness-roadmap.md).

The published v0.24.0-beta.2 image passed a [short 2 GiB pressure and recovery
smoke](docs/benchmarks/2026-11-15-cgroup-024b2-2g.json) on Linux arm64. It
injected synthetic tmpfs pressure and checked admission and recovery in one
container; it is not sustained qualification or a process-wide RSS ceiling.

A local v0.22.0-beta.1 candidate completed a [30-minute mixed read/write
and restart diagnostic](docs/benchmarks/2026-11-14-mixed-recovery-022b1.json)
with 100,000 synthetic nodes and relationships in a 2 GiB container. Exact
data checks passed before and after a process kill, and sampled RSS peaked at
about 441 MiB. This run did not approach the limit, simulate power loss, or
test a multi-machine cluster; it does not establish a hard RSS ceiling.

A local v0.21.0-beta.1 image passed short cgroup admission diagnostics at
[512 MiB](docs/benchmarks/2026-11-14-pressure-021b1-512.json) and
[2 GiB](docs/benchmarks/2026-11-14-pressure-021b1-2048.json). The tests inject
tmpfs pressure and verify refusal and recovery in a single container; they do
not qualify sustained capacity, power loss or a hard process RSS ceiling.

A separate [short beta.6 load smoke](docs/benchmarks/2026-11-04-load100k-015b6.json)
loaded 100,000 synthetic nodes in batches of 250 into a 2 GiB Linux arm64
container, then verified the count after restart. One local run recorded 2.483 s
for loading and 12.161 s for the whole workflow. This is not the sustained
qualification above, a comparison, or a performance guarantee.

On a locally built v0.20.0-beta.1 candidate, short synthetic cgroup-pressure
checks passed at [512 MiB](docs/benchmarks/2026-11-14-cgroup-020b1-512.json),
[2 GiB](docs/benchmarks/2026-11-14-cgroup-020b1-2048.json), and
[3 GiB](docs/benchmarks/2026-11-14-cgroup-020b1-3072.json). They filled tmpfs
to induce pressure, checked refusal and rollback, then verified recovery and an
offline audit. They do not establish a global RSS ceiling, sustained capacity,
or recovery from a machine failure. These receipts describe a local candidate
image, not a pullable release image.

A separate [30-minute 2 GiB synthetic run](docs/benchmarks/2026-11-14-v09-020b1-30min-summary.json)
loaded 20,000 nodes and 20,000 relationships with delegated ACLs, then ran four
read workloads. It passed its count and offline integrity checks. Its sampled
RSS peaked at about 134 MiB during the read soak, so this did not stress the
2 GiB limit. The linked receipt is a redacted summary; it records the SHA-256
of the full local report. It is not a production memory qualification.

An earlier local beta.2 candidate also passed 16 synthetic process-kill
recovery cycles with an unacknowledged commit. The [recovery report](docs/benchmarks/2026-11-14-uncertain-commit.md)
records the exact build and scope; it does not simulate a power failure.

Another local beta.2 build, before the query-growth guard, passed a
[30-minute mixed read/write and restart test](docs/benchmarks/2026-11-14-mixed-recovery-020b2-baseline.json)
with 100,000 nodes and 100,000 relationships in a 2 GiB container. The sampled
RSS peak was about 419 MiB, so this did not stress the container limit. A
separate [active-query cgroup diagnostic](docs/benchmarks/2026-11-14-active-query-pressure.md)
compares the same short pressure episode before and after the guard.

The [same 30-minute mixed test with the query-growth guard](docs/benchmarks/2026-11-14-mixed-recovery-020b2-headroom.json)
also passed on a local image: 100,000 nodes and relationships were verified
after restart and sampled RSS peaked at about 437 MiB. This image predates the
later typed-lookup change. Neither run saturated 2 GiB or qualifies a hard limit.

The [later image including both changes](docs/benchmarks/2026-11-14-mixed-recovery-020b2-final.json)
also passed the same 30-minute workload and exact post-restart verification.
Its sampled RSS peak was about 427 MiB. It is a local image, not the registry
build, and this does not qualify behavior near the container limit.

## Choose a test

| Question | Test and results |
| --- | --- |
| How does Brainwire compare with Neo4j Community? | [Brainwire 0.46 and Neo4j Community](#brainwire-046-and-neo4j-community). It replaces the [older comparison of three engines](benchmarks/comparison/README.md), which measured v0.24 and earlier. |
| Does a change affect large Bolt responses? | [Response encoding diagnostic](benchmarks/archive/2026-10-29-bolt-response/README.md): compares two local binaries, checks every result and records timings and sampled RSS. |
| Does pressure admission reject new queries safely? | [Linux cgroup smoke](docs/benchmarks/2026-10-29-cgroup-pressure/README.md): 512 MiB synthetic rollback and recovery, not a production memory qualification. |
| How does the Raft peer transport behave locally? | [Linux peer diagnostic](docs/benchmarks/2026-11-04-raft-peer.md): two local runs before and after the accepted-socket change, not a multi-machine benchmark. |
| Does the server remain usable under a container limit? | [Container memory test](scripts/bench_v09_container.md): separate 2, 4 and 8 GiB runs with synthetic writes, reads and ACLs. The existing qualification attempts are incomplete. |
| Which other measurements exist? | [Result index](docs/benchmarks/README.md): current diagnostics and dated historical receipts. |

## Run a before/after response test

Build the baseline and candidate separately, then keep both executables. Finish
all builds and tests before timing. From the repository root:

```sh
python3 scripts/setup_python.py --venv .venv-bench
.venv-bench/bin/python scripts/bench_bolt_response.py \
  --baseline /path/to/baseline/brainwire \
  --candidate /path/to/candidate/brainwire \
  --output /tmp/brainwire-response-new.json \
  --rounds 5 --warmup 5 --repeats 100
```

Use a new output filename. The script creates its own temporary stores and
servers, verifies returned IDs and payload hashes, and stops only its own
processes. The timing includes client hashing and transaction completion.
RSS is sampled; it is not a continuous peak measurement. See the
[result and limitations](benchmarks/archive/2026-10-29-bolt-response/README.md).

## Rebuild the release evidence

For each new candidate:

1. Freeze the source, executable hashes, image digest and configuration. Keep
   the data generator and exact commands with the report.
2. Run a small correctness test first. Verify counts, properties, relationships
   and ACL results before using any latency number.
3. Run the complete workload with no concurrent builds. Record hardware,
   operating system, resource limits, power mode, host load, warmup, cache state
   and every failure. Use several rounds and keep all timing samples.
4. Check restart/recovery and offline integrity where the test requires them.
   A failed or incomplete run remains a failed or incomplete result.
5. Publish raw receipts and methodology before drawing charts. Compare products
   only when logical data, queries, permissions and durability are aligned;
   disclose differences that cannot be removed.

The existing scripts are engineering diagnostics. The repository does not have
an audited LDBC result, a general ranking against competitors, or a production
latency or throughput guarantee.

## Read the numbers

- **p50** is the median. **p99** is the time at or below which 99% of samples
  finished. With a small sample, p99 may simply be the slowest observation.
- **Sampled RSS** is process memory observed at intervals; it can miss a peak.
- **Cgroup memory** includes more than process RSS, such as charged file cache.
- **Query reservations** are the engine's accounting estimates, not measured RSS.
- A container's `OOMKilled=false` flag alone does not prove there was no OOM.

Keep ingestion, query latency, memory, recovery and replication measurements
separate. Do not combine different fixtures or dates into one comparison series.
