# Brainwire and Neo4j Community: a reproducible benchmark kit

This kit measures two disk-based property-graph databases that speak Bolt, Brainwire and
Neo4j Community Edition, on one machine, with the same driver, the same container limits and
the same data. It is written by the authors of one of the two systems. Read the code, run it,
and tell us where it is unfair: open an issue or a pull request.

The protocol was fixed before any measurement (loads, reads, writes, recovery, memory, disk and
the cost of a permission check). One change came after a pilot: it compared Neo4j's offline import with
Brainwire's online load, so the offline load of Brainwire was added and both are reported. Numbers from a pilot are never published; the report marks fewer than five runs per engine as a pilot.

## What is compared

| | Brainwire | Neo4j |
|---|---|---|
| Version | the image you pass in `--brainwire-image` (digest in every receipt) | `neo4j:5-community` (5.26 LTS line; the exact version is in every receipt) |
| Edition | open source | Community only. Nothing from Enterprise is used |
| Memory | defaults, detected from the container limit | `neo4j-admin server memory-recommendation` for the same limit, run on the loaded store |
| Indexes | declared in the ontology; entity key is built in | unique constraint on `entity_id` per label, range indexes on the same three properties, awaited online |
| Container | 4 CPUs, 4 GiB, no swap (set with `--cpus`, `--memory-mib`) | the same |
| Client | one Python `neo4j` driver, the same code for both | the same |
| Authentication | none, loopback only | none, loopback only |

Brainwire stores one label per node and one relationship per (type, source, target). The generated
data therefore has no node with two labels and no two relationships of one type between one pair of
nodes, so that both engines hold exactly the same graph. A workload that needs multi-label nodes or
parallel relationships is not covered by this data set.

## Data

`dataset.py` writes a synthetic graph, byte-identical for one seed: 5 labels (`Person`, `Doc`, `Org`,
`Tag`, `Place`), 8 relationship types, about 4 relationships per node, skewed out-degree (Pareto) and
power-law targets (the lowest-numbered nodes are hubs). Nodes carry text, dates, integers and lists,
and a list of readers (principals allowed to see the node). Scales: `tiny` 10k nodes, `S` 1M nodes
and about 4M relationships, `M` 10M and about 40M (use a larger container for `M`, and check that the
on-disk size of both stores is above the cache, which the receipt records). The manifest holds the
counts, the degree extremes and a hash of every file.

A second data set is derived from the LDBC Social Network Benchmark, Interactive workload v1 (SF0.1, SF1 and SF3). It is
used for the read workloads only (L1, R1 and R2); permissions, writes and durability stay on the synthetic graph.

## SNB-derived workload

**These are not LDBC Benchmark Results.**

The data generator, the substitution parameters and the query definitions come from the LDBC Social Network Benchmark (SNB), Interactive workload v1, published by the Linked Data Benchmark Council (https://ldbcouncil.org). The queries here are our own Cypher rewrites of the Interactive short reads and of 13 of the 14 complex reads.

Changes from LDBC SNB Interactive v1:

- Only reads. None of the Interactive updates (INS1 to INS8) and no update stream is run. The requirements of the official benchmark (ACID tests, audited scale, throughput at a target latency, a mix with updates) are not applied.
- Complex read 14 (weighted shortest paths) is not included. Complex reads 1 to 13 and short reads 1 to 7 are.
- Cypher is written by us, for one text on both engines. It is not an official implementation of the queries.
- Parameters: the files that came with the data are used for the complex reads, in file order, and no more rows than the file holds (15 at SF0.1, 98 at SF1, 243 at SF3). The short reads have no parameter file: persons and messages are drawn from the data by a fixed hash.
- Dates stay as epoch milliseconds (the LongDateFormatter form), compared as integers. The window of complex reads 3 and 4 is start + duration, computed by the adapter. Complex read 10 uses `birthdayMonth` and `birthdayDay`, derived (UTC) from `birthday`.
- A node has one label. Message is two labels, `Post` and `Comment`, because Brainwire holds one label per node. Tag, TagClass, Place and Organisation keep their own labels; the `type` of Place (city, country, continent) and of Organisation (company, university) is a property.
- A relationship type that joins different labels is declared once for each pair of labels (for example `HAS_TAG` from Forum, Post and Comment, `IS_LOCATED_IN` from Person, Post, Comment and Organisation, `HAS_CREATOR`, `REPLY_OF`, `LIKES`), because Brainwire holds one relationship per (type, source, target). Queries that cross Post and Comment name no label for the message end, or use `Post|Comment`.
- Keys: every node has `entity_id`, the LDBC id with a one-letter prefix per label (the ids are unique only inside one entity type; messages share one id space). The LDBC id is also kept in `id`. Ordering is by `id`.
- Empty values are absent properties: `content` of an image post, and any other empty field. Queries use `coalesce(m.content, m.imageFile)`.
- `emails` and `languages` of a person are sorted lists. The property `url` (of Place, Organisation, Tag, TagClass) is not loaded, and neither are the .crc files, the `updateStream*` files and `params.ini`. Every other column is kept.
- `KNOWS` is stored once per friendship, as the data file has it, and matched without direction.
- A relationship that repeats a pair of end nodes, or names a node the data does not hold, is not loaded; both numbers are in manifest.json (`duplicates`, `dangling`) and in the receipt.
- Every result has a total order: where the specification leaves a tie open, the LDBC id of the last returned entity is added as a final key. Lists inside a result are sorted.
- The offline loads (`neo4j-admin database import`, `vgraph materialize`) are used as in the synthetic workload for Neo4j; for Brainwire only the online load is adapted. Workloads P1, L2, W1, X1 and D1 stay on the synthetic graph and are not run on this one.

### Build and run

The LDBC files are third-party data: extract each archive into its own directory, never commit them, and never run anything from
them. The adapter only reads them (use `python -I`).

```sh
# DATA holds dynamic/ and static/ (CsvMergeForeign, LongDateFormatter); PARAMS holds the substitution_parameters folder
.venv/bin/python -I snb.py DATA PARAMS data/snb-sf1          # -> shards, manifest.json (counts, duplicates, dangling), params.json
.venv/bin/python run.py run --engine neo4j     --brainwire-image brainwire:TAG --dataset snb --scale 1 --out n.json
.venv/bin/python run.py run --engine brainwire --brainwire-image brainwire:TAG --dataset snb --scale 1 --out b.json
.venv/bin/python run.py compare b.json n.json
PYTHON=.venv/bin/python BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh 1 5 results/snb1 --dataset snb   # scale 1 = data/snb-sf1
```

(The adapter needs `duckdb`; `--scale` is the scale factor and names the folder `data/snb-sf<scale>`.)

### Schema

Labels: `Person`, `Forum`, `Tag`, `TagClass`, `Place`, `Organisation`, `Post`, `Comment`. Relationships, one declaration per
(type, source, target): `KNOWS`, `HAS_INTEREST`, `WORK_AT`, `STUDY_AT`, `IS_LOCATED_IN` (Person, Post, Comment, Organisation to Place),
`HAS_MODERATOR`, `HAS_MEMBER`, `HAS_TAG` (Forum, Post, Comment to Tag), `CONTAINER_OF`, `HAS_CREATOR` (Post, Comment to Person),
`REPLY_OF` (Comment to Post, Comment to Comment), `LIKES` (Person to Post, Comment), `IS_PART_OF`, `HAS_TYPE`, `IS_SUBCLASS_OF`. Relationship
properties kept: `KNOWS.creationDate`, `LIKES.creationDate`, `HAS_MEMBER.joinDate`, `WORK_AT.workFrom`, `STUDY_AT.classYear`.
Indexes (both engines): the key `entity_id` of every label, and equality on `Person.firstName`, `Tag.name`, `TagClass.name` and `Place.name`.

### Queries

Short reads IS1 to IS7 and complex reads IC1 to IC13, in `snb.py` (`Q`). The same Cypher text runs on both engines; **no query differs
between them** and no engine hint is used. Forms both accept that we rely on: `(m:Post|Comment {...})`, `COLLECT { ... ORDER BY ... }`,
`COUNT { ... }`, `EXISTS { ... }`, `shortestPath` between two bound nodes, `*0..` paths. Queries that cross `Post` and `Comment` leave
the message end without a label where a relationship type already limits it (`HAS_CREATOR`, `LIKES`). Some choices that follow from
what both engines accept:

- IC1, IC3, IC5, IC6, IC9, IC11 reach friends within 2 or 3 hops with a variable-length pattern and `DISTINCT` (IC1: `min(length(path))`), not with
  `shortestPath` to unbound nodes, which Brainwire does not take.
- IC7 takes the latest like of each person in three passes (maximum, then lowest message id), not `collect(...)[0]`, which would depend on the order of a collection.
- IC12 and IC1 build their lists with `COLLECT { ... ORDER BY ... }`, so that the lists have an order.
- The mix of R2 is IS1 to IS7 (10, 15, 10, 10, 10, 10, 10 shares) plus IC2, IC8 (10 each) and IC13 (5). It is our mix, not the LDBC one.

At SF0.1 the parameter files give no rows for IC3 (the dates and the two countries do not meet) and almost none for IC11. Answers for IC3 were
also compared with a wider date window, outside the kit, and matched.

### What is checked, and what is not

Every answer is compared between the engines by digest (see "Answers must match"). We also compared IC2, IC8 and IC13 on SF0.1 with a
DuckDB query and a breadth-first search over the original CSV files. **Not checked**: the expected answers published by LDBC (the
data download holds none), the other queries against an independent implementation, and the update workload.

## Workloads

| Id | What | How |
|---|---|---|
| L1 | first load | Both offline, from the same CSV files. Neo4j: `neo4j-admin database import full`, then its indexes. Brainwire: the CSV becomes one DuckDB file (on the host, with as many threads as the container has CPUs; the time counts), then `brainwire vgraph materialize`, indexes included. That path gives every relationship a key property that Neo4j's copy does not have, which costs Brainwire disk. The rest of the run reads a second copy without it, loaded through a running server (`db.bulk.*` over Bolt); its time is reported as `L1.online_*` and has no Neo4j counterpart. The social network data has only that online load for Brainwire, so compare first loads on the synthetic data. Peak memory (kernel cgroup peak, including page cache, and anonymous memory), time, disk (`disk` is the whole volume, which for Neo4j includes preallocated transaction logs; `store` is the database directory alone) |
| R1 | reads | point, 1, 2, 3 hops, hub in-degree, shortest path, top-k by index, group-by, text scan, counts. Cold = first run after a restart of the engine (the VM page cache is not dropped); warm = after a warm-up and repeated passes |
| R2 | concurrent mix | 1, 8 and 32 client threads, fixed read mix. Python threads: the client can be the limit at high concurrency |
| P1 | permissions | the same reads with a caller holding 1, 50 or 500 principals. Brainwire enforces node permissions in the engine. Neo4j Community has no fine-grained security, so the best predicate we could write is added to every node of every query (three forms are tried; the one with the lowest median is kept and all are recorded). Same answers are required. The server runs without an auth policy, so the claims are taken from the request: this measures the cost of the check, not an identity layer |
| L2 | online load | batches of 500 rows with the same Cypher on both engines, into the loaded and indexed database (Community has a single database) |
| W1 | writes | create, update, delete and a contended counter (4 clients, fixed number of operations, retry on transient errors, exact final sum checked) |
| X1 | reads during writes | 4 readers and 2 writers; read answers are checked against the quiet-database answers |
| D1 | `SIGKILL` under write load | acknowledged writes are listed, the container is killed, restarted, and every acknowledged write must be found |

## Answers must match

Every query's answer is reduced to a canonical digest (ordered rows, with ties broken in every top-k) and stored in the
receipt. `run.py compare A.json B.json` exits non-zero on any difference, and `matrix.sh` stops there. Within
one run, repeated passes, concurrent clients and reads during writes are checked against the first answer.
A difference is either a bug in a query or a bug in an engine; find out which before changing anything.

## Run it

```sh
python3 -m venv .venv && .venv/bin/pip install neo4j==5.28.8 duckdb==2.0.1 falkordb==1.2.2 redis==6.4.0
# images must be present locally: nothing is pulled. The Brainwire image needs the `virtual-duckdb` feature
# (published images have it); without it only the online load is measured, and the run says so
.venv/bin/python run.py run --engine brainwire --brainwire-image brainwire:TAG --scale tiny --quick --out b.json
.venv/bin/python run.py run --engine neo4j     --brainwire-image brainwire:TAG --scale tiny --quick --out n.json
.venv/bin/python run.py compare b.json n.json
# five alternating rounds (A B, B A, A B ...), compare after each pair, then the report
PYTHON=.venv/bin/python BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh S 5 results/S
```

(`falkordb` and `redis` are only imported by the shared helper of the archived harness.) Each run
creates a fresh container and volume named `bwneo-<id>-*`, writes one JSON receipt, and removes only what it
created. Runs refuse to start on battery power or in Low Power Mode (`--allow-battery` overrides, and the receipt
records it), and with less than 40 GB of free disk. `report.py --in DIR --out DIR` writes one `results.json`,
a Markdown table and SVG charts (they follow the light or dark setting). For every metric it gives the median, the
interquartile range and a bootstrap 95% interval of the ratio Brainwire / Neo4j, and it lists every metric, the ones
Neo4j wins included. `--quick` shortens every duration for a pilot.

## E2: what a permission costs

`run.py e2 --engine brainwire|neo4j --brainwire-image IMG --scale tiny|S|N --out receipt.json`, then `run.py compare` and `report.py`
(`e2.py` holds the code). One receipt per engine and round. For the same queries, with identical answers required:

| | Who | Graph | Reader |
|---|---|---|---|
| a | Brainwire | full | restricted: the engine enforces the permission |
| b | Brainwire | physically reduced to what that reader may see: the lower bound | unrestricted |
| c | Brainwire, and Neo4j for reference | full | unrestricted (its answer differs, so it is not compared) |
| d | Neo4j Community | full | the best hand-written predicate of P1 (three forms are tried and all are kept) |

```mermaid
flowchart LR
  G[generator: full graph with access lists] --> A["a: restricted reader"]
  G --> C["c: unrestricted reader"]
  G --> D["d: Neo4j with a predicate"]
  G -->|hidden nodes and their relationships left out| B["b: reduced graph, unrestricted reader"]
  A -. same answers .- B
  D -. same answers .- B
```

- **Access lists.** `dataset.write_dataset(..., acl="shares")` gives every node the tokens `s100`, `s50`, `s10`, `s1`, `s01` that match its
  rank in a fixed permutation of its label. A reader holding `s10` sees exactly `ceil(10% of the label)` nodes of every label (0.1%: `s01`).
  The first nodes of a label (the hubs, at most 20) are always visible, so every reader can start from them. Each node also carries two tokens
  no caller holds, so the lists have a realistic length. The default data set (`acl="random"`) is untouched.
- **Reduced graph.** The same call with `keep=<per mille>` leaves out the nodes that reader may not see and every relationship that touches
  one. It is made by the generator, not by a query on the engine, and keeps the same keys and property values.
- **Principals held.** 1, 50 and 500 at 10% visible. The extra principals match no node, so the share stays exact and only the cost of holding
  them is measured.
- **Queries.** `point`, `hop1`, `hop2`, `hop3` (hubs are the usual middle step), `hub_in` (the in-neighbours of a hub), `topk` (by the `score` index),
  `group`, `count_nodes`, and on Brainwire only `fulltext` (BM25, top 10) and `vector` (top 10, cosine, 8 dimensions). The Brainwire-only
  indexes are created after the load, because the online loader refuses a label that has one. Their answer is the ranked list of ids; the scores are
  digested apart and a difference is listed under `findings` in the receipt. For `fulltext` one is expected: the scores of a restricted
  reader are on a scale of their own (see [full-text search](../../docs/fulltext.md)). The order is what must agree.
- **Answers.** (a), (b) and (d) must give the same digests, per query, parameter, share and number of principals. Any difference ends the
  run as failed. Every repetition of every parameter is in `raw.E2` of the receipt (`ms`, `digest`).
- **No constant in the query text.** E2 sends the unrestricted queries without an always-true condition (`AND true`): with it, Brainwire cannot read a stored total for a count or the index in order for a top-k, which hid the cost of the permission and inflated the top-k. The delete phase of W1 now counts only operations that delete. The published ratio is unaffected; the published absolute delete rates counted 5,000 operations, of which 2,500 deleted, on both systems.
- **Rounds.** `MODE=e2 PYTHON=.venv/bin/python BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh S 5 results/e2` runs five alternating rounds, compares after every pair and writes the report.
- **Report.** `results.md` and `e2.md` hold the tables (a/b, d/b, a/c, and principals); `charts/E2.svg` plots a/b against the visible
  share (log scale), one line per query.

## Durability

Both systems are meant to acknowledge a commit only after it is on disk. The receipt records the evidence we could
gather: the effective configuration, the documented behaviour, the single-client commit latency, and the latency of a
synced 4 KiB write on the same volume type (`dd oflag=dsync`). A commit much faster than a synced write on that volume would be a warning sign that nothing is synced. D1 checks that no acknowledged write is lost after `SIGKILL` of the process. It does not test
a power cut or a kernel crash, and a Linux VM on a laptop may not pass a flush through to the physical disk.

## What this does not show

One laptop-class ARM machine through a Linux VM; one author's system among the two; one Neo4j edition; synthetic data; no
cluster; cold reads have a warm VM page cache; the client is a single Python process family, so very fast engines are
limited by it at high concurrency; results apply only to the recorded images, settings and data. The Neo4j settings
were derived with its own tools and we may have missed a better one.
