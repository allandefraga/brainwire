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

An SNB-derived data set can be plugged in later: the loaders read shard files and a `manifest.json`, so an
adapter only has to write the same layout. It is not built yet.

## Workloads

| Id | What | How |
|---|---|---|
| L1 | first load | Both offline, from the same CSV files. Neo4j: `neo4j-admin database import full`, then its indexes. Brainwire: the CSV becomes one DuckDB file (on the host, with as many threads as the container has CPUs; the time counts), then `brainwire vgraph materialize`, indexes included. That path gives every relationship a key property that Neo4j's copy does not have, which costs Brainwire disk. The rest of the run reads a second copy without it, loaded through a running server (`db.bulk.*` over Bolt); its time is reported as `L1.online_*` and has no Neo4j counterpart. Peak memory (kernel cgroup peak, including page cache, and anonymous memory), time, disk (`disk` is the whole volume, which for Neo4j includes preallocated transaction logs; `store` is the database directory alone) |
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
