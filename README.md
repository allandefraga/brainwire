<p align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="assets/brainwire-logo.svg"><img src="assets/brainwire-logo-light.svg" alt="Brainwire" width="360"></picture></p>

<h1 align="center">An open-source graph database for connected data</h1>
<p align="center">Build knowledge graphs, connect company data, and give AI agents context.</p>
<p align="center">
  <a href="https://allandefraga.github.io/brainwire/">Documentation</a> ·
  <a href="https://github.com/allandefraga/homebrew-brainwire">Homebrew tap</a> ·
  <a href="https://allandefraga.github.io/brainwire/guides/getting-started.pt-BR.html">Português</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#use-cases">Use cases</a> ·
  <a href="#bring-your-data">Ingestion</a> ·
  <a href="BENCHMARKS.md">Benchmarks</a>
</p>

<p align="center">
  <a href="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml"><img src="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2255e6?style=flat-square" alt="Apache 2.0 license"></a>
  <img src="https://img.shields.io/badge/status-experimental_beta-2255e6?style=flat-square" alt="Experimental beta">
</p>

Brainwire is an open source graph database built in Rust on RocksDB. Model
relationships between records, such as a project and the decisions behind it.
Run Cypher against a local graph or connect an application over Bolt. Inspect
index metadata with `SHOW INDEXES`, search text with BM25 full-text indexes,
and query lakehouse or warehouse tables in place as a virtual graph; see the [Cypher guide](https://allandefraga.github.io/brainwire/guides/local-cypher.html) for supported filters.

> **v0.40.0-beta.6 · experimental beta.** <!-- brainwire-release-version --> Use rebuildable data and a tested backup. [Current limits](#current-limits)

<p align="center"><img src="assets/launch/brainwire-agent-memory.gif" alt="An agent recalls the decision Retry failed requests together with its source, the Release meeting. Brainwire's terminal workspace then shows the query memory reservations and the project's HAS_DECISION relationships." width="960"></p>

The agent-memory example saves a decision with its source and recalls both
from a disposable graph with synthetic data. The terminal workspace then
shows the server's query memory reservations and the project's real
`HAS_DECISION` relationships.
[See the typed graph demo](assets/launch/typed-vhs/brainwire-demo.gif).

## Quickstart

Try a query with [Docker](#try-a-connection-with-docker) or use the
[native CLI on macOS](#open-a-local-graph-with-homebrew). To connect a client or
keep your graph across restarts, [start the Docker server](#start-the-docker-server).

### Try a connection with Docker

The public image includes a small example schema. Run a Cypher query that
creates two nodes and returns the relationship it created between them.

```sh
BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.40.0-beta.6 # brainwire-release-version
docker run --rm --network none "$BRAINWIRE_IMAGE" cypher \
  --database /data/demo --ontology /opt/brainwire/example-schema.json \
  --query "CREATE (c:Customer {entity_id:'customer-1', name:'Ada'})-[r:IN_SEGMENT]->(s:Segment {entity_id:'segment-1', name:'beta'}) RETURN c.name AS customer, type(r) AS relationship, s.name AS segment"
```

The container prints JSON and Docker removes the disposable graph when the
command exits. The `rows` array shows `[["Ada", "IN_SEGMENT", "beta"]]`.

### Open a local graph with Homebrew

Use the native CLI to create a project, link a decision to it, and read back
that connection from a disposable graph.

```sh
brew install allandefraga/brainwire/brainwire
brainwire_prefix="$(brew --prefix allandefraga/brainwire/brainwire)"
export PATH="$brainwire_prefix/bin:$PATH"
graph_dir="$(mktemp -d)"
brainwire cypher --database "$graph_dir/graph" \
  --ontology "$brainwire_prefix/share/brainwire/company-ontology.json" \
  --query "CREATE (:Project {entity_id:'release', name:'Release'})-[:HAS_DECISION]->(:Decision {entity_id:'retry', title:'Retry failed requests'})"
brainwire cypher --database "$graph_dir/graph" \
  --query "MATCH (p:Project)-[:HAS_DECISION]->(d:Decision) RETURN p.name AS project, d.title AS decision"
```

The query follows `HAS_DECISION` and returns `[["Release", "Retry failed requests"]]`
in the `rows` array. The tap currently builds v0.24.0-beta.2 from source.
[Use Brainwire on macOS](https://allandefraga.github.io/brainwire/guides/homebrew.html)

### Start the Docker server

Use Git and Docker with Compose. On macOS, Colima can run the Docker engine.
With Colima running, run `export DOCKER_CONTEXT=colima` first.

```sh
git clone --branch v0.40.0-beta.6 https://github.com/allandefraga/brainwire.git # brainwire-release-version
cd brainwire
export BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.40.0-beta.6 # brainwire-release-version
docker compose -p brainwire-demo -f deploy/compose.demo.yaml up --no-build --pull always --wait --wait-timeout 900
```

Check readiness with the built-in probe.

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml exec -T brainwire brainwire probe --mode ready
```

The demo listens at `bolt://127.0.0.1:7687` and keeps data in a Docker volume.
Use synthetic data on a trusted host and container network. The demo disables
authentication, and other containers on the demo network can reach it. Use
Docker Engine 28 or newer because earlier versions can expose loopback ports
to the local network. [Docker port publishing](https://docs.docker.com/engine/network/port-publishing/)
· [Protected deployment](https://allandefraga.github.io/brainwire/guides/protected-containers.html)

### Connect a Python application (optional)

Use the Python helper when writing a Python app or running the Python examples.
It connects to a running Bolt server, such as the Docker demo above.

```sh
python3 scripts/setup_python.py
```

Run this with `.venv-brainwire/bin/python`:

```python
from brainwire import connect

with connect("bolt://127.0.0.1:7687", "demo", auth=None) as graph:
    graph.upsert_node("Customer", "customer-1", {"name": "Ada"})
    graph.upsert_node("Segment", "segment-1", {"name": "beta"})
    graph.upsert_edge(
        ("Customer", "customer-1"), "IN_SEGMENT", ("Segment", "segment-1")
    )
    print(graph.run_cypher("""
        MATCH (c:Customer)-[:IN_SEGMENT]->(s:Segment)
        RETURN c.name AS customer, s.name AS segment
    """))
```

The demo includes these types. For your own graph, define an ontology first.
See [Python](https://allandefraga.github.io/brainwire/guides/python-client.html) and [protected deployment](https://allandefraga.github.io/brainwire/guides/protected-containers.html).

### Explore in the terminal

After writing the Customer and Segment records above, open the connected TUI.

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml exec brainwire \
  brainwire shell --connect 127.0.0.1:7687 --graph demo \
  --node-label Customer --entity-id customer-1 \
  --edge-type IN_SEGMENT --target-label Segment
```

Use **Tab** to change views, **r** to refresh, **?** for help and **q** to quit.
The connected TUI is read-only; it shows schema, indexes, memory and disk
diagnostics (process RSS, WAL, RocksDB levels) and a bounded relationship
sample. Add `--lang pt-BR` for Portuguese. [Reading the status panel](https://allandefraga.github.io/brainwire/guides/guides/status-panel.html).
[Explore the TUI](https://allandefraga.github.io/brainwire/guides/connected-status.html).

To stop the demo while keeping its volume:

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml down
```

## Use cases

| Use case | What to build |
| --- | --- |
| Knowledge graph | Connect notes and their references, then follow the links between them. [Obsidian example](examples/obsidian/README.md) |
| Company brain | Link teams, projects, decisions and sources so readers can trace where a decision came from. [Company graph](examples/company_brain/README.md) |
| Semantic layer | Reuse named counts, sums and averages over a declared node type with the reader's graph permissions. [Python metrics example](https://allandefraga.github.io/brainwire/guides/semantic-metrics.html) |
| Agent context | Save a decision with its source, then retrieve the connected records the reader can see. [Agent memory demo](https://allandefraga.github.io/brainwire/guides/agent-context-quickstart.html) |

### Try agent context

The company graph is also available to agents through the Python examples.
An application can retrieve a project's decisions alongside their sources,
or request a bounded view of connected records. A trusted writer can also save
the example's decision, source and node permissions together in one transaction.
[Agent context guide](https://allandefraga.github.io/brainwire/guides/agent-context-quickstart.html) · [Context API](https://allandefraga.github.io/brainwire/guides/context-api.html)

For MCP clients, the optional Python adapter exposes bounded, read-only node,
neighbor, evidence and text-filter tools for one operator-configured graph.
Text filtering returns matches only from explicit candidate IDs. The adapter uses a reader's
existing permissions. [Connect an agent with MCP](https://allandefraga.github.io/brainwire/guides/agent-mcp.html).
The decision example also supports cursor-based recall when a project has more
memories than fit in one response.

## Bring your data

| Source | Start here |
| --- | --- |
| Application writes | Upsert nodes and relationships in batches from [Python](https://allandefraga.github.io/brainwire/guides/python-client.html). |
| DuckDB | Load a local table, then compare snapshots with a resumable journal. [DuckDB sync](https://allandefraga.github.io/brainwire/guides/duckdb-sync.html) |
| DuckLake | Load a mapped table and apply changes between pinned versions. [DuckLake sync](https://allandefraga.github.io/brainwire/guides/parallel-ingestion.html#ducklake-full-load-then-incremental) |
| Virtual graph (DuckDB file or directory, DuckLake, Parquet, Delta, Unity Catalog and Fabric Delta tables; Redshift and Databricks read live) | Query tables in place, read-only, without copying rows, from Cypher, Python, MCP or the terminal. Needs the `<tag>-virtual` image (`ghcr.io/allandefraga/brainwire:<tag>-virtual`) or a build with the `virtual-duckdb` feature (`docker build --build-arg FEATURES=virtual-duckdb`). [Virtual graphs](https://allandefraga.github.io/brainwire/guides/virtual-graphs.html) · [warehouse sources](https://allandefraga.github.io/brainwire/guides/warehouse-sources.html) · [ACL on virtual graphs](https://allandefraga.github.io/brainwire/guides/guides/virtual-acl.html) |
| Hybrid graph (stored + attached virtual graphs) | Keep curated entities in RocksDB, leave the facts in the lake or warehouse, and read both in one Cypher statement joined on a key. Counts, sums and other aggregates over the attached side run at the source, for restricted readers too on Databricks when the ACL can be pushed exactly. [Hybrid graphs](https://allandefraga.github.io/brainwire/guides/hybrid-graphs.html) |
| Copy a virtual graph | `brainwire vgraph materialize` writes a virtual graph into a stored graph; later runs write only what changed. [Materialize](https://allandefraga.github.io/brainwire/guides/virtual-graphs.html#11-materialize-into-a-stored-graph) |
| Obsidian | Preview a small Markdown vault and import notes and wikilinks once into an empty graph. [Obsidian example](examples/obsidian/README.md) |
| Python code | Extract local Python structure and trace source links. [Code graph example](https://allandefraga.github.io/brainwire/guides/code-graph.html) |
| Typed batches | Validate a small JSON batch before writing it. [Typed ingestion example](examples/typed_ingest/README.md) |

For a new standalone graph, the engine can also enforce optional scalar
property types declared in the ontology. [Typed properties](https://allandefraga.github.io/brainwire/guides/typed-properties.html)

```json
{"label": "Project", "properties": ["priority"], "property_types": {"priority": "integer"}}
```

## How it works

The CLI can open a local graph directly. Applications connect to a running server
over Bolt. The Rust engine executes transactions and stores graph records in
RocksDB. Keep the files on a persistent volume so restarting the container reopens
the same graph. The terminal workspace provides read-only inspection.

The standard deployment runs one instance. The separate
[three-voter Raft setup](https://allandefraga.github.io/brainwire/guides/quorum-replication.html) is experimental. Read the
[architecture guide](https://allandefraga.github.io/brainwire/guides/architecture.html) for memory, storage and recovery.

The [backup guide](https://allandefraga.github.io/brainwire/guides/checkpoints.html) covers checkpoint copies and restore
permissions. The [experimental object storage helper](https://allandefraga.github.io/brainwire/guides/object-storage-backup.html)
can copy a verified checkpoint to MinIO; active data stays on local disk.

Writes are acknowledged after the WAL `fsync` ([durability](https://allandefraga.github.io/brainwire/guides/durability.html),
with a SIGKILL crash test), and a background
[housekeeping](https://allandefraga.github.io/brainwire/guides/guides/housekeeping.html) thread flushes idle databases,
compacts, trims logs and repairs orphans. `CALL db.storage()` reports disk, WAL
and RocksDB per column family.

To check one stopped graph, run `brainwire db check GRAPH --json`. The check
opens that graph exclusively and can replay its write-ahead log during recovery.
For controlled trials, the [experimental request-outcome mode](https://allandefraga.github.io/brainwire/guides/standalone-requests.html)
initializes ledger storage before publishing a new graph path and helps reconcile identified writes.

### How a hybrid query runs

```mermaid
flowchart LR
  Q["One Cypher statement<br/>MATCH (c:Customer)-[:PLACED]->(o:Order)"] --> P{"split by backing"}
  P -->|"Customer: stored"| R[("RocksDB<br/>one snapshot")]
  P -->|"Order: attached"| S[("Source: DuckDB, lake or warehouse<br/>one pinned snapshot")]
  R -->|"entity_id keys"| S
  S -->|"rows, or aggregates grouped at the source<br/>reader's ACL pushed as a prefilter"| J["join on the edge key,<br/>ACL recheck"]
  R --> J
  J --> A[Result over Bolt]
```

### How RocksDB stores the graph

RocksDB stores Brainwire's records and indexes as key/value data. Writes first
enter a **write-ahead log (WAL)** on disk and a **memtable** in memory. A flush
writes the memtable into sorted, immutable **SST files**.

- **L0** receives new files; their key ranges can overlap.
- **L1 and deeper levels** organize files into non-overlapping key ranges within
  each level. Deeper levels normally hold more data.
- **Compaction** merges files, keeping the versions still needed by reads and
  eventually reclaiming obsolete values and deletion markers.

Reads combine memory and the relevant SST files. A shared block cache can
avoid disk reads. Compaction uses CPU, disk bandwidth and temporary disk
space, so keep the persistent volume and leave room for storage to grow.
[Storage details](https://allandefraga.github.io/brainwire/guides/architecture.html#rocksdb-files-levels-and-compaction)

## A small synthetic benchmark (v0.24, November)

Three local runs loaded **1 million nodes and 2 million relationships** into
each engine, checked indexed reads, then restarted after a process kill. The
engines ran sequentially, each with a 3 GiB container limit and two CPUs.
Brainwire used the published **v0.24.0-beta.2** image; the measurements are
from November 15, 2026.

![Median node and relationship load times across three synthetic runs](benchmarks/comparison/ingest-1m-024b2.svg)

| Metric | Brainwire | FalkorDB | Neo4j |
| --- | ---: | ---: | ---: |
| Create 1 million nodes | 9.823 s | 4.447 s | 10.267 s |
| Create 2 million relationships | 24.694 s | 15.920 s | 21.222 s |
| Update 10,000 rows | 0.114 s | 0.038 s | 0.150 s |
| Indexed point read, median p95 | 0.715 ms | 0.365 ms | 0.603 ms |
| One-hop read, median p95 | 0.726 ms | 0.372 ms | 0.636 ms |
| Ready after process kill, median | 0.808 s | 3.438 s | 8.388 s |

Each p95 summarizes 1,000 warm, serial queries per run; the table shows the
median of those three p95 values, not a pooled p95. Each sampled node had two
outgoing edges. These are diagnostic results, not production promises. Engines
used different protocols, internal memory settings,
authentication and durability settings; peak memory was not measured. Read the
[workload, exact versions, raw result and limitations](benchmarks/comparison/README.md)
before comparing or reproducing them.

[See the memory and recovery test results](BENCHMARKS.md).

## A 100-million-row benchmark

A synthetic graph of **100 million users, 100 million tickets and 100 million
relationships** (200 million nodes) was bulk-loaded from a Redshift source into
Brainwire v0.40.0-beta.6 on one Mac, then compared with Neo4j 5 Community at
**10 million + 10 million + 10 million**, the most that Neo4j loaded within the
same budget. Brainwire also ran the 10M graph, so the engine comparison below
is like for like. Every answer was checked against a truth computed from the
source files.

| Bulk load | Time | Rows (nodes + edges) | Disk | Bytes per node |
| --- | ---: | ---: | ---: | ---: |
| Brainwire, 100M | 55.7 min | 300,000,000 | 23.0 GB | 115 |
| Brainwire, 10M | 3.2 min | 30,000,000 | 2.2 GB | 110 |
| Neo4j 5 CE, 10M | 3.0 min | 30,000,000 | 21.9 GB | 1,097 |

Same scale (10M), warm median, no access rules, same Cypher text:

| Query | Brainwire | Neo4j 5 CE |
| --- | ---: | ---: |
| Point lookup by source id | 1.3 ms | 3.6 ms |
| Tickets of one user | 1.2 ms | 4.0 ms |
| Two-hop traversal | 2.7 ms | 3.8 ms |
| Count by status (full scan) | 923 ms | 2.9 s |
| Range filter (full scan) | 887 ms | 3.4 s |
| Join with a second label, grouped | 1.7 s | 5.7 s |
| Top 5 users by tickets | refused (query memory budget)¹ | 19.9 s |

¹ Measured on 0.40.0-beta.6. Since 0.40.0-beta.7 a group-by that outgrows the
query budget spills to disk instead: 40 to 51 s on a synthetic 35M-node graph
with 256 MiB to 1.5 GiB of query memory (see
[reads on a large stored graph](docs/stored-read-performance.md)).

At 100M, point reads and traversals stay at 1 to 3 ms, but full scans take
about 40 s and the same-city query hit the 120 s deadline. Count by status, a
range filter and a grouped join are scans, and they grow with the data.

**Crash recovery.** The container was killed (SIGKILL) four times during the
100M load: the store reopened each time in 1.3 to 33.6 s and the load restarted.
Two idle kills of the loaded graph reopened in about 1 s with exact counts and
no duplicates. A separate 22-kill harness on an 8M-node graph (acknowledged
commits must survive, transactions all or nothing) lost nothing and left no
half-applied transaction. A kill inside the final bulk publish forces a full
transactional reconcile, over an hour at 300M rows.

**Conditions.** One Mac on AC power, one engine at a time, Brainwire in an 18 GB
container (bulk load 10 GiB, DuckDB 4 GiB per stream) and Neo4j with 10 GB
off-heap. Scale is not equal, so 100M against Neo4j's 10M is a capacity
statement, not a speed one. The source extract (72 min, 17.2 GB) was bound by
the host's internet link and is not counted in the load times. Warm numbers are
5 samples, so they are indicative, not statistical. Neo4j was not tuned beyond
its indexes, and Brainwire's relationship indexes were off. Synthetic data;
not production SLOs. How to size a store this large:
[sizing a large store](docs/stored-read-performance.md#sizing-a-large-store-light-process-large-disk).

## Current limits

Brainwire is an experimental beta. Plan a controlled trial:

- **Memory:** budgets and sampled RSS/cgroup admission can refuse growing queries under pressure. They are partial protection, not a guaranteed process-wide RSS ceiling. Set `memory.total` (`BRAINWIRE_MEMORY_TOTAL`) to derive every unset budget from one ceiling. Defaults are light: the cache is capped at 2 GiB and the memtables at 256 MiB; the operating system's page cache holds the rest of a large store ([sizing](docs/stored-read-performance.md#sizing-a-large-store-light-process-large-disk)). Sustained capacity testing is incomplete.
- **Counts and access:** `CALL db.counts()` lists exact per-label and per-type counts, and `count(n)` over a label or `count(r)` over a type is O(1) for an unrestricted reader; a restricted reader still counts what it can see. A node or relationship that names several tables is readable when the reader can read any one of them (rule ANY). A table-scoped reader skips a label whose every source table is blocked, instead of checking it node by node.
- **Relationship indexes:** still opt-in (`server.relationship_indexes`). Turning them on for every graph would refuse the bulk loader, refuse quorum replicas, make the volume unreadable by an older binary, and add write cost to graphs that declare none. [Why](docs/design/relationship-property-index.md)
- **Search and Cypher:** [Cypher support](https://allandefraga.github.io/brainwire/guides/local-cypher.html) is a subset. [BM25 full-text indexes](https://allandefraga.github.io/brainwire/guides/fulltext.html) rank term queries (no phrases, fuzzy matching or stemming); native ANN and vector indexes are not available.
- **Types and metrics:** native scalar property types require a new standalone graph; required fields, vector types and Raft are not supported. Typed batch validation is separate and client-side. Named metrics are a limited Python example, not full semantic-model compatibility.
- **History:** explicit events are supported; automatic revisions and `AS OF` reads are not.
- **Ingestion:** DuckDB snapshot sync needs a private persistent journal and exclusive ownership of mapped IDs. DuckLake fencing covers cooperating standalone writers; neither sync provides a graph-wide atomic cutover.
- **Virtual and hybrid graphs:** experimental and read-only, translate a Cypher subset (lists and maps, common string and math functions, aggregates) to DuckDB SQL (no topology index yet; refusals name a rewrite or suggest SQL on the source; a scan of a warehouse table is capped by `server.virtual_warehouse_max_rows`), and exists only in builds with the `virtual-duckdb` feature on a standalone server (the `<tag>-virtual` image is built with it; the default build and plain image have none). An ungoverned virtual graph is invisible to restricted readers. DuckDB memory is per graph, on top of `[memory]`, unless the opt-in `[memory] virtual` sets one shared total (counted in the budget diagnostic, enforced only on DuckDB's buffer manager), and large joins and sorts spill to disk up to `virtual_duckdb_spill_mib` (4096 MiB by default). Planner statistics are not implemented, so expansion order and join side follow the pattern as written. Aggregates for a restricted reader are pushed to the warehouse only on Databricks and only when its ACL can be pushed exactly; Redshift restricted aggregates still run locally. A reader's `table_scope` judges nodes (every table readable) and relationships that declare their tables (`acl_sources` stored, `sources` on edge tables and hybrid links). Measured numbers are in section 10 of the guide; not every design target is measured.
- **Security:** shared deployments need a service-token policy and verified encryption. Optional native Bolt TLS requires a server certificate, a matching private key and client trust configuration. Rotate the server certificate by restarting. [Protected transport](https://allandefraga.github.io/brainwire/guides/protected-transport.html)
- **Distribution:** three-voter quorum is experimental. Standard Docker, Kubernetes and Swarm configurations run one instance; multi-machine failover is not qualified.

See [memory](https://allandefraga.github.io/brainwire/guides/memory-defaults.html), [security](https://allandefraga.github.io/brainwire/guides/protected-containers.html),
[recovery](https://allandefraga.github.io/brainwire/guides/checkpoints.html), [replication](https://allandefraga.github.io/brainwire/guides/quorum-replication.html) and
[benchmark conditions](BENCHMARKS.md). Synthetic tests are not production SLOs.

## Learn more

[Getting started](https://allandefraga.github.io/brainwire/guides/getting-started.html) · [Architecture](https://allandefraga.github.io/brainwire/guides/architecture.html) ·
[Python](https://allandefraga.github.io/brainwire/guides/python-client.html) · [Cypher](https://allandefraga.github.io/brainwire/guides/local-cypher.html) ·
[TUI](https://allandefraga.github.io/brainwire/guides/connected-status.html) · [Operations](https://allandefraga.github.io/brainwire/guides/README.html#operate-and-evaluate)

See the [managed pilot plan](https://allandefraga.github.io/brainwire/guides/managed-pilot.html) for the proposed hosted
pilot and its readiness checks.

Brainwire is licensed under [Apache 2.0](LICENSE). Report bugs with a small
synthetic reproduction in [GitHub Issues](https://github.com/allandefraga/brainwire/issues).
