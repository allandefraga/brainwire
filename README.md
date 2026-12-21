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
  <a href="#current-limits">Limits</a>
</p>

<p align="center">
  <a href="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml"><img src="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2255e6?style=flat-square" alt="Apache 2.0 license"></a>
</p>

Brainwire stores nodes and relationships in RocksDB. Run Cypher directly
against a local graph or connect an application over Bolt. The same image
also queries mapped tables in place.

What it does today:

- **Stored graphs** in RocksDB with Cypher (a documented subset) over Bolt, a
  write-ahead log that is synced before a write is acknowledged, and recovery
  after a crash.
- **Online bulk load sessions** (`db.bulk.*`): stream a first load into a
  running server and publish it with the SST bulk loader, in one short pause of
  that database. [Bulk load](docs/online-bulk-load.md)
- **Governed reads**: node, relationship and table permissions, with a deny that
  always wins. Variable-length paths, `graph.reachable` and `graph.shortestPath`
  judge every node and relationship on the path. [Node ACL](docs/node-acl.md)
- **Virtual and hybrid graphs** over DuckDB, DuckLake, Parquet, Delta and
  warehouses (Redshift, Databricks), read in place or joined with stored nodes.
- **Memory that bends instead of breaking**: a query waits for memory, big
  sorts, group-bys and `DISTINCT` spill to disk, and a full disk refuses a
  commit instead of stopping writes.

> **v0.42.0** <!-- brainwire-release-version --> · [Release notes](CHANGELOG.md) · [Deployment limits](#current-limits)

## Quickstart

Try a query with [Docker](#try-a-connection-with-docker) or use the
[native CLI on macOS](#open-a-local-graph-with-homebrew). To connect a client or
keep your graph across restarts, [start the Docker server](#start-the-docker-server).

### Try a connection with Docker

The public image includes a small example schema. Run a Cypher query that
creates two nodes and returns the relationship it created between them.

```sh
BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.42.0 # brainwire-release-version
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
in the `rows` array. Check the installed version with `brew info allandefraga/brainwire/brainwire`.
[Use Brainwire on macOS](https://allandefraga.github.io/brainwire/guides/homebrew.html)

### Start the Docker server

Use Git and Docker with Compose. On macOS, Colima can run the Docker engine.
With Colima running, run `export DOCKER_CONTEXT=colima` first.

```sh
git clone --branch v0.42.0 https://github.com/allandefraga/brainwire.git # brainwire-release-version
cd brainwire
export BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.42.0 # brainwire-release-version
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
| Large first load into a running server | Open a session with `db.bulk.begin`, stream nodes and relationships with `db.bulk.nodes` and `db.bulk.edges`, then `db.bulk.publish`. Instance admins only; the labels and types must be empty. [Online bulk load](docs/online-bulk-load.md) |
| Virtual graph (DuckDB file or directory, DuckLake, Parquet, Delta, Unity Catalog and Fabric Delta tables; Redshift and Databricks read live) | Query tables in place, read-only, without copying rows, from Cypher, Python, MCP or the terminal. In the published image since 0.41 (until 0.40, the `<tag>-virtual` image); a build from source needs the `virtual-duckdb` feature (`docker build --build-arg FEATURES=virtual-duckdb`). [Virtual graphs](https://allandefraga.github.io/brainwire/guides/virtual-graphs.html) · [warehouse sources](https://allandefraga.github.io/brainwire/guides/warehouse-sources.html) · [ACL on virtual graphs](https://allandefraga.github.io/brainwire/guides/guides/virtual-acl.html) |
| Hybrid graph (stored + attached virtual graphs) | Keep curated entities in RocksDB, leave the facts in the lake or warehouse, and read both in one Cypher statement joined on a key. Counts, sums and other aggregates over the attached side run at the source, including eligible restricted reads on Databricks and Redshift. [Hybrid graphs](https://allandefraga.github.io/brainwire/guides/hybrid-graphs.html) |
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

## Current limits

| Area | What to plan for |
| --- | --- |
| [Cypher](docs/local-cypher.md) | The engine supports a subset of Cypher. Nodes have a single label. Applications record history as events. There are no automatic revisions or `AS OF` reads. |
| [Search](docs/fulltext.md) | Restricted BM25 searches scan document metadata to compute visible statistics. Phrase queries, stemming, fuzzy matches and native vector search are unavailable. |
| [Memory](docs/memory-defaults.md) | The process can exceed configured query budgets. Sorts, grouping and DISTINCT can spill to disk (`server.query_spill_mib`, default 16 GiB). One large `collect()` list, writes after a large MATCH and UNION results still need memory. A query waits up to `server.admission_wait_ms` (default 900,000) and [can still be refused](docs/query-allocation-guards.md#waiting-for-memory) after that. Sizing: [memory defaults](docs/memory-defaults.md), [benchmarks](BENCHMARKS.md#memory-sizing-and-matrix-results-v043). |
| [Bulk load](docs/online-bulk-load.md) | A session holds its keys in memory (`budgetBytes`, default 1 GiB, at most 16 GiB) and is dropped after 900 s without calls. Publish takes that database out of service for a moment. Any other write to the loaded labels, or any relationship, during the session makes publish refuse. |
| [Indexes](docs/relationship-property-indexes.md) | The first valid relationship index declaration upgrades a standalone graph. Bulk loads maintain the index. Quorum replicas and older binaries reject the upgraded format. |
| [Virtual graphs](docs/virtual-graphs.md) | Read-only, on a standalone server only. Wide scans have a row cap. Queries with local aggregation or LIMIT can stage pages in DuckDB. Restricted aggregates require an exact ACL for remote execution. Validate against your warehouse before deployment. |
| [Ingestion](docs/duckdb-sync.md) | Snapshot sync needs a private journal and exclusive ownership of mapped IDs. A multi-batch sync does not publish the entire graph atomically. |
| [Access](SECURITY.md) | A matching explicit deny overrides every reader grant. The demo has no authentication. Shared deployments require service credentials and verified transport. Both endpoints must be visible to read a relationship. |
| [Recovery](docs/checkpoints.md) | Test a restore before relying on a deployment. Standard templates run one instance. Three-voter replication is experimental. |

## Learn more

[Getting started](https://allandefraga.github.io/brainwire/guides/getting-started.html) · [Architecture](https://allandefraga.github.io/brainwire/guides/architecture.html) ·
[Python](https://allandefraga.github.io/brainwire/guides/python-client.html) · [Cypher](https://allandefraga.github.io/brainwire/guides/local-cypher.html) ·
[TUI](https://allandefraga.github.io/brainwire/guides/connected-status.html) · [Operations](https://allandefraga.github.io/brainwire/guides/README.html#operate-and-evaluate)

Brainwire is licensed under [Apache 2.0](LICENSE). Report bugs with a small
synthetic reproduction in [GitHub Issues](https://github.com/allandefraga/brainwire/issues).
