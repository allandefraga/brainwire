# Brainwire documentation

**Start with the [Brainwire documentation site](https://allandefraga.github.io/brainwire/).**
Use the site to [run your first query](https://allandefraga.github.io/brainwire/#start),
or [browse the guides](https://allandefraga.github.io/brainwire/#guides).
[Introdução em português](https://allandefraga.github.io/brainwire/pt-br.html).

This directory contains the Markdown sources for the site and historical
engineering records. The source index below helps maintainers find and edit the
guides.

## Start here

| Choose | Use it to | Guide |
| --- | --- | --- |
| Docker | Try a Cypher query against a disposable graph. | [Run one query](../README.md#try-a-connection-with-docker) |
| Homebrew on macOS | Open a local graph and run Cypher with `brainwire`. No server, Docker or Python environment is required. | [Native CLI on macOS](homebrew.md) |
| Docker Compose | Run a Bolt server for applications and connected clients, with data in a persistent volume. | [English](getting-started.md) · [Português (Brasil)](getting-started.pt-BR.md) |
| Python client | Connect a Python application or run the Python examples against a running Bolt server. | [Installation](python-package.md) · [Client guide](python-client.md) |
| Neo4j drivers | Connect with the official JavaScript, Java or Go driver, and see what differs from Neo4j. | [Official Neo4j drivers](drivers.md) |

[Architecture](architecture.md) explains how queries, transactions, memory and
storage fit together.

## Your path: load, keep current, query, permissions

```mermaid
flowchart LR
  A["Load<br/>online-bulk-load<br/>python-client<br/>virtual-graphs"] --> B["Keep current<br/>duckdb-sync<br/>parallel-ingestion"]
  B --> C["Query<br/>local-cypher<br/>indexes<br/>hybrid-graphs"]
  C --> D["Permissions<br/>bolt-auth<br/>node-acl"]
```

To size memory for your container, read [memory budgets](memory-defaults.md).

## Model, query and explore

| I want to… | Guide |
| --- | --- |
| Define node types and relationships | [Ontology and online catalog](online-catalog.md) |
| Load a large first batch into a running server | [Online bulk load sessions](online-bulk-load.md) |
| Enforce scalar types in a new standalone graph | [Typed properties](typed-properties.md) |
| Query relationships | [Supported Cypher and CLI](local-cypher.md) |
| See how much of openCypher is covered | [openCypher conformance](opencypher.md) |
| Inspect a running graph | [Connected terminal workspace](connected-status.md) |
| Read the status panel (memory, disk, RocksDB) | [Reading the status panel](guides/status-panel.md) |
| Add an index | [Node indexes](indexes.md) · [Relationship property indexes](relationship-property-indexes.md) · [Full-text search](fulltext.md) · [Vector search](vectors.md) |
| Import and update data | [Import from Neo4j or FalkorDB](import-graph.md) · [DuckDB table sync](duckdb-sync.md) · [DuckLake table sync](parallel-ingestion.md#ducklake-full-load-then-incremental) · [DuckLake snapshots](ducklake-incremental.md) · [Source ingestion](source-ingestion.md) · [Virtual graphs](virtual-graphs.md) · [Hybrid graphs](hybrid-graphs.md) |
| Find the connected evidence for a question | [Connected evidence](context-query.md) |
| Import and update data | [DuckDB table sync](duckdb-sync.md) · [DuckLake table sync](parallel-ingestion.md#ducklake-full-load-then-incremental) · [DuckLake snapshots](ducklake-incremental.md) · [Source ingestion](source-ingestion.md) · [Virtual graphs](virtual-graphs.md) · [Hybrid graphs](hybrid-graphs.md) |
| Query tables in place, read-only | [Virtual graphs](virtual-graphs.md) (DuckDB, DuckLake, Parquet, Delta, Unity, Fabric) · [Warehouse sources](warehouse-sources.md) (Redshift, Databricks live) |
| Join stored nodes with rows at the source | [Hybrid graphs](hybrid-graphs.md) · [Online administration](hybrid-graphs.md#online-administration) |
| Row, deny and table permissions on virtual graphs | [ACL on virtual and hybrid graphs](guides/virtual-acl.md) · [Node ACL](node-acl.md) |
| Validate a typed input batch | [Client-side typed ingestion](../examples/typed_ingest/README.md) |

## Use cases

| Use case | Example |
| --- | --- |
| Knowledge graph | Connect projects to decisions and supporting records in the [company graph](../examples/company_brain/README.md). |
| Event timeline | Model events and query their connections in order. [Temporal data](temporal-data.md) |
| Semantic metrics | Define a metric once and split it by what a path reaches, without counting twice. [Named metrics](semantic-metrics.md) |
| Code exploration | Explore links across code symbols and files. [Code graph](code-graph.md) |
| Agent context | Retrieve connected records and their sources for an agent. [Agent quickstart](agent-quickstart.md) · [MCP adapter](agent-mcp.md) · [MCP em português](agent-mcp.pt-BR.md) · [Context and reranking](context-api.md) |

## Operate and evaluate

| I need… | Guide |
| --- | --- |
| Docker commands and volumes | [Containers](container.md) |
| Run a shared server | [Protected deployment](protected-containers.md) |
| Configuration and memory controls | [Server](serve.md) · [Memory budgets](memory-defaults.md) · [Reads larger than the cache](stored-read-performance.md) |
| Authentication and permissions | [Bolt authentication](bolt-auth.md) · [Token login](token-login.md) · [Node ACL](node-acl.md) |
| Keep storage tidy (idle flush, compaction, orphan repair, schema prune) | [Housekeeping](guides/housekeeping.md) |
| Cap connections, regex and allocation cost | [Connection limits](connection-limits.md) · [Cypher regex](cypher-regex.md) · [Allocation guards](query-allocation-guards.md) |
| An encrypted connection boundary | [Protected transport](protected-transport.md) |
| Monitoring | [Metrics for Prometheus](metrics.md) · [Audit and slow-statement log](audit-log.md) |
| Backups and recovery | [Checkpoints](checkpoints.md) · [Object storage backup](object-storage-backup.md) · [Termination and recovery](termination-recovery.md) · [WAL, memory and disk, with a crash test](durability.md) |
| Transaction and retry behavior | [Transactions](transactions.md) · [Identified request outcomes](standalone-requests.md) |
| Choose between one server, a copy in a bucket, a standby and three voters | [How available the database is](availability.md) |
| Kubernetes or Swarm | [Orchestrator templates](orchestrators.md) |
| Experimental replication | [Three-voter quorum](quorum-replication.md) |
| Experimental second server, promoted by hand | [Standby](standby.md) |

## Design records

The designs behind recent features, for readers who want the why:
[virtual graphs](design/2026-12-02-virtual-graphs.md),
[materialized virtual graphs](design/2026-12-03-materialized-virtual-graphs.md),
[hybrid graphs](design/2026-12-04-hybrid-graphs.md),
[warehouse sources](design/2026-12-07-warehouse-sources.md),
[warehouse join pushdown](design/2026-12-11-warehouse-join-pushdown.md),
[lifting the virtual-graph limits](design/2026-12-11-lift-limits.md),
[full-text BM25](design/2026-12-04-fulltext-bm25-design.md),
[vector index](design/2026-12-23-vector-index.md),
[process memory ceiling](design/process-memory-ceiling.md) and
[memory follow-ups](design/2026-12-26-memory-follow-ups.md).

## Deployment checklist

Read the [operator checklist](beta-operator-checklist.md) before using real
data. Memory admission is cooperative, Bolt TLS requires opt-in configuration,
and distributed production failover remains unqualified. The standard Docker,
Kubernetes and Swarm templates run one instance. The replication guide is a
separate experimental setup.

[Current limits](limits.md) summarize the boundaries of the
current release.

## Contribute

- [Build and preview GitHub Pages](github-pages.md).
- [Apache 2.0 license](../LICENSE).

## Plans and past results

- [Production-readiness work](production-readiness-roadmap.md).
- [Longer-term roadmap](../ROADMAP-v2.md).

`design/` and `superpowers/` hold engineering proposals and decisions.
