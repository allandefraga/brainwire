<p align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="assets/brainwire-logo.svg"><img src="assets/brainwire-logo-light.svg" alt="Brainwire" width="360"></picture></p>

<p align="center">
  <a href="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml"><img src="https://github.com/allandefraga/brainwire/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-2255e6?style=flat-square" alt="Apache 2.0 license"></a>
  <a href="docs/opencypher.md"><img src="https://img.shields.io/badge/openCypher%20TCK-97.8%25-2255e6?style=flat-square" alt="Passes 97.8% of the openCypher TCK"></a>
</p>

<p align="center">
  <a href="https://allandefraga.github.io/brainwire/">Docs</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#current-limits">Limits</a> ·
  <a href="CHANGELOG.md">Changelog</a> ·
  <a href="https://allandefraga.github.io/brainwire/guides/getting-started.pt-BR.html">Português</a>
</p>

## Brainwire is a graph database that knows who is asking

Your data is connected. Brainwire stores the connections, answers questions about them in
Cypher, and shows each reader only what they are allowed to see. It is one server you run
yourself, and it is open source.

Same question, two people:

```cypher
MATCH (c:Customer {name: 'Acme'})--(x) RETURN c.name, x.kind, x.detail
```

<p align="center"><img src="assets/two-readers.svg" alt="The finance lead gets three connections of Acme. The support agent gets only the ticket." width="860"></p>

Your app did not filter anything. The database did.

## What you get

**Query**

- [Cypher over Bolt](docs/local-cypher.md): the language and the protocol graph tools already
  speak. We run the [openCypher conformance suite](docs/opencypher.md) on every change, and
  test the [official JavaScript, Java and Go drivers](docs/drivers.md) of Neo4j.
- [Full-text search](docs/fulltext.md): ranked search over your text, inside the same query.
- [Vector search](docs/vectors.md): nearest neighbors next to the graph, no second database.

**Protect**

- [Permissions per node](docs/node-acl.md): the engine filters every read, so a forgotten
  `WHERE` in your app does not let a hidden row through. A deny always wins.
- [Service tokens](docs/bolt-auth.md): decide who reads, who writes and who administers the server.
- [Token login](docs/token-login.md): people log in with the tokens of your identity provider.
- [Audit log](docs/audit-log.md): who logged in, what was refused, what changed.

**Connect**

- [Bulk load](docs/online-bulk-load.md): fill empty node types while the server is running.
- [Virtual graphs](docs/virtual-graphs.md): query tables in DuckDB, DuckLake, Parquet, Delta,
  Redshift or Databricks as a graph, without copying them.
- [Hybrid graphs](docs/hybrid-graphs.md): join stored nodes with those tables in one query.
- [MCP server](docs/agent-mcp.md): give an AI agent read-only access, with a reader's own
  permissions.

**Operate**

- [Crash safe](docs/durability.md): a write is on disk before you hear "ok".
- [Online backup](docs/checkpoints.md): copy a graph without stopping it.
- [Sizes itself](docs/memory-defaults.md): reads the container's memory limit and picks its
  own budgets.
- [Metrics](docs/metrics.md): Prometheus, with a ready Grafana dashboard and alerts.

## We tried to break it

Each number links to how we got it, and to what it does not prove.

| | |
| ---: | --- |
| **1 GiB** | of memory was enough to serve a graph of 21 million nodes and 29 million relationships on a laptop. [What was fast, and what was not](docs/limits.md#little-memory-a-large-graph) |
| **0** | confirmed writes lost in 400 forced kills and more than 900 simulated power cuts. [How we pulled the plug](docs/durability.md#which-disk-to-use) |
| **97.8%** | of the openCypher conformance suite passes: 3,813 of 3,897 tests. [What does not pass](docs/opencypher.md) |

## Quickstart

> **v0.45.0** <!-- brainwire-release-version --> · All you need is Docker.

### Try a connection with Docker

This creates two connected nodes, prints the connection, and leaves nothing behind.

```sh
BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.45.0 # brainwire-release-version
docker run --rm --network none "$BRAINWIRE_IMAGE" cypher \
  --database /data/demo --ontology /opt/brainwire/example-schema.json \
  --query "CREATE (c:Customer {entity_id:'customer-1', name:'Ada'})-[r:IN_SEGMENT]->(s:Segment {entity_id:'segment-1', name:'beta'}) RETURN c.name AS customer, type(r) AS relationship, s.name AS segment"
```

Look for `[["Ada", "IN_SEGMENT", "beta"]]` in the answer. That is your first graph.

On a Mac without Docker? `brew install allandefraga/brainwire/brainwire`, then follow the
[Homebrew guide](docs/homebrew.md).

### Start the Docker server

Run a server that keeps its data in a Docker volume:

```sh
git clone --branch v0.45.0 https://github.com/allandefraga/brainwire.git # brainwire-release-version
cd brainwire
export BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.45.0 # brainwire-release-version
docker compose -p brainwire-demo -f deploy/compose.demo.yaml up --no-build --pull always --wait --wait-timeout 900
```

It listens at `bolt://127.0.0.1:7687`. **The demo has no password**: use made-up data on a
machine you trust. For real data, start from the [protected deployment](docs/protected-containers.md).

### Connect a Python application

```sh
python3 scripts/setup_python.py
```

Then run this with `.venv-brainwire/bin/python`:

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

To stop the server and keep its data:

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml down
```

## Learn more

| I want to… | Start here |
| --- | --- |
| Define my own nodes and relationships | [Ontology](docs/online-catalog.md) |
| Bring my data in, and keep it current | [Load, sync, query, permissions](docs/README.md#your-path-load-keep-current-query-permissions) |
| Give an AI agent context | [Agent quickstart](docs/agent-quickstart.md) |
| See a complete example | [Company graph](examples/company_brain/README.md) · [Obsidian vault](examples/obsidian/README.md) |
| Look around in a terminal | [Terminal workspace](docs/connected-status.md) |
| Run it for real | [Protected deployment](docs/protected-containers.md) · [Operator checklist](docs/beta-operator-checklist.md) |
| Keep a copy, or go on when a machine is lost | [How available the database is](docs/availability.md) |
| Know how it works inside | [Architecture](docs/architecture.md) |

Everything else is in the [guide index](docs/README.md).

## Current limits

We would rather tell you now:

- **One instance.** There is no automatic failover. Replication exists and is experimental.
- **One label per node**, and one relationship of each type between the same two nodes unless
  you give that type a key.
- **No time travel.** Model history as events; there is no `AS OF` read.
- **Vector search compares every vector of the label**, so its time grows with them: about
  120 ms for one million of 768 dimensions.
- **Virtual graphs are read-only.**

The [full list](docs/limits.md) has the details, and [BENCHMARKS.md](BENCHMARKS.md) has what we
measured, including the runs that failed.

## Contributing

Bug reports, documentation fixes and focused changes are welcome.

- Found a bug? [Open an issue](https://github.com/allandefraga/brainwire/issues/new?template=bug_report.yml)
  with a small example that uses made-up data.
- Want to change something? Read [CONTRIBUTING.md](CONTRIBUTING.md).
- Found a security problem? Follow [SECURITY.md](SECURITY.md) instead of opening an issue.

## License

[Apache 2.0](LICENSE).
