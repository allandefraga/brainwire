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

## Side by side with Neo4j

Commit `14023cd1`, one engine fix before release 0.46.0, and Neo4j Community 5.26, on one laptop, each in a
container with 4 CPUs and 4 GiB. The answers were the same wherever both finished. Ratio is
Brainwire / Neo4j: for a time or a size, lower is better for Brainwire; for a rate (↑), higher is.
In brackets, the 95% interval.

**Where Neo4j is ahead**

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Permission check, top 10 by an index, reader with 1 principal (1) | 1.23 ms | 4.18 ms | 3.40 (3.20 to 3.51) |
| Social network read IC4, median | 4.43 ms | 8.39 ms | 1.89 (1.76 to 2.02) |
| Analytical query BI12, median | 2.14 s | 3.67 s | 1.72 |
| Social network read IC1, median | 4.18 ms | 6.21 ms | 1.48 (1.34 to 1.56) |
| Offline import, 1 million nodes | 12.5 s | 16.8 s | 1.35 (1.33 to 1.50) |
| Small updates, per second ↑ | 3,804 | 2,585 | 0.68 (0.59 to 0.92) |
| Small writes beside readers, per second ↑ | 1,360 | 1,078 | 0.79 (0.69 to 0.83) |

**Where Brainwire is ahead**

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Analytical query BI14, median | 2.71 s | 0.359 s | 0.13 |
| Social network read IC6, median | 990 ms | 116 ms | 0.12 (0.12 to 0.12) |
| Permission check, count, reader with 50 principals | 389 ms | 76.1 ms | 0.20 (0.19 to 0.22) |
| Store on disk, 1 million nodes | 579 MiB | 171 MiB | 0.30 (0.30 to 0.30) |
| Memory after the social network reads (2) | 3,136 MiB | 1,672 MiB | 0.53 (0.52 to 0.55) |
| Reads beside writers, p99 | 3.93 ms | 2.65 ms | 0.67 (0.65 to 0.71) |
| Social network mix, 32 clients, per second ↑ | 1,869 | 2,258 | 1.21 (1.17 to 1.22) |

Of 20 social network reads, Neo4j is ahead in 8, Brainwire in 6, and 6 show no clear difference.
Of 20 analytical queries, Neo4j is ahead in 4, Brainwire in 11, 4 overlap, and 1 has no comparison.

Read these with care:

- **We wrote the kit, and one of the two systems.** Rows that do not name the social network or an
  analytical query use a graph we generate.
- **These are not LDBC Benchmark Results.** The social network data generator and the query
  definitions come from the LDBC Social Network Benchmark (SNB), published by the
  [Linked Data Benchmark Council](https://ldbcouncil.org). The Cypher is ours: based on LDBC SNB,
  not an official (audited) LDBC result.
- **Neo4j had a small page cache.** Its own tool recommends 512 MiB for this container, which is
  less than its stores. We did not test a larger one.
- **We had seen the queries.** We made Brainwire faster where it was slow, and did nothing of the
  kind for Neo4j.
- (1) Most of this gap is a constant `AND true` in our query text, and not the permission check: in a
  second experiment, removing it took this query from 70.3 ms to 1.54 ms. (2) Of Neo4j's memory,
  2 GiB are the heap its tool recommends.

What a permission costs, against the same engine on a graph without the hidden data, for a reader with
up to 50 groups: lookups and short paths take at most 1.20 times as long, 1.4 to 1.7 at a node with very
many neighbours. Groupings, searches and sorted reads take up to 43 times when little is visible, and a
count of a whole label 48 to 68 times, because the unrestricted one reads a stored total.
[The details](BENCHMARKS.md#what-a-permission-costs) also say where Neo4j is ahead.

[More results, the method and how to repeat it](BENCHMARKS.md#brainwire-046-and-neo4j-community).
Features side by side, and how to choose: [Brainwire and Neo4j](docs/compared-with-neo4j.md).

## Quickstart

> **v0.46.0** <!-- brainwire-release-version --> · All you need is Docker.

### Try a connection with Docker

This creates two connected nodes, prints the connection, and leaves nothing behind.

```sh
BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.46.0 # brainwire-release-version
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
git clone --branch v0.46.0 https://github.com/allandefraga/brainwire.git # brainwire-release-version
cd brainwire
export BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.46.0 # brainwire-release-version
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
