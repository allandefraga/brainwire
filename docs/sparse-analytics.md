# Sparse graph analytics through Cypher

Brainwire can build a CSR adjacency matrix from the local RocksDB graph and
run PageRank, inspect node degrees, identify connected components or compute directed reachability through
the existing `brainwire cypher`
command. These are implemented local procedures, not examples of future syntax.

## Directed reachability and shortest hop depth

```cypher
CALL graph.reachable({source:'a', sourceLabel:'Page', relationship:'LINK', maxDepth:3})
YIELD node, depth
RETURN node.entity_id, depth
```

The source is identified by label and stable `entity_id`; both are required.
The source appears at depth zero, and reachable nodes appear once at their
minimum directed hop count, in stable NodeId order. Cycles terminate. This is
an unweighted BFS over nonzero CSR entries, not a returned path; for weights see
[`graph.distances`](#weighted-shortest-distances). `weightProperty` is rejected. All selected relationships have unit weight.
`maxDepth` defaults to 10 and accepts 1..1000. Unknown/missing sources are errors.

The existing `maxNodes` and `maxRelationships` projection limits apply, and the
full bounded projection is built before traversal; shallow traversal is not
a promise of an equally small projection. BFS uses O(nodes) temporary memory
and O(nodes + visited CSR entries) time. Projection and traversal observe the
same transaction snapshot and pending writes. The per-RUN allocation guard also applies; see
[its memory boundaries](query-allocation-guards.md).

The matrix is ephemeral. Each call rebuilds it from the query transaction's
snapshot and pending writes. `graph.project` returns a summary and releases the
matrix; it does not register a named projection, create a file or cache results.
The authoritative data remains in RocksDB. Reopening a database reconstructs
the same matrix from its records; projection recovery is also checked after
forced writer termination in the store crash test.

## Return a shortest directed path

```cypher
CALL graph.shortestPath({source:'a', sourceLabel:'Page', target:'c', targetLabel:'Page', relationship:'LINK', maxDepth:3})
YIELD node, depth RETURN node.entity_id, depth
```

This returns the source, intermediate nodes and target in path order. Equal-hop
ties use stable CSR neighbor order. Source equal to target returns one node;
unreachable returns no rows; unknown endpoints are errors. The path is
unweighted, rejects `weightProperty` and builds the full bounded projection.
It is a Brainwire procedure, and does not use weights. Cypher's
[`shortestPath()`](local-cypher.md) returns a path with its relationships and
reads no projection.

## Weighted shortest distances

Experimental: the name and the options may change.

```cypher
CALL graph.distances({source:'a', sourceLabel:'Page', relationship:'LINK', weightProperty:'weight'})
YIELD node, distance
RETURN node.entity_id, distance
```

```mermaid
flowchart LR
  a -- 2 --> b -- 1 --> c
  a -- 5 --> c
  d((d))
```

The smallest sum of weights from the source to every node it reaches, following direction: above,
`b` is at 2 and `c` at 3. `d` is not reached and has no row; the source is at 0. Rows come in
stable NodeId order. Without `weightProperty` every relationship weighs 1. A relationship without
the property also weighs 1; a negative or non-numeric weight is an error. Weights and sums are
float64. It is Dijkstra's algorithm, in O((N + E) log N) time.

## Discover connected groups

```cypher
CALL graph.wcc({relationship:'LINK'})
YIELD node, component, size
RETURN node.entity_id, component.entity_id AS group, size
LIMIT 20
```

Weak connected components (WCC) ignore relationship direction: a chain
`a → b → c` belongs to one group. Strong connected components (SCC) require
mutual directed reachability: that chain has three groups, while
`a → b → c → a` has one. Replace `graph.wcc` with `graph.scc` in the query
to select the directed interpretation.

Each node produces one row. `component` is the representative **node**, chosen
by the smallest internal NodeId in its group; `size` is the number of nodes in
that group. This representative is deterministic for the same snapshot, but is
not a permanent community identifier across deletions, imports or merges.
Aliases and node properties work for both `node` and `component`:

```cypher
CALL graph.scc({relationship:'LINK'})
YIELD node AS member, component AS representative, size
WHERE member.entity_id = representative.entity_id
RETURN representative.entity_id, size
```

To count groups, use that same filter and `RETURN count(*) AS groups`.
The same procedures work through Python's Bolt driver against a named
Brainwire graph with read access:

```python
from brainwire import connect
from examples.python.connection import auth_from_env

with connect("bolt://127.0.0.1:17687", "pages", auth=auth_from_env(),
                          liveness_check_timeout=30) as graph:
    driver = graph.driver
    with driver.session(database="pages") as session:
        rows = session.run(
            "CALL graph.scc({relationship:$relationship}) "
            "YIELD node, component, size "
            "RETURN node.entity_id AS member, component.entity_id AS group, size "
            "LIMIT 20",
            relationship="LINK",
        ).data()
        print(rows)
```

Create `pages` with the Page/LINK ontology and import nodes before running this
snippet; set `BRAINWIRE_BOLT_AUTH_FILE` to a reader's credentials on protected
servers. See [the protected quickstart](protected-containers.md) for server setup.

All graph nodes participate, including isolates and nodes with no relationship
of the selected type. Their groups have size one. These procedures use unit
topology weights and reject `weightProperty`; zero or negative values stored
in an edge property do not remove its connection. Result order is ascending
NodeId, without ranking by group size.

WCC uses union by size with path compression. SCC uses iterative Kosaraju
traversal and a sparse transpose, avoiding recursion on long chains. The
algorithm stages use O(N + E) memory; WCC time is O((N + E) α(N)), and SCC time
is O(N + E). The complete query also pays for the RocksDB scan, endpoint lookup,
CSR sorting and eager result binding. `WHERE` and `LIMIT` apply afterwards and
do not reduce that work or bypass projection limits.

## Run the complete example

From the repository root, build the executable:

```sh
cargo build --locked --offline -p brainwire-server --bin brainwire
```

Initialize a synthetic graph. `MERGE` makes the example repeatable:

```sh
BRAINWIRE_MEMORY_CACHE=64MiB BRAINWIRE_MEMORY_MEMTABLES=16MiB \
./target/debug/brainwire cypher --database ./data/analytics-demo \
  --ontology examples/analytics/schema.json \
  --query "MERGE (a:Page {entity_id:'a', title:'Introduction'})
           MERGE (b:Page {entity_id:'b', title:'Storage'})
           MERGE (c:Page {entity_id:'c', title:'Recovery'})
           MERGE (a)-[:LINK {weight:2}]->(b)
           MERGE (a)-[:LINK {weight:1}]->(c)
           RETURN a.title, b.title, c.title"
```

Query the stored graph in a new process:

```sh
BRAINWIRE_MEMORY_CACHE=64MiB BRAINWIRE_MEMORY_MEMTABLES=16MiB \
./target/debug/brainwire cypher --database ./data/analytics-demo \
  --query "CALL graph.pagerank({relationship:'LINK', weightProperty:'weight'})
           YIELD node, score, iterations, converged
           RETURN node.title AS title, score, iterations, converged LIMIT 10"
```

`Storage` ranks above `Recovery`, which ranks above `Introduction`. Scores sum
to approximately one across the full result. The output is ordinary CLI JSON
with `fields` and `rows`. Returning `node` directly uses the usual node envelope.

## Procedure reference

The supported shape is:

```cypher
CALL graph.degree({relationship:'LINK'})
YIELD node AS page, outDegree AS outgoing, inDegree
WHERE outgoing > 0
RETURN page.title, outgoing, inDegree
LIMIT 10
```

Calls accept zero arguments or one options map (including a `$parameter`);
`graph.reachable` and `graph.distances` require a map specifying `source` and `sourceLabel`;
`graph.shortestPath` additionally requires `target` and `targetLabel`.
Explicit `YIELD` fields are required. Keywords ignore case;
procedure names and option/field names use the casing shown here. A call is
the first clause of its query, or of a `CALL { }`; `MATCH`, `WITH`, `ORDER BY` and
writes may follow it, so `CALL graph.pagerank() YIELD node, score SET node.rank = score`
stores a result. `YIELD *` is not supported. Earlier runs within a `QueryTransaction` may write data;
analytics sees those staged changes and rollback still discards them.

| Procedure | Available YIELD fields | Behavior |
| --- | --- | --- |
| `graph.project` | `nodeCount`, `relationshipCount`, `scannedRelationshipCount`, `nonZeroCount`, `csrBytes` | One summary row, including for an empty graph. |
| `graph.degree` | `node`, `outDegree`, `inDegree` | One row per node in NodeId order; counts selected relationships, including parallel edges, self-loops and zero-weight edges. |
| `graph.reachable` | `node`, `depth` | Each reachable node once in NodeId order, including source at depth zero; minimum unweighted directed hop depth. |
| `graph.distances` | `node`, `distance` | Each reachable node once in NodeId order, with the smallest sum of weights from the source. |
| `graph.shortestPath` | `node`, `depth` | Ordered nodes on one minimum-hop directed path; empty if unreachable. |
| `graph.wcc` | `node`, `component`, `size` | One row per node; groups ignore direction, including isolates. |
| `graph.scc` | `node`, `component`, `size` | One row per node; groups require mutual directed reachability, including isolates. |
| `graph.pagerank` | `node`, `score`, `iterations`, `converged`, `residual` | One row per node, descending score then ascending NodeId for ties. `LIMIT` selects from that order. Empty graphs return no rows. |

`RETURN count(*)` and the existing projection/aggregation rules also work.
Filtering with `YIELD ... WHERE` filters results after the algorithm; it does
not restrict the graph used to calculate scores. `LIMIT` likewise does not
reduce the projection size or bypass validation/limits.

## Options and limits

| Option | Procedures | Default | Accepted values |
| --- | --- | --- | --- |
| `relationship` | All | All types | Existing relationship type name. |
| `maxNodes` | All | 100,000 | Integer 1–10,000,000. Counts all nodes, including isolated nodes. |
| `maxRelationships` | All | 1,000,000 | Integer 1–1,000,000,000. Bounds all outgoing records scanned, before type filtering. |
| `weightProperty` | project, pagerank, distances | Unit weights | Nonempty property name on relationships. |
| `source` | reachable, shortestPath, distances | Required | Stable entity_id of the starting node. |
| `sourceLabel` | reachable, shortestPath, distances | Required | Existing node label of the starting node. |
| `maxDepth` | reachable, shortestPath | 10 | Integer 1–1,000; source is returned at depth 0. |
| `target` | shortestPath | Required | Stable entity_id of the ending node. |
| `targetLabel` | shortestPath | Required | Existing node label of the ending node. |
| `maxIterations` | pagerank | 100 | Integer 1–1,000. |
| `dampingFactor` | pagerank | 0.85 | Finite number in [0, 1]. |
| `tolerance` | pagerank | 0.00000001 | Finite nonnegative L1 residual threshold; zero disables early stopping. |

Unknown options, unknown output fields, duplicate aliases and invalid arguments
are errors, including on an empty graph. A failed call poisons an explicit
query transaction and discards its staged writes, matching existing Cypher
error behavior. Analytics uses snapshot isolation; it does not add serializable
range dependencies to a mixed read/write transaction.

Missing weight properties default to 1. Explicit weights must be numeric,
nonnegative, finite and representable as a nonzero float32 when positive.
Both catalog columns and flexible extra properties are supported. Zero weights
have no matrix entry and no influence on ranking. Multiple relationships with
the same source and target have their weights summed; a float32 sum overflow
is rejected. Therefore `relationshipCount` can exceed `nonZeroCount`.

PageRank normalizes outgoing weights per source. Nodes with no positive outgoing
weight redistribute their rank uniformly to all nodes. Accumulation uses
float64; topology weights use float32. `iterations` is the number actually run,
and `residual` is the last L1 score change. With tolerance zero, `converged` is
false because convergence checking was disabled: `maxIterations` then is the exact number of rounds. Damping 1 is accepted but
convergence is not guaranteed for every graph.

## Memory and durability boundaries

The store scan visits the transaction snapshot and write overlay in key order,
without materializing all node/relationship property values. The projection,
CSR construction buffers and results still live in memory. Cardinality limits
are guardrails, **not a hard process or query memory budget**.

`csrBytes` measures the memory allocated for the matrix: row offsets, column indices
and float32 values. It excludes NodeId mapping, degree arrays, build buffers,
algorithm buffers, result rows, allocator overhead and RocksDB. It is not RSS.
A matrix with N nodes and E nonzero coordinates needs approximately
`12 * N + 8 * E` bytes, plus up to a quarter of unused room. It is built in place, without a
second copy. The query budget is charged those bytes and 128 per node before they are
allocated; `graph.scc` adds 4 per coordinate, and `graph.distances` keeps 12 per relationship
instead of 8.

This is single-process analytics. The embedded CLI needs exclusive database
access; the Bolt server can run the same procedures against a selected named
database. There is no distributed execution, persistent projection registry
or live algorithm visualization in the TUI yet.
Configured [node visibility](node-acl.md) filters topology before algorithms;
restricted callers cannot request `scannedRelationshipCount`. The server's shared query pool and per-RUN guard account conservatively for
projection growth before allocation. Components also reserve their algorithm
buffers before execution and check deadlines during traversal. These are
accounting guardrails, not allocator-enforced RSS limits. Storage calls and CSR
construction/sorting can overshoot a cooperative deadline. Streaming execution
and a measured hard memory envelope remain work for production scale.

## Reproduce the volume workload

```sh
cargo build --locked --offline -p brainwire-cypher --example sparse_analytics
/usr/bin/time -l ./target/debug/examples/sparse_analytics 100000
/usr/bin/time -l ./target/debug/examples/sparse_analytics 1000000
```

`time -l` is macOS-specific. The example itself works without that wrapper.
It creates a temporary database, imports through normal graph APIs in bounded
transactions, closes/reopens it, builds the matrix, computes PageRank, and runs
an end-to-end Cypher top-five query. It checks counts, score mass and the expected
top node, prints JSON timings, and removes its own temporary database on exit.
The workload combines ring links and a common hub, so PageRank is nonuniform.
It uses a 64 MiB RocksDB cache and 16 MiB memtable budget. Results from the first
measured run are in [the benchmark report](benchmarks/2026-09-30-sparse-analytics.md).

For disconnected directed rings and chains, with asserted group counts after
closing/reopening RocksDB and five warm end-to-end query samples:

```sh
cargo run --release --locked --offline -p brainwire-cypher --example components -- 100000
```

This creates and removes its own synthetic temporary database. It exercises
100,000 nodes and 99,500 relationships under a 256 MiB query accounting limit;
it does not measure RSS or establish production latency percentiles.
Append `10` after the node count for a denser 972,500-relationship fixture with
the same asserted component counts and memory accounting limit.
The [measured component report](benchmarks/2026-10-13-components.md) records
the 100,000-node workload and protected Python/Bolt restart verification.
