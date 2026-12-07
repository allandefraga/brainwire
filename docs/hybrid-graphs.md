# Hybrid graphs

A hybrid graph is a stored graph with a virtual graph attached to it. Some
labels live in RocksDB (the entities you curate and write); others stay in
DuckDB files or a DuckLake catalog (the facts that pile up elsewhere). A
**link** is a relationship type whose rows are rows of a lake table, with one
end pointing at a stored node by its `entity_id`. One Cypher statement reads
both sides.

This is milestone M1 of the [design](design/2026-12-04-hybrid-graphs.md):
read-only statements over the virtual labels, one attached graph, one link per
`MATCH`. It is experimental.

```mermaid
flowchart LR
  C[Bolt client] --> S["graph crm<br/>(stored + attachment)"]
  S --> P[planner: split each MATCH by backing]
  P --> ST["stored steps<br/>RocksDB snapshot from BEGIN"]
  P --> R["remote step<br/>SQL fragment"]
  R -->|"keys of stored nodes<br/>(bind join)"| D[(DuckDB file · directory · DuckLake<br/>pinned at first use)]
  D -->|"rows with the stored key<br/>(virtual anchor)"| PK[primary-key probe + stored ACL]
  PK --> ST
  ST & R --> X["local: WITH, aggregates,<br/>ORDER BY, LIMIT, functions"]
```

The attached virtual graph may also read Redshift or Databricks live; the bind
join's keys then go to the warehouse as `IN` lists (see
[warehouse sources](warehouse-sources.md#what-is-pushed-to-the-warehouse)).

## Attach

Both graphs must exist first: the stored graph (`brainwire db create`) and the
virtual graph (`brainwire vgraph create`). Then write a definition:

```json
{
  "version": "1",
  "attach": ["lake"],
  "links": [
    {"type": "PLACED_BY", "virtual": "lake", "table": "orders", "key": ["order_id"],
     "source": {"label": "Order", "columns": ["order_id"]},
     "target": {"label": "Customer", "columns": ["customer_id"]}}
  ]
}
```

`Order` is a label of the virtual graph `lake`; `Customer` is a stored label.
The stored end has one column, a string or integer whose text equals the stored
node's `entity_id`. With the server stopped:

```sh
brainwire hgraph attach crm --definition crm-hybrid.json
brainwire hgraph status crm --json
brainwire hgraph detach crm
```

`attach` checks the names (a label or type cannot be both stored and virtual,
every link has exactly one stored end), opens the source and describes the link
table, then writes `data_dir/.hybrid/crm.json` (directory 0700, file 0600). The
server reads it at start. A checkpoint does not carry this file: keep it with
your backups (`hgraph status` prints it). `hgraph status` also runs the checks
the server runs at start (names clashing with the stored catalog, the
definition, the source, the link tables) and exits 1 when the attachment would
not load; it needs the server stopped to read the stored catalog and says when
it could not. Detach before downgrading to a version without hybrid graphs,
which ignores the file.

The offline `brainwire cypher` command reads the stored graph only: on a hybrid
graph it refuses a query naming a label or type the stored catalog lacks.

Readers need read access to the stored graph to begin, and to the attached
graph's name to read its labels; without the second grant a query that names a
virtual label or link is refused with `Forbidden` (before any message names the
attached graph) and stored-only queries still run. Grants are read at BEGIN.

## Query

```cypher
// A customer's late orders: stored anchor, then one batch of keys to DuckDB.
MATCH (c:Customer {entity_id: $id})<-[:PLACED_BY]-(o:Order)
WHERE o.status = 'late'
RETURN o.order_id, o.amount ORDER BY o.amount DESC

// Late orders first, then their customers by primary key.
MATCH (o:Order)-[:PLACED_BY]->(c:Customer)
WHERE o.status = 'late'
RETURN c.name, count(o) AS late ORDER BY late DESC LIMIT 10

// Customers with or without orders.
MATCH (c:Customer) WHERE c.segment = 'smb'
OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order)
RETURN c.name, count(o)
```

How a `MATCH` runs:

- Its pattern is split by backing. The virtual part (the island) runs as one
  SQL statement on the attached source; the stored part runs as usual.
- **Stored first (bind join)** when the stored part has an entity-id or index
  anchor, when the boundary node is already bound, or when the island has no
  filter: the stored node keys go to DuckDB in batches of up to 65,536 keys
  (64 for the first batch when a later `LIMIT` without `ORDER BY` can stop the
  query early). Up to 64 keys are bound values; more go through a temporary key
  table (binding one long list is slow in DuckDB). Each batch costs about one
  scan of an unsorted link table.
- **Lake first (virtual anchor)** when the island has a filter and the stored
  part has no anchor: the fragment's rows bring the stored key, which is looked
  up in the stored primary-key index. A link whose stored node does not exist
  matches nothing.
- Filters on virtual properties are sent to SQL when they compare a property
  with a literal or parameter (`=`, `<>`, `<`, `IN`, `STARTS WITH`, `IS NULL`,
  `AND`/`OR`/`NOT`). Everything else (arithmetic, functions, filters across both
  sides) runs after the rows arrive, with the stored engine's semantics.
- Aggregation, `ORDER BY`, `DISTINCT`, `SKIP` and `LIMIT` run locally. A `LIMIT`
  without `ORDER BY` stops a lake-first fragment early.
- A query that reads only labels of the attached graph runs whole on it, as it
  would on the virtual graph.

`EXPLAIN <query>` returns one row per operator with `id`, `parent`, `operator`,
`tier`, `detail`, `source`, `snapshot` and `sql`. The SQL shows the key table,
never key values.

## Guarantees

- **Snapshot.** A transaction reads the RocksDB snapshot taken at BEGIN and one
  pinned snapshot of the source, taken the first time a query reads it
  (DuckLake snapshot id; a DuckDB file is fixed until restart). Both hold until
  COMMIT or ROLLBACK, so every RUN reads the same data. They are a pinned pair,
  not one instant: no writer updates both atomically.
- **ACL.** One visibility rule decides both sides. Stored nodes are checked
  before their keys go to SQL; virtual nodes are filtered in SQL and rechecked
  in Rust. A link is visible only when both ends are. Counts and aggregates are
  computed after filtering.
- **Lake down.** If the attached graph fails to load (its source does not open,
  its definition is missing or invalid, or the `.hybrid` file does not parse),
  the stored graph still serves stored-only queries; queries naming virtual
  labels or links fail with `Neo.TransientError.General.DatabaseUnavailable`
  and the server log says why. When the attachment's names are unknown (the
  definitions did not load), every label or type the stored catalog lacks fails
  that way. At start the definition is checked against the stored catalog: a
  stored label or type added after attach with an attached name
  (`db apply-ontology`, `cypher --ontology`) keeps the attachment failed, and queries
  naming that name fail too, instead of one side winning.
- **Deadlines and cancellation.** The query and transaction deadlines, and the
  server's cancellation flag, interrupt a running fragment; the source restarts
  on the same snapshot. A Bolt RESET is read only after the RUN in progress
  returns (the session waits for it), and hybrid results are materialized per
  RUN, so RESET does not interrupt a running fragment.
- A labeled, typed stored-only query on a hybrid graph runs as on a stored
  graph and never pins the source.

## Limits (M1)

Refused with `Neo.ClientError.Statement.NotSupported`, message
`unsupported on a hybrid graph: …`:

- writes in a statement that reads a virtual label, and any write to a virtual
  label or link (`label Order is virtual (graph lake); write to its source table`);
- more than one link in a `MATCH`, links without direction, variable-length
  relationships or path variables through the virtual part;
- unlabeled nodes or untyped relationships whose backing is ambiguous, including
  `MATCH (n)` and `MATCH (c:Customer)-[r]->(x)` on a hybrid graph;
- `EXISTS` and pattern predicates (`WHERE (c)<-[:PLACED_BY]-()`) whose pattern
  names a virtual label or link, has an untyped relationship, or starts from a
  virtual variable;
- a virtual variable bound by an earlier clause used again in a pattern;
- `OPTIONAL MATCH` that binds new stored and virtual variables together;
- non-constant property maps on virtual nodes.

Also not in M1: several attached graphs, partial aggregation pushed to SQL,
lazy paging of results (each RUN's result is materialized within the query
memory budget), `PROFILE`, row-count estimates for choosing the start side, the
local cache for link tables (they are read from the source, and so is a vertex
table that is also a link table), `EXPLAIN` of a query run whole on the attached
graph (it shows the hybrid plan, not the single SQL statement that runs),
refusing an offline ontology change (`db apply-ontology`, `cypher --ontology`)
that adds an attached name
(the next start reports the clash instead; online, `db.createLabel` and
`db.createRelationshipType` refuse attached names), and `db.labels()` /
`db.schema()` listing the virtual labels.

## Benchmark

`benchmarks/hybrid/` runs the design's goals G1 to G6 interleaved: a stored
label A, a virtual label B and a link L from A to B, against the same query on
an all-virtual graph, and stored queries with and without the attachment. See
its README for the numbers measured on a 1,000,000-row dataset: one stored key
to its virtual neighbour 13.6 ms (all-virtual 17.7 ms), a lake-first query with
`LIMIT 100` 37.9 ms (65.5 ms), and stored queries unchanged by the attachment;
counting the neighbours of 10,000 stored keys took 267 ms against 80.9 ms for the
all-virtual count, above the 2x goal (M2 pushes the aggregate into SQL).
