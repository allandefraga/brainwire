# Hybrid graphs

A hybrid graph is a stored graph with one or more virtual graphs attached to it. Some
labels live in RocksDB (the entities you curate and write); others stay in
DuckDB files, a DuckLake catalog, Parquet and Delta files, or a Redshift or
Databricks warehouse read live (the facts that pile up elsewhere). A
**link** is a relationship type whose rows are rows of a lake table, with one
end pointing at a stored node by its `entity_id` or by an indexed property
([links by property](#links-by-property)). One Cypher statement reads
both sides.

This is milestones M1 and part of M2 of the
[design](design/2026-12-04-hybrid-graphs.md): read-only statements over the
virtual labels, several attached graphs, two links per `MATCH`; aggregates and
projections pushed into the SQL, results paged by PULL, `files` sources and
live [warehouse sources](warehouse-sources.md).
It is experimental.

```mermaid
flowchart LR
  C[Bolt client] --> S["graph crm<br/>(stored + attachment)"]
  S --> P[planner: split each MATCH by backing]
  P --> ST["stored steps<br/>RocksDB snapshot from BEGIN"]
  P --> R["remote step<br/>SQL fragment"]
  R -->|"keys of stored nodes<br/>(bind join)"| D[(DuckDB file · directory · DuckLake ·<br/>Parquet/Delta · Redshift · Databricks,<br/>pinned at first use)]
  D -->|"rows with the stored key<br/>(virtual anchor)"| PK[primary-key probe + stored ACL]
  PK --> ST
  ST & R --> X["local: WITH, aggregates,<br/>ORDER BY, LIMIT, functions"]
```

When the attached virtual graph reads Redshift or Databricks live, each
fragment first fetches its tables' scans into DuckDB temp tables (the bind
join's keys go to the warehouse as `IN` lists, see
[warehouse sources](warehouse-sources.md#what-is-pushed-to-the-warehouse)), then
runs on them. Those scans are bounded by the warehouse row cap and byte limit,
not by the query memory budget, and a paged RUN pages the fragment's result,
not its scans. Each statement or bind batch frees the previous one's scans
when it loads its own, so a RUN of many batches holds one batch's scans at a
time.

## Attach

Both graphs must exist first: the stored graph (`brainwire db create`) and the
virtual graph (`brainwire vgraph create`), of any source kind: a DuckDB file or
directory, DuckLake, a `files` source of Parquet and Delta tables, local or
in `s3://`, `gs://` or `az://` storage (Redshift `UNLOAD` slices and Databricks
Delta tables are read in place; see [virtual graphs](virtual-graphs.md)), or a
live `redshift` or `databricks` source ([warehouse sources](warehouse-sources.md)).
Then write a definition:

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
Several graphs can be attached, each link naming its own (`"virtual"`):

```json
{"version": "1", "attach": ["lake", "desk"], "links": [
  {"type": "PLACED_BY", "virtual": "lake", "table": "orders", "key": ["order_id"],
   "source": {"label": "Order", "columns": ["order_id"]},
   "target": {"label": "Customer", "columns": ["customer_id"]}},
  {"type": "FILED_BY", "virtual": "desk", "table": "tickets", "key": ["ticket_id"],
   "source": {"label": "Ticket", "columns": ["ticket_id"]},
   "target": {"label": "Customer", "columns": ["customer_id"]}}]}
```

A label or relationship type may belong to one attached graph only: `attach`
refuses a definition where two attached graphs declare the same name.
The stored end has one column, a string or integer whose text equals the stored
node's `entity_id`, or the value of a stored property (below). With the server
stopped:

```sh
brainwire hgraph attach crm --definition crm-hybrid.json
brainwire hgraph status crm --json
brainwire hgraph detach crm
```

### Links by property

When no warehouse column holds the stored `entity_id` (it is generated, or
adopted by entity resolution), match the stored end by an indexed property of
the stored label instead, with `stored_key`:

```json
{"type": "FILED_BY", "virtual": "desk", "table": "tickets", "key": ["ticket_id"],
 "source": {"label": "Ticket", "columns": ["ticket_id"]},
 "target": {"label": "Customer", "columns": ["customer_email"]},
 "stored_key": {"property": "email", "normalize": ["lower", "trim"]}}
```

- A row's stored end is **every** visible `Customer` whose `email` has the
  text of the row's `customer_email`, as in a join: two customers with the same
  email give the row two relationships (each relationship's element id carries
  its stored node). A NULL column, or a customer without the property, gives
  none. Values compare as text; an integer property matches its canonical text.
  The property must be a string or an integer: `attach` refuses a declared float
  or boolean, and a query that reaches a node with such a value fails.
- `normalize` (optional) applies `trim` (spaces at both ends) and `lower` to
  the **warehouse** column before it is compared; the stored value is used as
  it is, so store it normalized. The column must be text.
- The property must have an online index on the stored label (`CREATE INDEX
  FOR (c:Customer) ON (c.email)`, or the ontology's `indexed_fields`):
  `attach` refuses it otherwise, and a query whose index went away fails
  with `Neo.ClientError.Schema.IndexNotFound` instead of scanning. `attach` also
  refuses an unknown label or property (naming the property that differs only
  in case, or the several that do), a normalizer listed twice, and a
  normalizer on a non-string property or a non-text column.
- Stored first, the bound customers' `email` values go to the source as the
  key list (`lower(trim(customer_email)) IN (...)`, to a warehouse as well);
  lake first, each row's normalized value is looked up in the index. Batches,
  ACL (a relationship is visible when both ends are), grants, two links per
  `MATCH`, paging and a source that is down behave as for `entity_id` links.
- One fragment compares the columns of two links that meet at one stored node
  (virtual, stored, virtual): when the links match different properties, the
  `MATCH` is cut at that node as across two attached graphs (a path), and
  refused when the two links are in separate patterns.
- A warehouse applies its own `LOWER` and `TRIM` to the pushed key list, and
  DuckDB applies its own to the rows that come back. For ASCII they agree; a
  warehouse that lowercases a non-ASCII letter differently from DuckDB can
  leave a row out.

### Link properties and shared types (timelines)

A link's relationship carries columns as properties, and constants. A
`datetime_utc` property is the column's instant as UTC text
(`2026-09-02T08:00:00+00:00`, with `.ffffff` when it has a fraction), the same
text the memory worker writes on a stored `HAD_EVENT`:

```json
{"type": "HAD_EVENT", "virtual": "lake", "table": "orders", "key": ["order_id"],
 "source": {"label": "Customer", "columns": ["customer_id"]},
 "target": {"label": "Order", "columns": ["order_id"]},
 "constants": {"event_type": "order_placed", "importance": 0.6},
 "properties": {"at": {"column": "placed_at", "type": "datetime_utc"},
                "channel": "channel"}}
```

- Text without a zone is UTC; a date or an 8-digit `YYYYMMDD` is midnight; a
  number, or text of 9 digits or more, is an epoch (seconds below 10^11,
  milliseconds from there). A row whose instant is NULL or not an instant has
  no relationship, as the worker writes no edge for it.
- A constant is a string, number or boolean; filters on it and on a
  `datetime_utc` property are sent to the source.
- A link with `constants`, or whose `type` other links share, has a **shared
  type**: any number of links may use it, and so may the stored graph. A
  read-only query naming `HAD_EVENT` reads the stored edges and every such
  link, and `type(r)` is `HAD_EVENT`. A statement that writes sees the stored
  edges only. Pattern predicates naming a shared type are refused.

`attach` checks the names (a label or type cannot be both stored and virtual,
nor in two attached graphs; every link has exactly one stored end), opens each
source and describes the link tables, then writes `data_dir/.hybrid/crm.json` (directory 0700, file 0600). The
server reads it at start. A checkpoint does not carry this file: keep it with
your backups (`hgraph status` prints it). `hgraph status` also runs the checks
the server runs at start (names clashing with the stored catalog, the
definition, the source, the link tables) and exits 1 when the attachment would
not load; it needs the server stopped to read the stored catalog and says when
it could not. Its `attachments` list gives each attached graph's `status`
(`ok` or `failed`), the `error`, and `retried_by_server`: a source that is
down is retried by the server (below); a name clash or an invalid definition
is not. Detach before downgrading to a version without hybrid graphs,
which ignores the file.

The offline `brainwire cypher` command reads the stored graph only: on a hybrid
graph it refuses a query naming a label or type the stored catalog lacks.

Readers need read access to the stored graph to begin, and to each attached
graph's name to read its labels; without that grant a query that names a
label, type or link of the attached graph is refused with `Forbidden` (before
any message names the attached graph). Unlabeled nodes and untyped
relationships range over the stored graph and the attached graphs the reader
may read only: for that reader, `MATCH (n)` returns the stored nodes and those
of its granted attached graphs (it can see no row of the others). Grants are
read at BEGIN.

## Online administration

A running server creates, replaces and drops virtual graphs, and attaches and
detaches them, without a restart. Instance admins only (or a server without
authentication), and calls that change something need a write grant on the session's
graph and a write transaction; others get `Neo.ClientError.Security.Forbidden`. Each is one
`CALL`, optionally with `YIELD`:

| Call | Does | Yields |
| --- | --- | --- |
| `dbms.vgraph.create(name, mappingJson, {replace: true}?)` | the checks of `vgraph create`, then stores and serves it; `replace` replaces an existing one, and the graphs attaching it read the new one. With `replace`, a mapping equal to the served one is a no-op (`unchanged`) | `name, status, detail` |
| `dbms.vgraph.drop(name)` | refused while a stored graph attaches it | `name` |
| `dbms.vgraph.list()` | every definition | `name, kind, status, credentials, mapping_digest` |
| `dbms.vgraph.show(name)` | the stored definition, as `create` takes it (to back it up or copy it) | `name, mapping` |
| `dbms.vgraph.setCredentials(name, map)` | in-memory credentials ([shapes](warehouse-sources.md#credentials)) | `name, status, detail` |
| `db.hybrid.attach(definitionJson)` | the checks of `hgraph attach`, on the session's graph; replaces its attachment set | `graph, attached` |
| `db.hybrid.detach(vgraphName)` | removes one attached graph and its links | `graph, attached` |
| `db.hybrid.status()` | each attached graph as served now | `graph, vgraph, status, detail` |

`status` is `ok`, `credentials_required` or `failed` (`create` also returns
`unchanged`); `credentials` is `present`, `required` or `not_needed`. The
`detail` of `create` and `setCredentials` is null, or says how many rows have a
NULL in their key and so are not in the graph, per label and relationship type
(`rows left out (NULL in the key): Order 3`); the graph is served all the same.
An error of either names the credentials only when the source refused the login
or could not be reached; a mapping that does not fit the source (a repeated key,
a missing column) is reported as that.
Definitions are written to the data directory, so a restart loads them;
credentials never are.

For loading a large batch of nodes and edges online, see
[online bulk load sessions](online-bulk-load.md) (`db.bulk.*`).

A client that pushes its mappings at every start need not rescan its sources:

```mermaid
sequenceDiagram
  participant C as Client
  participant S as Server
  C->>S: dbms.vgraph.list()
  S-->>C: mapping_digest per graph
  alt digest equals the client's
    C->>C: skip the push
  else differs, or no such graph
    C->>S: dbms.vgraph.create(name, mapping, {replace: true})
    S-->>C: ok / credentials_required / failed (checks run)
  end
```

`mapping_digest` is the SHA-256 (hex) of the stored mapping as canonical JSON:
parsed, validated, paths made absolute, keys in a fixed order, so whitespace and
key order in the pushed text do not change it (empty for a definition that no
longer parses). `create` with `{replace: true}` compares the same way: when the
mapping equals the stored one and the graph is served, it returns `unchanged`
without reopening the source or running the checks (key uniqueness and dangling
edges, `count(*)` in a warehouse), and online credentials stay as they are. A
graph that is not served (`credentials_required`, `failed`) is created again. A running
transaction keeps the graphs it began with; the next one sees the change.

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
  query early), and the buffered rows stay under 1/16 of the query memory. Up to 64 keys are bound values; more go through a temporary key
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
- **Aggregates go into the SQL** when they read only the virtual part and the
  query groups by stored values (or not at all): `count`, `sum`, `avg`, `min`,
  `max`, also with `DISTINCT`. The fragment returns one row of partial results
  per stored key (`count(DISTINCT x)` returns the key's distinct values), and
  the local aggregation combines them, so `count(b)` over 10,000 stored keys
  returns 10,000 small rows instead of every `b`. The ACL filter runs in the
  SQL before the aggregate. `sum` and `avg` are pushed only over number
  columns, and `min` and `max` over number, text and boolean columns, so a
  type the row path refuses (text to `sum`) is refused the same way.
  `collect`, percentiles, standard deviations, a grouping key on the virtual
  part and a filter that is not sent to SQL keep the row-by-row path;
  `EXPLAIN` says `partial aggregates` when it applies.
- **Only the properties the query reads** come back from the source: a node
  returned whole (or passed to `properties()`, `keys()` or a map projection,
  or carried by `WITH`) brings every mapped property, otherwise only those the
  query names. A query that reaches a node through `startNode`, `endNode`,
  `nodes` or `relationships` reads every property of every virtual label.
- `ORDER BY`, `DISTINCT`, `SKIP`, `LIMIT` and the other aggregates run
  locally. A `LIMIT` without `ORDER BY` stops a running fragment early, on
  either side.
- A query runs whole on the attached graph, as one SQL statement as it would on
  the virtual graph, when every clause is `MATCH`, `UNWIND`, `WITH` or
  `RETURN`, it names at least one label, every label and relationship type it
  names belongs to one attached graph (no stored name, no link), every
  relationship is typed, and it has no pattern predicate. Its result pages
  as on a plain virtual graph (see Paging below). On a warehouse source, its single-table
  aggregates are pushed to the warehouse exactly as on the virtual graph served
  by itself ([warehouse sources](warehouse-sources.md)): `MATCH (p:Payment)
  RETURN count(p)` reads one row, not a capped scan.
- **Unlabeled nodes and untyped relationships** range over every backing: a
  `MATCH` whose labels and types leave a node's or relationship's backing open
  (`MATCH (n)`, `MATCH (a)-[r]->(b)`, `MATCH (c:Customer)-[r]-(x)`, types of
  several backings such as `[:KNOWS|PLACED_BY]`, an undirected link) runs as
  one branch per consistent backing: the stored graph as today, each attached
  graph (its own untyped handling, a `UNION ALL` over its tables, within its
  union limits), and each link (oriented from its stored end). Every row goes
  through every branch, so `WHERE`, `ORDER BY`, `SKIP`, `LIMIT`, aggregates and
  visibility apply to all of them together, and an `OPTIONAL MATCH` emits its
  null row only when no branch matched (it runs its links' fragments per input
  row). `EXPLAIN` shows the branches under an `Alternatives` operator. A lone
  unlabeled node (`MATCH (n)`) is one branch per label, so a `LIMIT` with no
  `ORDER BY`, `DISTINCT`, aggregate or `WHERE` after it, and a filter sent to
  SQL whole, reaches each table's scan: `MATCH (n) RETURN n LIMIT 300` reads at
  most 300 rows per table, also on a warehouse table above the row cap. A
  virtual node of one label has exactly that label (one table, one label), so
  in its branch a label test on it (`n:Order`, `'Event' IN labels(n)`, and
  `NOT`, `AND`, `OR` over them) is decided when the query is planned: a branch
  whose test is false is not run, and a true one leaves the rest of the
  filter. `MATCH (n) WHERE NOT 'Event' IN labels(n) AND n.__schema_marker IS
  NULL RETURN n LIMIT 300` therefore sends `n.__schema_marker IS NULL` to SQL
  (a property the mapping does not have is null there, so the test is simply
  true, also on a warehouse) and the `LIMIT` with it.
  Anything else that stays local (arithmetic, functions, a comparison with
  another variable) keeps that branch's `LIMIT` local and its scan whole. One
  `MATCH` holds at most 64 branches (each link and each label is one): above
  that the lone node stays one branch over all tables, and an untyped hop with
  more possible backings is refused. When the attachment's names are unknown
  (its definition did not load), every unlabeled or untyped pattern fails with
  `DatabaseUnavailable`, as a named one does. One
  `MATCH` reads one attached graph, except through a stored node between two
  links (below); with several attached, parts of one `MATCH` that could land
  on two graphs are refused. A node such a `MATCH` binds
  is stored in some rows and virtual in others: it can be returned, filtered
  and aggregated, but not used again in a later pattern.
- **Two links in one `MATCH`.** A pattern may cross two links, typed or
  untyped, so the two-hop neighbourhood `MATCH (e:Customer {entity_id: $id})
  WITH e MATCH (e)-[]-(m)-[r2]-(n)` answers whatever backs `m` and `n`:
  - stored, virtual, stored (`(a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b)`):
    one fragment reads both links; the end bound earlier (or anchored by its
    properties) is the bind join's key, and the other end's key comes back
    with each row and is looked up in the stored graph (a missing or invisible
    node drops the row, as a probed boundary does). Stored patterns that read
    that other end run after the fragment.
  - virtual, stored, virtual (`(o1:Order)-[:PLACED_BY]->(c)<-[:PLACED_BY]-(o2)`):
    one fragment when both links belong to one attached graph; across two
    attached graphs (`(o:Order)-[:PLACED_BY]->(c)<-[:FILED_BY]-(t:Ticket)`)
    the `MATCH` is cut at the stored node: the first part, then a bind join
    from it into the other graph.
  Relationship uniqueness holds as in one `MATCH` (two links of one type never
  bind the same relationship). Untyped two-hop patterns count against the 64
  branches above, each attached graph needs its grant, and an attached graph
  that is down fails the query. A third link in one `MATCH` is refused.
- Without `ORDER BY`, rows come in the order the source returns them, not in
  the order of the rows that drove the join (Cypher promises no order).

`EXPLAIN <query>` returns one row per operator with `id`, `parent`, `operator`,
`tier`, `detail`, `source`, `snapshot` and `sql`. The SQL shows the key table,
never key values, and a restricted reader gets a null `snapshot` for the source.
Drivers also get the same operators as a tree, in `summary.plan`.

## Guarantees

- **Snapshot.** A transaction reads the RocksDB snapshot taken at BEGIN and one
  pinned snapshot of the source, taken the first time a query reads it
  (DuckLake snapshot id; each Delta table's version and each Parquet table's
  file list; a DuckDB file is fixed until restart; a Redshift read-only
  transaction, or each Databricks table's Delta version). Both hold until
  COMMIT or ROLLBACK, so every RUN reads the same data. They are a pinned pair,
  not one instant: no writer updates both atomically. One exception: the
  Parquet file list is pinned by file name, so a file rewritten in place under
  the same name (Redshift `UNLOAD ... ALLOWOVERWRITE`) is read with its new
  contents by the next fragment, even inside a transaction or a paged RUN.
  Write new names (or use Delta) when readers must not see a mix.
- **ACL.** One visibility rule decides both sides. Stored nodes are checked
  before their keys go to SQL. Virtual nodes are filtered in SQL on every table
  reference; those a fragment returns are checked again in Rust. Aggregates
  computed in the fragment return no nodes, so they rest on the SQL filter
  alone, which runs before the grouping. A link is visible only when both ends
  are. Counts and aggregates are computed after filtering. A label whose ACL is
  all mapping constants (a table-level grant, [virtual graphs section
  6](virtual-graphs.md#6-permissions)) is decided once per query: hidden, it
  reads nothing; visible, it reads as for an unrestricted reader, so a single
  table aggregate still runs whole on a warehouse.
- **Table scope.** A reader's `table_scope` hides nodes by their ACL `sources`,
  and a link by its ends and by the link's own optional `sources`; a link
  without `sources` follows its ends. See [the table
  axis](guides/virtual-acl.md#the-table-axis).
- **Names.** `db.labels()` and `db.relationshipTypes()` list the stored names
  plus the labels, relationship types and links of every attached graph the
  reader holds the grant for; the names of an attached graph it may not read
  never appear.
- **Lake down.** If an attached graph fails to load (its source does not open,
  its definition is missing or invalid, or the `.hybrid` file does not parse),
  the stored graph still serves stored-only queries, and the other attached
  graphs their queries; queries reading it (by name or through an unlabeled
  pattern) fail with `Neo.TransientError.General.DatabaseUnavailable`, whose
  message names the attached graph and its source kind, and the server log
  says why. A source that did not open, or whose link table could not be
  described, is reopened on a background thread, started by the first query
  that reads it; that query and every one until the attempt succeeds fail at
  once (never waiting for the source). After a failed attempt the next waits
  1 s, then doubling up to 60 s. Once it opens, queries read it without a
  restart. When the attachment's names are unknown (the
  definitions did not load), every label or type the stored catalog lacks fails
  that way. At start the definition is checked against the stored catalog: a
  stored label or type added after attach with an attached name
  (`db apply-ontology`, `cypher --ontology`) keeps the attachment failed, and queries
  naming that name fail too, instead of one side winning.
- **Paging.** A query that runs whole on the attached graph (above) streams by
  PULL as on a plain virtual graph, whatever it aggregates, sorts or limits
  (DuckDB computes that inside the statement): RUN answers before the
  statement's first row, the statement's cursor is read as the client pulls,
  and memory follows the page, plus about 70 bytes per distinct virtual node or
  relationship returned whole (the id table), charged to the query budget.
  Any other RUN streams by PULL, as on a stored graph, when all of these
  hold: it has one part (no `UNION`); no `WITH` or `RETURN` aggregates, sorts (`ORDER BY`),
  deduplicates (`DISTINCT`) or uses `SKIP` or `LIMIT`; it does not write; it is
  not `EXPLAIN` or a catalog procedure. So, when the rest holds, a query that
  names no label at all (`UNWIND range(1, 1000000) AS x RETURN x`), one with a
  stored label, type or link, and an otherwise all-virtual query with a `CALL`
  clause (other than a catalog procedure) all page. Then RUN answers before the
  first fragment row, the fragment runs as the client pulls, and memory follows
  the page, not the result, except that each distinct virtual node or
  relationship keeps an identity entry (about 200 bytes, charged to the query
  budget) for the RUN, and the fragment's own id table (about 70 bytes per
  entity) while it runs.
  Every other RUN is materialized within the query memory budget.
- **Deadlines and cancellation.** In a paged RUN, a client that stops pulling
  pauses the fragment: DuckDB is idle and the source connection and pinned
  snapshot are held, as a stored result holds its snapshot; time spent waiting
  for the client does not count against the query deadline. A Bolt RESET or
  DISCARD, closing the session, the transaction deadline and the server's
  cancellation flag end it, and the source restarts on the same snapshot. A
  materialized RUN is ended by the query and transaction deadlines, the
  cancellation flag and RESET. A
  warehouse scan a fragment is fetching is cancelled in the warehouse by the
  same deadlines and flag, and no scan starts once they have fired.
- A labeled, typed stored-only query on a hybrid graph runs as on a stored
  graph and never pins the source.

## Limits

Refused with `Neo.ClientError.Statement.NotSupported`, message
`unsupported on a hybrid graph: …`:

- writes in a statement that reads a virtual label (also through an unlabeled
  pattern: `MATCH (n) DETACH DELETE n` on a hybrid graph), and any write to a
  virtual label or link (`label Order is virtual (graph lake); write to its source table`);
- more than two links in a `MATCH` (also in one branch of an unlabeled or
  untyped pattern), variable-length relationships or path variables through
  the virtual part;
- a node bound by an unlabeled or untyped pattern used again in a later
  pattern, and one `MATCH` reading two attached graphs other than through a
  stored node between two links (also when only its untyped parts could, as
  in `MATCH (a)-[r]->(b), (t:Ticket)` with `lake` and `desk` attached);
- an `OPTIONAL MATCH` through links of two attached graphs (the untyped form,
  `OPTIONAL MATCH (c)-[]-(m)-[]-(n)`, answers);
- `EXISTS` and pattern predicates (`WHERE (c)<-[:PLACED_BY]-()`) whose pattern
  names a virtual label or link, has an untyped relationship, or starts from a
  virtual variable; the same holds for `COUNT { }`, `COLLECT { }`, `CALL { }`, pattern
  comprehensions and `shortestPath`;
- `inDegree` and `outDegree` without types, with a virtual type or with a type that is not
  written as text, and every `algo.*` call: they read stored relationships only;
- a virtual variable bound by an earlier clause used again in a pattern;
- `OPTIONAL MATCH` that binds new stored and virtual variables together;
- non-constant property maps on virtual nodes.

Not built yet: writes in a statement that reads a virtual label,
`PROFILE`,
prefetching the next bind batch while one is joined, row-count estimates
for choosing the start side, the local cache for link tables (they are read
from the source, and so is a vertex table that is also a link table),
`EXPLAIN` of a query run whole on the attached graph (it shows the hybrid plan,
not the single SQL statement that runs), refusing an offline ontology change
(`db apply-ontology`, `cypher --ontology`) that adds an attached name (the next
start reports the clash instead; online, `db.createLabel` and
`db.createRelationshipType` refuse attached names), and `db.schema()` /
`db.propertyKeys()` listing the virtual labels and properties (`db.labels()` and
`db.relationshipTypes()` do list them, see Guarantees). A bind join's buffered rows are
capped at 1/16 of the query memory, but its per-batch key map is not charged
to the query budget. A filter on the virtual side that is not sent to SQL runs
after each fragment row is converted, so in a paged RUN every row the fragment
returns keeps its identity entry, matched or not.
