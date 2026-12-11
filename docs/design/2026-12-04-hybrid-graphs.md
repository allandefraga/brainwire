# Hybrid graphs: stored and virtual labels in one graph

Status: **M1 implemented** (2026-12-04). **M2 in part** (2026-12-07): partial aggregation
and projection pushdown (rule 7), lazy paging of hybrid results (RESET and the client's
pace reach a running fragment), and `files` sources (Parquet and Delta) as attachments; writes
in statements that read virtual labels, `PROFILE`, size hints and the prefetch of the next
batch are not built (prefetch was measured, see the benchmark README). See
[hybrid graphs](../hybrid-graphs.md) for what shipped and its limits. M3 and M4 are proposed.
Builds on [virtual graphs](2026-12-02-virtual-graphs.md) (its section 7,
"Combining with stored graphs") and
[materialized virtual graphs](2026-12-03-materialized-virtual-graphs.md).
Every number is a target unless it is marked as measured.

## The problem

Brainwire graphs are one of two kinds today:

- **Stored**: RocksDB, transactional, written by Cypher, with an entity-id
  index, typed adjacency and node ACL records.
- **Virtual**: read-only; each Cypher query becomes one DuckDB SQL statement
  over DuckDB files, DuckLake or Parquet/Delta, with an optional sorted local
  cache, and `vgraph materialize` can copy it into a stored graph.

Applications want both in one graph. A typical shape: the stored graph holds
the entities the application curates and writes (customers, accounts, people
after entity resolution, decisions, tickets), and the lake holds the facts that
pile up elsewhere (orders, events, line items). The facts point at the entities
by key. The owner asks for:

1. several ontologies on one server;
2. one graph in which some labels are stored and others are virtual, with
   relationships between them;
3. one Cypher statement over all of it;
4. speed on hops, joins and aggregations;
5. the same ACL and snapshot guarantees as each kind has today.

Item 1 already exists: every named graph has its own catalog, and a virtual
graph is a named graph too. This document is about items 2 to 5.

### Constraints

- **ACL.** One `ReadVisibility` decides every node, stored or virtual. A
  relationship is visible only when both endpoints are. Counts and aggregates
  are computed after filtering. Restricted readers cannot write. Fail closed.
- **Snapshots.** A stored transaction reads one RocksDB snapshot and its own
  staged writes. A virtual transaction reads one source snapshot (DuckLake
  snapshot id, pinned Delta versions and Parquet file lists, a DuckDB file that
  is fixed until restart). Neither may weaken.
- **Durability.** An acknowledged stored commit is fsynced; nothing here adds a
  write path that could break that.
- **Compatibility.** A store written by v0.29 must open unchanged. A stored
  graph without attachments must behave and perform exactly as today.
- **No silent fallback.** A plan may be slower; it may never return different
  rows than the same data loaded into one stored graph.

## What exists in the code

| Piece | Where | What matters for hybrid graphs |
| --- | --- | --- |
| Parser | `crates/cypher/src/parser.rs` | `USE`, `EXPLAIN`, `PROFILE` and `CALL { … }` are refused. |
| Stored planner | `crates/cypher/src/exec/plan.rs` | `MatchPlan` of `Step`s: `Anchor` with an `Access` (entity id, index, scan) and `Expand`; WHERE conjuncts pushed to the earliest step binding their variables. |
| Stored executor | `crates/cypher/src/exec/run.rs`, `graph.rs` | Push-based, row at a time, `Val::Node(NodeId)`; node reads go to RocksDB through helpers in `exec/graph.rs`; `LIMIT` without `ORDER BY` stops scans early. |
| Virtual translator | `crates/virtual/src/translate.rs` | The whole query becomes one SQL statement; every value is a bind; the ACL is a `bw_visible` predicate on every vertex reference. |
| Virtual transaction | `crates/virtual/src/{graph.rs,duck.rs}` | `SourceTxn` pins the source snapshot at begin; returned nodes are rechecked in Rust; virtual node ids use partition 511, interned per RUN; element ids are `v:<Label>:<key>`. |
| Session routing | `crates/server/src/engine.rs` | At BEGIN the graph name selects `virtual_engine::serve` or the stored `QueryTransaction`; a transaction never spans both. |
| Entity lookup | `crates/store/src/graph.rs` | `find_typed_entity_id` is one point read on the primary-key column family. |

## How others do it

Only what changes this design:

| System | How a graph mixes sources | What we take |
| --- | --- | --- |
| [Neo4j composite databases](https://neo4j.com/docs/operations-manual/current/scalability/composite-databases/concepts/) | `USE` and `CALL { USE g … }` per constituent; the coordinator joins results by value; relationships cannot cross constituents (proxy nodes); [one constituent written per transaction](https://neo4j.com/docs/cypher-manual/25/subqueries/subqueries-in-transactions/). | Per-constituent snapshots are acceptable to users; cross-graph relationships are not offered, so a hybrid with real relationships is a step beyond it. |
| [PuppyGraph](https://docs.puppygraph.com/modeling/building-a-graph/) | One schema; each vertex or edge type maps to a table in any catalog; edges reference endpoint keys; its own engine joins. | Relationships across backings are just edge tables whose foreign key points at another backing's key. |
| [LadybugDB (Kuzu fork)](https://docs.ladybugdb.com/get-started/scan/) | Node and relationship tables declared `WITH (storage=…)` over DuckDB, Parquet or Arrow, queried by "any Cypher query that works on native node/rel tables". | The backing is a property of the label in one catalog, not a separate graph. Mixing native and external tables in one pattern is not documented there. |
| [Spanner Graph](https://docs.cloud.google.com/spanner/docs/reference/standard-sql/graph-sql-queries), Apache AGE | Graph and tables live in one database, so `GRAPH_TABLE` (or AGE's `cypher()`) joins graph results with SQL under one snapshot. | One snapshot is easy only inside one engine; across RocksDB and a lake we can promise a pinned pair, not one instant. |
| TigerGraph | Loading jobs copy external data in; no query-time federation. | The copy route is approach (c) below, already built here as `vgraph materialize`. |

Federated SQL engines have long used the **bind join** (send a batch of join
keys from one side as a parameter, get back only matching rows) and
**semi-join reduction**; the stored-to-virtual hop below is a bind join.

## Approaches

### (a) Composite graphs with per-query federation

A composite name lists constituent graphs. Queries use `USE` and `CALL { … }`
subqueries; a coordinator joins the subquery results by value.

```cypher
CALL { USE lake MATCH (o:Order) WHERE o.status = 'late'
       RETURN o.customer_id AS cid, count(o) AS late }
MATCH (c:Customer {entity_id: cid})
RETURN c.name, late
```

- Each constituent keeps its whole engine: indexes and variable-length
  patterns on the stored side, pushdown on the virtual side.
- No relationships between graphs: the application writes the join by key in
  every query. That is not what the owner asked for.
- Needs `USE`, `CALL {}` subqueries (correlated ones too), importing variables
  into a subquery, and a coordinator. A correlated subquery run per row costs
  one round trip per row; making it fast needs the same key batching as (b).

### (b) Virtual labels inside a stored graph

A stored graph *attaches* virtual labels. Its catalog says for each label and
relationship type which backing holds it. A relationship type may join a
stored label to a virtual one by key (a "link"). One planner builds one plan;
stored steps run on RocksDB, and each connected virtual part of a pattern is
pushed to DuckDB as one SQL fragment. Crossing between them is a batched key
exchange: stored keys go into SQL as rows of a temporary key table, or SQL
rows bring keys that probe the stored entity-id index.

- Relationships work in patterns: `(c:Customer)<-[:PLACED_BY]-(o:Order)`.
- One statement, no new syntax.
- Reuses both engines; the new parts are the batching step, the fragment
  translator entry point and the catalog of attachments.
- Speed depends on choosing the side to start from; without a cost model, a
  bad choice scans a whole table (visible in `EXPLAIN`).

### (c) Always materialize or cache

Copy the virtual labels into the stored graph (`vgraph materialize`) and add
the cross relationships as stored edges. Then the graph is simply stored.

- Fastest hops and the full Cypher subset; one RocksDB snapshot; one ACL path.
- It is a copy: first load of 8M rows took 102 s and a no-change run 4.2 s
  ([measured](../virtual-graphs.md#11-materialize-into-a-stored-graph)); it
  runs offline today, so the graph is as fresh as its last run; disk and
  compaction cost grow with the lake. It drops the main point of a virtual
  graph.

### Comparison

| | (a) Composite | (b) Hybrid catalog | (c) Materialize |
| --- | --- | --- | --- |
| Relationships between stored and virtual | No (join by value) | Yes | Yes |
| New Cypher | `USE`, `CALL {}` | None | None |
| Anchored hop across backings | Per-row subquery unless batched | One batched SQL per key batch | Local |
| Aggregation over lake facts | Pushed inside the subquery | Pushed per fragment (partial aggregates, M2) | Local over copied rows |
| Freshness | Live | Live (pinned per transaction) | Last materialize run |
| Snapshot | One per constituent | Stored snapshot plus one per source | One |
| ACL | Each engine | Each engine, one `ReadVisibility` | One |
| New code | Parser, subqueries, coordinator | Batching step, fragment translator, attach catalog | Edge links in materialize, scheduling |
| Lake down | Subquery fails | Queries touching virtual labels fail; stored-only work | Unaffected |

### Recommendation

**(b)**, in phases. It is the only option that gives relationships across
backings without new syntax, and its core (the bind join) is what (a) would
need anyway to be fast. (c) stays available per label: a label that needs
deep traversals or writes is materialized and then is simply a stored label of
the same graph. `USE` and `CALL {}` are not needed for hybrid graphs and stay
refused until a user needs queries across separate named graphs (M4).

## Recommended design

```mermaid
flowchart LR
  C[Bolt client] --> S["Session: graph = crm<br/>(stored, with attachments)"]
  S --> P[Parser + stored planner]
  P -->|"islands by backing"| PL[Hybrid plan]
  PL --> ST["Stored steps<br/>Anchor / Expand / filters"]
  PL --> R["Remote step<br/>bind join or virtual anchor"]
  ST --> RX[(RocksDB snapshot<br/>pinned at BEGIN)]
  R -->|"SQL fragment + key rows"| D["DuckDB source txn<br/>pinned at first use"]
  D --> L[(DuckDB · DuckLake · Parquet/Delta)]
  R -->|"FK keys"| PK["Primary-key probe<br/>+ stored ACL"]
  PK --> RX
  ST & R --> X["Local: WITH, aggregates,<br/>ORDER BY, LIMIT, functions"]
  X --> S
```

### Catalog and ontology model

A hybrid graph is a **stored graph plus an attachment definition**. Nothing
changes in the RocksDB store or its catalog. The definition is a file,
`data_dir/.hybrid/<graph>.json` (directory 0700, file 0600), written by a CLI
command and loaded at server start, like virtual definitions:

```json
{
  "version": "1",
  "attach": ["lake"],
  "links": [
    {"type": "PLACED_BY", "virtual": "lake", "table": "orders", "key": ["order_id"],
     "source": {"label": "Order", "columns": ["order_id"]},
     "target": {"label": "Customer", "columns": ["customer_id"]},
     "properties": {"placed_at": "placed_at"}}
  ]
}
```

```sh
brainwire hgraph attach crm --definition crm-hybrid.json   # server stopped, then restart
brainwire hgraph status crm --json
brainwire hgraph detach crm
```

- `attach` names existing virtual graphs. All their labels and relationship
  types join the hybrid graph with their mapping unchanged (table, key,
  properties, ACL columns). The virtual graph stays queryable by its own name,
  and one virtual graph attached to several stored graphs shares one DuckDB
  instance.
- A **link** is a relationship type whose rows are rows of a table in an
  attached virtual graph, exactly like a virtual edge table, except that one
  endpoint is a **stored** label. That endpoint's columns hold the stored
  node's `entity_id` (one string or integer column in M1; its text must equal
  the stored `entity_id`, as `entity_id()` in `crates/virtual/src/mapping.rs`
  renders it). A foreign key on a virtual node table is a link whose table is
  that node table, as virtual edges already allow.
- One label, one backing. `attach` refuses a label or type name present in both
  the stored catalog and an attached mapping, a link type that collides with
  either, and a link without exactly one stored endpoint (virtual-to-virtual is
  an ordinary virtual edge). An online catalog change that would add a stored
  label with an attached name is refused.
- Links stay read-only facts of the lake. There is no stored relationship
  whose endpoint is virtual.
- A virtual graph used for links should set `"cache": true`. Its cache then
  also copies each link table, sorted by the stored-key columns and by the
  virtual endpoint, so a hop from a few stored keys reads a few row groups
  instead of whole tables (see the spike).
- Grants: a reader needs read access to the stored graph name for BEGIN, and to
  each attached virtual graph name the first time a query touches it
  (`Forbidden` otherwise). The attachment never widens access.
- Discovery: `db.labels()`, `db.relationshipTypes()` and `db.schema()` list the
  union. `db.schema()` adds a `backing` key (`stored` or the virtual graph
  name) to each node and relationship map; extra map keys are additive.

Why a file and not the RocksDB catalog: no store format change, and a v0.29
binary opens the store unchanged. The cost is that a checkpoint does not carry
the attachment; `hgraph status` prints it so operators can keep it with their
backup. A v0.29 binary ignores `.hybrid/`, so after a downgrade queries that
name virtual labels match nothing (an unknown label matches nothing in a
stored graph): detach before downgrading.

### Identity and values

- Element ids are unchanged on both sides: stored ids as today, virtual nodes
  `v:<Label>:<entity_id>`, link relationships `v:<TYPE>:<edge key>`. A node read
  through the hybrid graph has the element id it has in its virtual graph.
- Inside the executor a virtual node is `Val::Node(NodeId)` with partition 511
  (the partition virtual graphs use), the attached label's index as type, and a
  per-RUN interned sequence, as `Interner` does today. Its key, the properties
  the query needs and its ACL columns sit in a per-RUN arena charged to the
  query budget (64 bytes plus key and values per entry, as today).
- Node helpers in `crates/cypher/src/exec/graph.rs` (`node_out`,
  `node_property_value`, `label_of`, `visible`) dispatch on the partition.
  A partition-511 id must never reach a store call: a debug assertion in the
  store wrappers and a test that runs every node function on a virtual id.
- The planner computes which properties each virtual variable needs: all
  mapped properties when the node is returned whole or used in `keys()` or
  `properties()`, otherwise only the referenced ones.

### Planner rules

Per `MATCH` clause:

1. **Classify.** Each node variable gets its backing from its label; an
   unlabeled node takes the backing that the typed relationships around it
   imply. A relationship variable is stored, virtual or link by type. In M1 a
   node or relationship whose backing stays ambiguous (unlabeled and untyped
   across backings) is refused with
   `unsupported on a hybrid graph: pattern across backings without a label or type`.
2. **Islands.** Split the pattern into maximal connected parts by backing. A
   link belongs to the virtual island of its table; its stored endpoint is that
   island's **boundary variable**. Every virtual island reads one source and
   becomes one SQL fragment.
3. **Filters.** A WHERE conjunct whose variables all live in one virtual island
   is pushed into its fragment only if it is in the **pushable set**:
   comparisons of a property with a literal or parameter, `AND`/`OR`/`NOT`,
   `IS [NOT] NULL`, `STARTS WITH`/`ENDS WITH`/`CONTAINS`, `IN` over a literal or
   parameter list, label and type tests. Arithmetic and functions run locally
   after the fragment, because DuckDB differs from Cypher on integer division,
   division by zero and `toInteger` of a string
   ([virtual limits](../virtual-graphs.md#12-limits)). Stored-only conjuncts
   keep today's placement; mixed conjuncts run after the step that binds the
   last of their variables.
4. **Start side**, first rule that applies:
   1. a stored island with an anchor of score 4 or better (`EntityEq`,
      `EntityIn`, `IndexEq`, `IndexIn`, `NodeId`) starts; the next virtual
      island is a **bind join** on its boundary key;
   2. a virtual island with a key equality, or with any pushed filter while no
      stored island has an anchor, starts as a **virtual anchor**; its rows
      bring the boundary key, which **probes** the stored primary-key index;
   3. otherwise the smaller side starts: stored label size from RocksDB key
      estimates (as `db overview --estimated`), virtual table size from source
      metadata (DuckDB table statistics, Parquet footers, DuckLake table
      stats), both cached per snapshot.
5. **Whole query on one source.** A query that touches only labels of one
   attached virtual graph is handed to that virtual graph's translator as a
   whole and runs exactly as on the virtual graph today (one statement,
   aggregates and `LIMIT` inside SQL).
6. **LIMIT and ORDER BY.** `LIMIT` without `ORDER BY` stops the pipeline early
   (today's `Flow::Stop`); a bind join then requests no further batch and
   interrupts the one in flight. `LIMIT`, `SKIP` and `ORDER BY` go into SQL
   only when a virtual anchor is the last step of the query and nothing after
   it can drop or repeat rows. Otherwise top-k runs locally (the existing
   accumulator trims to `SKIP + LIMIT`).
7. **Aggregation** (M2). When every aggregate reads only variables of one
   virtual island and the grouping keys are its boundary variable (or stored
   variables reachable from it), the fragment returns partial aggregates
   grouped by the boundary key, and the local step combines them: `count` and
   `sum` add, `min`/`max` compare, `avg` is a sum and a count. `collect`,
   `DISTINCT` aggregates and percentiles stay local over rows.
8. **Unanchored joins.** When rule 4.3 starts from a stored label scan, the
   bind join receives every visible key, so its large batches are in effect
   the stored key set shipped once into `bw_keys`, and DuckDB joins (and, with
   rule 7, aggregates) in one statement per 65,536 keys instead of RocksDB
   being probed once per lake row.

Cost hints beyond these rules wait for the cost optimizer (roadmap #7). The
plan, the side chosen and the reason are always in `EXPLAIN`.

### Execution

```mermaid
sequenceDiagram
  participant E as Stored executor
  participant R as Remote step (bind join)
  participant D as DuckDB source txn
  participant K as RocksDB
  E->>K: anchor Customer by index, check ACL
  K-->>E: visible customer rows
  E->>R: rows (buffered up to the batch size)
  R->>D: append distinct customer keys to bw_keys, run fragment
  Note over D: SELECT key, order cols FROM bw_keys k<br/>JOIN orders ON customer_id = k.key<br/>WHERE pushed filters AND bw_visible(...)
  D-->>R: matching rows, streamed
  R->>R: recheck ACL in Rust, join to buffered rows by key
  R->>E: combined rows (WITH, aggregates, RETURN)
```

**Bind join** (stored side bound, virtual island next):

- Buffers input rows until a batch is full or input ends. The first batch is
  at most 64 distinct keys, so a `LIMIT 10` does not pay for a large batch;
  later batches take up to 65,536 distinct keys, and the buffered rows never
  exceed 1/16 of the per-query memory limit. Each batch costs at least one scan
  of every unsorted table in the fragment (spike below), so batches grow fast
  instead of staying small. The sizes are tuning knobs, not a format.
- Sends the keys **as rows, never as one bound list**: up to 64 keys as an `IN`
  list of binds (the translator's existing `IN` path), more as rows appended
  with DuckDB's appender to a per-transaction temporary table `bw_keys`
  (emptied per batch; an Arrow scan is the alternative if a read-only source
  refuses temporary tables), joined to the link table. The table is created
  with the transaction's temporary macro, before its `BEGIN TRANSACTION`, so
  `SourceTxn::restart` keeps it. Binding a list of 10,000 strings took 4.5 to
  8.4 seconds in DuckDB 2.0.1, against 92 ms through Arrow into a temporary
  table (spike). Keys are converted to the column's type; a stored key that
  does not parse as that type matches nothing.
- Streams the fragment's rows (DuckDB streaming, as today), rechecks every
  virtual node in Rust (`AclRecheck` aborts, as today), joins each row to its
  buffered input rows through a hash map, and emits. `OPTIONAL MATCH` emits
  buffered rows without a match once with nulls.
- Needs one executor change: the push-based executor calls a `MATCH` once per
  input row, so a step that buffers across rows needs an end-of-input flush
  from the segment runner (`run_part`), and must drop its buffer on
  `Flow::Stop`.

**Virtual anchor and probe** (virtual island first):

- Runs the island's fragment with its pushed filters; each row carries the
  boundary key text. The next stored step is an anchor with `Access::EntityEq`
  on that value: one `find_typed_entity_id` point read and the stored ACL
  check per row. Missing or invisible stored nodes drop the row (a dangling
  link is never an error). Batched point reads (`multi_get`, see the
  [batched read spike](2026-10-07-batched-node-read-spike.md)) are an
  independent optimization.

**Threads, deadlines, cancellation.** A fragment runs on the query worker
thread. The transaction keeps a watchdog that holds the interrupt handle of
every source it pinned and interrupts DuckDB when the query or transaction
deadline passes or the session sends RESET, as `virtual_engine::watched`
does for virtual graphs today. After an interrupt the source transaction is
restarted on the same snapshot (`SourceTxn::restart`).

**Memory.** Buffered rows, the batch's keys, the per-batch hash map and every
converted fragment row are charged to the query budget. DuckDB keeps its own
per-source limit and spill directory (`virtual_duckdb_memory_mib`,
`virtual_duckdb_spill_mib`), as for virtual graphs.

**Results.** M1 materializes each RUN's result within the query budget, as V1
virtual graphs did; lazy paging of hybrid results comes in M2.

### Snapshot semantics

A hybrid transaction reads a **snapshot vector**:

- the RocksDB snapshot taken at BEGIN, plus the transaction's staged writes
  (unchanged);
- for each attached source, one `SourceTxn` pinned the **first time** a query
  of the transaction touches it (DuckLake snapshot id, Delta versions and
  Parquet file lists, the DuckDB file fixed until restart), together with the
  local cache generation built from exactly that snapshot when one is ready.

Both are held until COMMIT or ROLLBACK, so every RUN of the transaction reads
the same data on both sides, and each side is internally consistent. There is
no single instant across RocksDB and the lake, because no writer updates both
atomically. A link row whose stored endpoint does not exist in the RocksDB
snapshot matches nothing.

Pinning a source at first use, not at BEGIN, keeps stored-only transactions
independent of the lake: they never list Parquet files, never open the
DuckLake catalog and never fail because the lake is down. `EXPLAIN` reports
the stored commit sequence and each pinned source snapshot.

### ACL

- One `ReadVisibility` per transaction (static policy or delegated
  `brainwire_visibility`) for both sides.
- Stored nodes go through today's `visible()` before they are bound, so only
  keys of visible stored nodes are ever placed into a fragment.
- Virtual nodes are filtered inside the fragment by `bw_visible` on every
  vertex reference (the SQL list predicate, or the Rust scalar function for
  document grants), and every virtual node the hybrid plan binds, not only the
  returned ones, is rechecked in Rust.
- A link is visible only when both endpoints are: the stored endpoint is checked
  when it is bound or probed, the virtual one in SQL.
- Aggregates are computed after filtering. A partial aggregate (M2) covers
  only visible virtual rows, and its group is dropped when the stored endpoint
  is invisible.
- Ungoverned attached graphs stay invisible to restricted readers. Restricted
  readers cannot write.
- `EXPLAIN` shows the key table or bind placeholders, never key values.

### Writes

- Virtual labels and link types are read-only. `CREATE`, `MERGE`, `SET`,
  `REMOVE` and `DELETE` on a virtual node or a link fail with
  `Neo.ClientError.Statement.NotSupported`, message
  `label <L> is virtual (graph <g>); write to its source table`. `MERGE` of a
  pattern that contains a link fails the same way, since it might create one.
  `db.setNodeAcl` on a virtual node fails: its ACL lives in the lake columns.
- Stored labels are written as today in the same transaction.
- In M1 a statement that reads a virtual label cannot write; M2 allows it
  (for example, set a flag on customers that have late orders). The lake side
  is read at its pinned snapshot and takes no part in commit conflict checks,
  so a write decided from lake rows is not serializable against lake changes.
- `DETACH DELETE` of a stored node deletes its stored relationships; link rows
  that reference it remain in the lake and stop matching. `DELETE` without
  `DETACH` checks stored relationships only, so links never block a delete.

### Failure modes

| Failure | Behavior |
| --- | --- |
| Source cannot be pinned (DuckLake catalog unreachable, Delta log missing) | The query that touches it fails with `Neo.TransientError.General.DatabaseUnavailable`, naming the virtual graph. The transaction can still run stored-only queries. |
| Table or column gone from the source | Today's diagnosis: names graph, table and column. |
| Source slow | The query and transaction deadlines interrupt DuckDB; the usual timeout codes. |
| DuckDB out of memory | Today's `MemoryPressure` error naming `server.virtual_duckdb_memory_mib`. |
| Dangling link (stored key absent) | Row dropped; counted in `PROFILE` (M2). |
| ACL recheck disagreement | `AclRecheck` aborts the query, as today. |
| Attached virtual graph failed to load at start | The hybrid graph loads without it; queries naming its labels fail with `DatabaseUnavailable`, not with empty results. |
| Unsupported construct | `NotSupported`, `unsupported on a hybrid graph: <construct>`. |

There is no partial answer: an `OPTIONAL MATCH` over an unavailable source
fails rather than returning nulls.

### EXPLAIN

`EXPLAIN <query>` on a hybrid graph returns one row per operator, with the
columns `id`, `parent`, `operator`, `tier`, `detail`, `source`, `snapshot`,
`sql`:

| id | parent | operator | tier | detail | source | snapshot | sql |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | | `Anchor` | stored | `c:Customer IndexEq(segment)` | | 4812 | |
| 2 | 1 | `BindJoin` | pushdown | `c <-PLACED_BY- o:Order, keys 64 then 65536` | lake (ducklake) | 77 | `SELECT … FROM bw_keys AS k JOIN …` |
| 3 | 2 | `Aggregate` | local | `count(o) BY c` | | | |

`snapshot` is the stored commit sequence for stored steps and the pinned source
snapshot for fragments (null for a DuckDB file). A query that does not touch a
virtual label still gets a stored-only plan. `PROFILE` (M2) adds rows, batches,
keys sent, fragment time, probes and dropped dangling links.

### Cypher needed

No new syntax. `USE` and `CALL {}` subqueries are not needed: the hybrid graph
is one named graph and labels resolve through its catalog.

Because virtual nodes arrive as values in the stored executor, everything the
stored executor evaluates locally works on them: `UNWIND`, list functions,
`round`, `substring`, `CASE`, map projections. Only what is pushed must be
translatable, and pushing is an optimization, never a requirement. Refused in
M1, with `unsupported on a hybrid graph: <construct>`:

- variable-length relationships and `shortestPath` through a virtual island or
  a link (stored islands keep them);
- `EXISTS` and pattern predicates with a virtual part;
- unlabeled nodes or untyped relationships whose backing is ambiguous;
- writes in a statement that reads a virtual label;
- procedures over virtual labels other than discovery (algorithms, full-text).

### Where it plugs in

| Crate | Change |
| --- | --- |
| `brainwire-cypher` | A narrow interface for attached labels, because the cypher crate cannot depend on `brainwire-virtual`: label lookup, fragment preparation for an island, and batch execution with an optional key list. Island partition and `StepKind::Remote` in `plan.rs`; batching with end-of-input flush in `run.rs`; partition dispatch in `graph.rs`; `EXPLAIN` for stored and hybrid plans. |
| `brainwire-virtual` | `translate_island`: one fragment for an island with a key-set input (`IN` binds or the `bw_keys` table) and boundary output columns, reusing `match_clause` and the expression translator, with the pushable set. The interface above, implemented over `SourceTxn`. The local cache also copies each link table, sorted by its stored-key columns and by its virtual endpoint, when an attachment registers it. |
| `brainwire-server` | Load `.hybrid/*.json` and resolve attached `VirtualGraph`s (shared instances); BEGIN on a stored graph with attachments wires them into `QueryTransaction` with lazy pinning and the interrupt watchdog; `hgraph` CLI. |

## Spike: the cost of a key batch (measured, throwaway)

Question: what does the virtual side of one stored-to-virtual hop cost as a
function of the number of stored keys in a batch, and how should keys reach
DuckDB? Python with DuckDB 2.0.1 (the version Brainwire bundles), 2 threads,
1 GiB, on a 1,000,000-row edge table joined to a 1,000,000-row node table
(UUID keys, one row per key), read in place from DuckDB files. "Sorted copy"
is the layout of the [local cache](../virtual-graphs.md#13-local-cache): the
edge table sorted by its source key and the node table by its key, in
4,096-row groups (built in 5.0 s). Keys were random. The query counts the
matched node rows and reads one property. The machine was shared with other
builds (load average 30 to 85 on 10 cores), so absolute times are inflated
and noisy; only ratios of 5x or more are used below. Scripts are not
committed.

Per-batch time, milliseconds (median of 5 after a warm-up). The full join of
both tables with no key filter took 188 ms on the files and 160 ms on the
sorted copy.

| Keys | List param, files | List param, sorted copy | `IN` binds, files | `IN` binds, sorted copy |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 109.5 | 2.0 | 63.1 | 1.0 |
| 10 | 113.5 | 6.2 | 160.1 | 20.3 |
| 100 | 191.9 | 97.5 | 134.8 | 59.7 |
| 1,000 | 337.1 | 162.6 | 191.1 | 145.9 |
| 10,000 | 2,747 | 2,619 | | |
| 100,000 | 37,052 | 41,414 | | |

The list parameter is the cliff, not the join. In a fresh process, 10,000 keys
took 4.5 to 7.3 s in every shape that binds one list (`unnest` in a CTE,
`IN (SELECT unnest(?))`, keys first then nodes) and 0.20 to 0.24 s when the
same keys were already in a temporary table (two rounds each). Binding the
list alone (`SELECT len(?)`) took 0.37 s for 1,000 strings and 5.5 to 8.4 s for
10,000; loading the same keys into a temporary table through Arrow took 9 ms
and 92 ms. With 10,000 keys in a temporary table, the edge join alone took
30 ms and the scan of the node table 0.42 of the query's 0.43 s.

What the design takes from it:

1. **Keys go in as rows.** Up to 64 as `IN` binds, more through the appender
   into a temporary table. Never one bound list. This must be measured again
   in Rust in M1 (the Rust binding may convert lists differently), but the
   design does not depend on it being fast.
2. **On unsorted files, a batch of any size costs about one scan of each
   table** (1 key: 63 to 132 ms across shapes and runs, against 188 ms for the
   full join). Small batches pay only on a sorted copy (1 key: 1 to 18 ms).
   Hence a virtual graph used for links should set `"cache": true` (or keep its
   link tables sorted by the stored key), and the bind join grows its batches
   fast.
3. **Pruning fades with random keys.** 100 keys touch most row groups (60 to
   183 ms on the sorted copy); from about 1,000 keys a batch costs about a full
   join. Large key sets therefore go in one batch (rule 8), not many.
4. **The virtual node table dominates** a keyed hop (0.42 of 0.43 s): its key
   scan cannot be avoided without the cache, because the node's existence and
   ACL live in that table.

## Phases

### M1: one crossing, read-only statements over virtual labels

Scope: one attached virtual graph (DuckDB file, directory or DuckLake); links
from a lake table to a stored label by one key column; bind join (stored
first, with its large batches standing in for rule 8) and virtual anchor with
primary-key probe (virtual first), with rules 1 to 6; inner and
`OPTIONAL MATCH`; aggregation, ordering and
`LIMIT` local; `EXPLAIN`; results materialized per RUN; `hgraph attach`,
`status`, `detach`.

Test oracle: the hybrid fixture's rows loaded into one stored graph through the
Python client (as `crates/server/tests/virtual_differential.py` already loads
its oracle), then every query of a hybrid corpus compared row for row on both,
for an unrestricted, a restricted and a deny-all reader. Engine tests:
snapshot (a lake commit and a stored commit after BEGIN are both invisible to
later RUNs of the transaction), ACL matrix (an invisible stored endpoint hides
the link, so does an invisible virtual endpoint, counts match), lake down
(stored-only queries succeed, virtual ones fail with the stable code), deadline
and RESET interrupt a running fragment, a partition-511 id never reaches the
store, a stored graph without attachments is unchanged (its existing tests).

Performance goals, on the 1M-row benchmark tables (4 labels and 4 relationship
types of 1,000,000 rows, UUID keys, ACL lists): one label (A) materialized as
stored, the others virtual, and one of A's relationship types turned into a
link L to a virtual label B. Interleaved A/B runs, at least 3 rounds, medians,
against the same query on the all-virtual graph and on the all-stored copy:

| Goal | Query (stored label A, virtual label B, link L from A to B) | Target |
| --- | --- | --- |
| G1 | `MATCH (a:A {entity_id:$k})-[:L]->(b:B) RETURN b`, cache on | p50 ≤ 20 ms and ≤ 1.2x the all-virtual graph with its cache |
| G2 | the same, cache off | ≤ 1.2x the all-virtual graph without cache |
| G3 | `MATCH (a:A) WHERE a.entity_id IN $ids MATCH (a)-[:L]->(b:B) RETURN count(b)`, 10,000 ids | ≤ 2x `MATCH (a:A)-[:L]->(b:B) RETURN count(b)` on the all-virtual graph (no list cliff) |
| G4 | `MATCH (b:B)<-[:L]-(a:A) WHERE b.p = $v RETURN a.entity_id LIMIT 100` | ≤ 1.2x the all-virtual graph |
| G5 | G1 to G4 for a restricted reader | ≤ 1.25x the unrestricted time |
| G6 | the existing stored-graph benchmark queries on the hybrid graph | within 3% of the same graph without attachments, and no source pinned |

The all-stored copy is measured beside them as the ceiling, without a target.
The script that runs G1 to G6 interleaved is an M1 deliverable.

### M2: speed and writes

Partial aggregation pushdown (rule 7); lazy paging of hybrid results; prefetch
of the next batch while the current one is joined; writes in statements that
read virtual labels; `PROFILE`; label and table size hints in `EXPLAIN`.

### M3: wider graphs

Several attached virtual graphs and virtual-to-virtual links across sources
(the same bind join between two fragments); links declared on a stored property
(a stored node's `crm_id` pointing at a virtual key); unlabeled and untyped
patterns across backings as a union of plans; variable-length patterns in
stored islands that end at a link.

### M4: only on demand

`USE` and `CALL {}` for queries across separate named graphs, built on the
same bind join; the virtual topology index of the
[virtual-graph design](2026-12-02-virtual-graphs.md#3-topology-index--the-fast-path)
inside virtual islands; `vgraph materialize` learning links, so a label can
move from virtual to stored without changing queries.

## Risks

- **Executor change.** Batching inside a row-at-a-time push executor touches
  early stop, budgets and flush order. The differential oracle and `LIMIT`
  tests guard it; the step is inert on graphs without attachments.
- **Pushed and local evaluation disagree.** Only the pushable set goes to SQL;
  the corpus includes every pushable operator with nulls, types and empty
  lists.
- **Wrong start side.** Rules instead of costs can pick a whole-table scan.
  `EXPLAIN` shows the choice; a per-graph refusal of unanchored fragments above
  a row estimate (the virtual design's cost guard) can follow in M2.
- **Hub keys.** One stored key matching millions of lake rows makes a large
  batch result; it streams and is bounded by the query budget and `LIMIT`.
- **Two engines in one process.** DuckDB's memory is per source and outside the
  `[memory]` budget, as for virtual graphs today.
- **Snapshot expectations.** Users may expect one instant across RocksDB and
  the lake. The guide must say "a pinned pair", and `EXPLAIN` shows both.
- **Downgrade.** v0.29 ignores `.hybrid/`; virtual labels then match nothing.
  Documented: detach before downgrading.

## Non-goals

One label split across backings (part stored, part lake); atomic transactions
across RocksDB and the lake; writes to the lake; entity resolution at query
time; hybrid graphs on cluster or replica nodes (virtual graphs are standalone
only).

## Open questions

1. Pin sources at first use (recommended) or at BEGIN?
2. Should `DELETE` refuse a stored node that live link rows still reference?
   Recommended no: it needs a lake query inside a write.
3. Keep attachments in a file (recommended) or in the stored catalog, so
   checkpoints carry them at the cost of a format change?
