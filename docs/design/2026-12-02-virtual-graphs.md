# Virtual graphs over lakehouse and warehouse tables

Status: **approved**, 2026-12-02; V1 and V1.1 implemented, in the 0.26.0 betas (guide: [virtual-graphs](../virtual-graphs.md)). V0 and V1 start now, before the v1 production
qualification gate (owner decision, 2026-12-02). Roadmap item [#45](../../ROADMAP-v2.md#4-lakehouse-ingestion-and-virtual-graphs).
Only V1 is implemented (see the notes at the end). Every number below is a target, not a measurement.

## Why

Applications already keep their facts in DuckDB, DuckLake, Delta, Iceberg and
cloud warehouses. Copying those facts into a graph costs a pipeline, a second
copy, staleness and a second place to get permissions right. Graph-over-tables
products exist because of that cost. They translate graph queries into SQL and
run them in the source. Multi-hop traversal over joins is where they are weak:
one shipping product documents seconds-to-minutes latency, read-only access and
no `OPTIONAL MATCH`, `EXISTS` or shortest paths.

Brainwire's bet: **topology is small, properties are large.** Keep a compressed,
snapshot-pinned topology index local and hot. Leave properties where they are
and fetch only what a query returns. Push down what is relational. Traversal,
paths, cyclic patterns and governed reads then run at local-graph speed while
the data stays in place.

## Goals, non-goals and anti-goals

**Goals**

1. Read-only Cypher over Bolt against a named *virtual graph* mapped onto
   DuckDB, DuckLake, Delta (Databricks), Redshift, and Iceberg/Parquet.
2. The same ACL semantics as stored graphs, failing closed.
3. Snapshot-consistent reads with a declared freshness mode.
4. The best measured latency for multi-hop and governed reads among
   graph-over-table engines, under the roadmap's measurement policy.
5. `EXPLAIN` shows which tier runs each part and the SQL sent to each source.
   Unsupported syntax returns a stable error naming the construct.

**Non-goals (first releases):** writes to sources; entity resolution across
sources at query time (keep resolved entities in a stored graph, see
[combining](#7-combining-with-stored-graphs)); vector and full-text search;
execution distributed across several Brainwire servers.

**Anti-goals:** a fallback that silently changes results; remote calls per row
in the hot path; credentials in mappings, logs or `EXPLAIN`; a second ACL
semantics; a language model in the query path.

## Prior art

| System | Approach | What we take | What we avoid |
|---|---|---|---|
| [Neo4j Virtual Graph](https://neo4j.com/blog/news/neo4j-virtual-graph-is-now-generally-available/) (GA Nov 2026) | Deterministic Cypher→SQL in the warehouse; mapping validated against PK/FK; `EXPLAIN` shows SQL; source-role permissions | Mapping as a first-class object, SQL in `EXPLAIN`, explicit unsupported errors, staged rollout | Every hop as a warehouse join |
| [Neo4j composite databases](https://neo4j.com/docs/operations-manual/current/scalability/composite-databases/concepts/) | One query across graphs; no cross-graph relationships (proxy nodes) | Key-based links between stored and virtual graphs | — |
| [PuppyGraph](https://www.puppygraph.com/how-it-works) | JSON schema over tables; separate distributed compute; optional per-type cache | Per-type caching | A separate memory-hungry cluster |
| FalkorDB | Sparse adjacency matrices (GraphBLAS) | Bitmap frontiers for traversal | Whole graph resident in RAM |
| SQL/PGQ: [Spanner Graph](https://docs.cloud.google.com/spanner/docs/reference/standard-sql/graph-schema-statements), Oracle, DuckPGQ | `CREATE PROPERTY GRAPH` over existing tables | A standard mapping surface | — |
| Kùzu ([CIDR 2023](https://www.cidrdb.org/cidr2023/papers/p48-jin.pdf)), now the LadybugDB fork | Factorized processing, worst-case-optimal joins | Roadmap #9 and #11 operators | — |
| Research | [Predicate transfer](https://vldb.org/cidrdb/2024/predicate-transfer-efficient-pre-filtering-on-multi-join-queries.html) (CIDR 2024), direction-optimizing BFS (SC 2012), learned indexes (SIGMOD 2018, PGM VLDB 2020), Bao (SIGMOD 2021) | Predicate bitmaps, frontier switching, key dictionaries, a later learned-plan track | — |

## Architecture

```mermaid
flowchart LR
  C[Bolt client] --> S[Session: graph = virtual]
  S --> P[Cypher parser and MatchPlan<br/>existing]
  P --> V[Virtual planner<br/>tier choice by cost]
  V --> T[Topology tier<br/>local, vectorized]
  V --> D[Pushdown tier<br/>one SQL per source]
  T --> F[Late fetch<br/>batched properties]
  T --> X[(Topology index<br/>per snapshot)]
  D --> SRC
  F --> SRC
  B[Index builder<br/>snapshots and CDC] --> X
  SRC[(DuckDB · DuckLake · Delta<br/>Redshift · Iceberg/Parquet)] --> B
```

A virtual graph is a named graph like any other: a session selects it, and
Bolt, authentication, budgets and result streaming are shared. It is
read-only; writes are refused with a stable error.

### 1. Mapping

The canonical surface is the SQL/PGQ subset of `CREATE PROPERTY GRAPH`, so a
mapping written for another SQL/PGQ engine needs little change:

```sql
CREATE PROPERTY GRAPH sales
  VERTEX TABLES (
    customers KEY (customer_id) LABEL Customer PROPERTIES (name, segment),
    products  KEY (sku)         LABEL Product  PROPERTIES (name, category)
  )
  EDGE TABLES (
    order_lines KEY (line_id)
      SOURCE KEY (customer_id) REFERENCES customers (customer_id)
      DESTINATION KEY (sku)    REFERENCES products (sku)
      LABEL BOUGHT PROPERTIES (quantity, ordered_at)
  );
```

Brainwire-specific settings live in a companion JSON document so the DDL stays
standard: source connection (by secret reference), ACL columns per table,
freshness mode and index options. The existing ontology JSON
(`GraphMapping`) plus the source block already used by the
[DuckLake sync](../parallel-ingestion.md) is accepted too. Both compile to one
internal model.

At creation and on every index build, Brainwire checks that keys exist and are
unique, that edge endpoints resolve, that column types map to Brainwire scalar
types and that a governed graph has its ACL columns. A duplicate key fails the
build; it never picks a row. Composite keys are allowed. A helper can propose
a mapping from declared PK/FK constraints; nothing generates mappings at query
time.

**Data model (design calls).**

- *Edges are rows.* Each edge-table row is one relationship, identified by the
  edge table's key, so repeated pairs are distinct edges (SQL/PGQ semantics).
  The oracle loads them as keyed relationships (`merge_key_fields`), which the
  DuckLake sync must learn in V1.
- *Node identity.* `entity_id` is the canonical string of the key, with tuple
  keys encoded. Key columns are also ordinary properties with their source
  types, so `{entity_id: …}` and `{customer_id: …}` both anchor a lookup.
- *Types.* Brainwire scalar types only. Dates and timestamps become ISO-8601
  strings and decimals are accepted only when exact, as in the sync. Other
  types fail mapping validation. Native temporal types wait for #46.
- *Labels.* Through V2, one label per vertex table and one table per label.
  Labels spanning tables and tables carrying several labels come later.

### 2. Sources

One Rust trait, with capabilities declared per source:
`snapshot()`, `scan(columns, predicate, snapshot) → Arrow stream`,
`lookup(keys or row positions, columns, snapshot)`, `pushdown(plan)`,
`changes(from, to)` and `stats()`.

| Source | Snapshot | Bulk path (index builds) | Pushdown path | Changes | ACL lists |
|---|---|---|---|---|---|
| DuckDB file | Read transaction | In-process scan | In-process SQL | None: rebuild | Native lists |
| DuckLake | `AT (VERSION => n)` | In-process scan (v1); data files read directly later | In-process SQL | `table_changes` | Native lists |
| Delta (Databricks) | Table version | Delta files read directly with Unity Catalog credential vending: no warehouse compute | SQL warehouse, Arrow results | Change Data Feed | `arrays_overlap` |
| Redshift | None: statement only | `UNLOAD … FORMAT PARQUET` to object storage | Data API or the ADBC Redshift driver | None: watermark or rebuild | `SUPER` or an exploded ACL table |
| Iceberg / Parquet | Snapshot id | Direct read | Local (DataFusion) | Incremental scan | Native lists |

**Execution substrate (decision).** Use [Apache DataFusion](https://datafusion.apache.org)
for local relational work over Arrow (late-fetch joins, projections and
aggregates), Parquet/Delta/Iceberg readers, and SQL generation through its
[unparser](https://docs.rs/datafusion/latest/datafusion/sql/unparser/dialect/index.html)
(DuckDB and Postgres dialects built in; Spark SQL and Redshift via
`CustomDialectBuilder`). Use the `duckdb` crate only for DuckDB and DuckLake.
Everything sits in a feature-gated `brainwire-virtual` crate; the default
build is unchanged. *Rejected:* a hand-written SQL emitter, which means less
dependency weight but more code and no vectorized local operators.
`datafusion-federation` is alpha and has no Databricks or Redshift provider,
so v1 does not depend on it.

**Sources per graph (design call).** Through V2, a virtual graph reads one
source; a DuckDB session that attaches several catalogs counts as one. From V3
a graph may span sources: the topology index unifies them at build time,
pushdown runs per source and joins locally under the cost guard, and the
graph's consistency is that of its weakest source.

### 3. Topology index — the fast path

```mermaid
flowchart TB
  subgraph TIX["Topology index · one version per snapshot vector"]
    K["Key dictionaries<br/>key ↔ dense id per label"]
    A["Adjacency per edge type<br/>CSR out + CSC in, sorted, compressed"]
    E["Edge slots → edge row<br/>(edge properties, multi-edges)"]
    L["ACL set id per node<br/>interned allow/deny/connector sets"]
    Z["Statistics<br/>counts, degrees, heavy hitters"]
  end
  K --> A --> E
  L --> A
```

- **Identity.** Each label maps its keys to dense ids `0..n`: a sorted array
  with a learned position model for integer keys, an FST for strings and
  tuples, plus the reverse map. A virtual node uses the existing `NodeId`
  layout, `partition(10) · type(12) · seq(42)`, with a reserved partition, the
  label as type and the dense id as sequence, so `Val::Node`, paths and Bolt
  encoding stay as they are. Dense ids are valid for one index version only.
  Clients see a stable element id built from label and key, which the
  dictionary resolves.
- **Adjacency.** For each edge type, CSR (outgoing) and CSC (incoming) over
  dense ids. Neighbor lists are sorted, enabling leapfrog intersection, and
  compressed (Elias–Fano for long lists, bit-packed deltas for short). A
  parallel array maps each slot to its edge row for edge properties and keyed
  multi-edges. Where the source exposes row positions (Parquet, DuckLake,
  Delta), dense ids also map to file and row so properties can be read without
  SQL.
- **ACL.** Distinct `(allow, deny, connector_ids, sources, source_table,
  document marker)` tuples are interned, matching every input of
  `ReadVisibility::is_visible`, and each node stores a set id. Per query, the principal resolves to the
  visible set ids, and from there to a Roaring bitmap of visible dense ids per
  label. The bitmap is cached per principal fingerprint and charged to the
  budget. The existing `NodeAcl` rules decide visibility, so semantics match
  stored graphs. An edge is visible only when both endpoints are, so a traversal
  step is `frontier ∧ visible`. This is roadmap #12 for virtual graphs.
- **Statistics.** Exact label counts, degree histograms and heavy hitters come
  for free, and feed the cost model (#7).
- **Files.** Immutable memory-mapped segments plus a manifest (snapshot vector,
  mapping hash, checksums). A build publishes by atomic manifest swap; a crash
  leaves the previous version. Optional later export: Apache GraphAr chunks to
  object storage, for fast warm-up of new servers (#26). GraphAr is incubating
  and its Rust writer is unofficial, so this is not v1.
- **Build.** Read only key, foreign-key and ACL columns, which is columnar and
  cheap. Then parallel radix sort, write segments, and account memory to the
  budget. Large warehouses are read through their bulk path, never through a
  warehouse join.
- **Incremental maintenance.** Change feeds produce delta segments:
  adjacency inserts, a tombstone bitmap and dictionary appends. Readers merge
  base and delta, and background compaction folds them. Sources without a
  change feed rebuild per snapshot.
- **Size.** The target is at most 4 bytes per edge per direction. Web graphs
  compress to about 3 bits per link with WebGraph; social graphs compress
  worse. At that target, one billion edges need at most about 8 GB for both
  directions. This is what makes billions of elements per server plausible:
  topology is local, properties stay in the lake.

### 4. Query processing

Example:
`MATCH (c:Customer {customer_id:$id})-[:BOUGHT]->(p:Product)<-[:BOUGHT]-(o:Customer)
WHERE p.category = $cat RETURN o.name, count(*)`.

```mermaid
sequenceDiagram
  participant Q as Virtual planner
  participant T as Topology index
  participant S as Source
  Q->>T: anchor customer_id → dense id
  Q->>S: SELECT sku FROM products WHERE category=$cat (pinned snapshot)
  S-->>Q: keys → Product bitmap (cached per predicate and snapshot)
  Q->>T: expand BOUGHT ∧ ACL ∧ Product bitmap, then reverse BOUGHT ∧ ACL
  T-->>Q: factorized counts per customer dense id
  Q->>S: one batched lookup of name for surviving ids
  S-->>Q: Arrow batch
```

| Operator | Role |
|---|---|
| `TopoAnchor`, `TopoScan` | Key lookup through the dictionary; label scan as a dense-id range |
| `PredicateBitmap` | Pushes a property predicate to the source (or a local column cache) and returns a dense-id bitmap: predicate transfer |
| `TopoExpand` | Frontier expansion over CSR/CSC; switches top-down/bottom-up on wide frontiers for variable-length patterns |
| `TopoIntersect` | Leapfrog intersection for cyclic patterns (#9) |
| `FactorizedAggregate` | Counts and groups without flattening hop products (#11) |
| `LateFetch` | Batched property reads by key or row position, at the same snapshot |
| `SqlPushdown` | A whole subplan as one SQL query in the source dialect |

- **Tier choice.** The cost model combines exact topology statistics, source
  statistics (Parquet/Delta metadata, warehouse estimates) and calibrated
  per-source latency and cost. Patterns with hops use the topology tier.
  Single-table filters and aggregates use pushdown. Graphs without a ready
  index use pushdown (Neo4j-equivalent behavior) or refuse, per graph policy.
- **Execution.** Vectorized and morsel-parallel over dense-id ranges (#8).
  Remote calls are asynchronous, use bounded fetch sizes and can be cancelled
  (DuckDB interrupt, statement cancel). Every batch is charged to the query
  budget. DuckDB gets an explicit `memory_limit` carved out of the process
  budget. The number of remote round trips grows with the tables a query
  touches, never with its rows.
- **Why not plug into the existing executor.** It is row-at-a-time and calls
  RocksDB in about 45 places; property reads would become one remote lookup per
  row. The new operators reuse the parser, `MatchPlan`, ACL rules, budget and
  Bolt layers, and can later serve stored graphs too (#8).
- **V1 pushdown scope (design call).** Fixed-length `MATCH`, `OPTIONAL MATCH`
  (outer joins), `WHERE`, `WITH`/`RETURN` with aggregates, `DISTINCT`,
  `ORDER BY`, `SKIP`/`LIMIT` and `UNION`. Variable-length patterns, path values
  and untyped expansion are refused in V1 and arrive with the topology tier.
  Pushdown is not a complete fallback: in `latest` mode and on graphs without a
  ready index, what pushdown cannot run is refused. The V1 corpus is the subset
  of the [existing differential corpus](../../crates/server/tests/differential.py)
  inside this scope plus virtual-specific cases; out-of-scope queries must
  return the stable error.
- **Cypher coverage.** Start from the stored graph's documented subset.
  Traversal runs in Brainwire's own operators, so constructs that
  translation-only engines refuse can run on the fast path: `OPTIONAL MATCH`,
  variable-length patterns, `exists(pattern)`. Each construct is added with
  differential tests.
- **`EXPLAIN` / `PROFILE`.** Show the tier per subplan, the SQL per source,
  bitmap cardinalities, rows and bytes fetched, remote time, index version and
  lag.

### 5. Consistency and freshness

Each query reads one snapshot vector: the topology index version's. Late fetch
and pushdown use the same versions through time travel (DuckLake
`AT (VERSION => n)`, Delta `VERSION AS OF`, Iceberg snapshot ids), so topology
and properties agree. Redshift has no time travel, so its graphs declare
*statement* consistency. A key missing at fetch time drops the row and is
counted in `PROFILE`; ACL still fails closed.

| Mode | Behavior |
|---|---|
| `snapshot` (default) | Read at the index version; report lag |
| `latest` | Tables changed after the index version are read through pushdown |
| `wait(t)` | Block until the index catches up, bounded by `t` |

When every source keeps history and older index versions are retained,
virtual graphs can serve `AS OF` reads (#22) before stored graphs do.

### 6. Security

Two gates, both required:

1. **Source permissions.** One scoped service identity per graph. Per-user
   passthrough is a later option.
2. **Brainwire ACL.** The same `NodeAcl` semantics, read from the mapped ACL
   columns.

Missing ACL columns, an unreadable source or an expired credential fail
closed. Counts are computed after ACL filtering. Pushdown SQL carries the ACL
predicate when the dialect has list overlap; otherwise ACL columns are fetched
and checked in Rust. Generated SQL uses bind parameters only. Credentials are
referenced by secret name and never appear in mappings, logs or `EXPLAIN`.

### 7. Combining with stored graphs

Later, one query may span stored and virtual graphs. A cross-graph link is a
declared key equality, executed as a batched hash join on the dictionaries;
relationships never cross graphs (the proxy pattern). The intended shape: a
stored graph holds curated or resolved entities and writes, and virtual graphs
hold source facts. One query traverses both.

### 8. Operations

- CLI and procedures: `brainwire vgraph create|refresh|status|drop` and
  `CALL db.vgraph.status()`.
- Index states: `building`, `ready`, `lagging`, `failed`. The planner uses only
  a `ready` version.
- Metrics: index lag, size and build time, plus remote time, bytes and
  estimated cost per source.
- A per-query cost guard refuses pushdown whose estimated bytes scanned exceed
  the graph's limit.

## Delivery

| Phase | Scope | Exit gate |
|---|---|---|
| **V0 spike** (throwaway) | Build CSR from a 10M–100M-edge Parquet/DuckDB table; run 1–3 hop and triangle counts locally against DuckDB SQL on the same data | The speed thesis holds or the plan changes |
| **V1 Translate** | Mapping (DDL + JSON), named read-only virtual graph, DuckDB and DuckLake, pushdown only, ACL recheck, snapshot pin, `EXPLAIN`; the sync learns keyed edges and typed keys for the oracle | V1-scope differential corpus equal to the same mapping loaded into a stored graph through the existing DuckLake sync; ACL allow/deny matrix; budget and cancel tests |
| **V2 Accelerate** | Topology index, tier planner, predicate bitmaps, late fetch, DuckLake change feed | Targets below on LDBC SNB-derived Parquet and a synthetic governed fixture |
| **V3 Warehouses** | Delta via Databricks (direct files + SQL warehouse + CDF), Redshift (UNLOAD + Data API), Iceberg | Same corpus per source; cost per query recorded |
| **V4 Compose** | Stored + virtual queries, hot property cache, `AS OF`, GraphAr export | Differential tests across graphs |
| **Research** | Learned plan correction (Bao-style hint selection); evolutionary search over hot kernels (decode, intersect) with the differential corpus as the correctness gate | Kept only if it beats the deterministic baseline on the fixed corpus |

The oracle for every phase is the same mapping loaded into a stored Brainwire
graph: results must match row for row, including ACL.

## V1 implementation notes

Decided while planning V1
([plan](../superpowers/plans/2026-12-02-virtual-graph-v1.md)); they narrow
this design for V1 only:

- V1 renders DuckDB SQL from a small internal SQL AST. DataFusion arrives with
  the local operators in V2 and the extra dialects in V3; for one dialect it
  would add hundreds of crates to the build.
- The visibility filter in SQL is a DuckDB scalar function that calls
  `ReadVisibility::is_visible`, so there is still one ACL semantics. Returned
  nodes are re-checked in Rust and a failure aborts the query.
- The oracle loads the stored graph through the Python client inside the
  differential harness. Teaching the DuckLake sync keyed edges and typed keys
  is deferred.
- Undirected relationships are refused in V1, along with the other constructs
  that arrive with the topology tier.
- Virtual graph definitions live in `data_dir/.vgraphs/` and load at server
  start. Results are materialised per RUN within the query budget.
- Known V1 limits: `collect` of nodes or relationships and functions outside
  the whitelist (`round`, `substring`, `replace`, ...) are refused with
  `NotSupported`; list-of-entity output needs a new output shape and an ACL
  recheck of nested nodes, which arrive with the V2 operators.
- No `Source` trait until a second source kind exists (V3).
- DuckDB's `memory_limit` (`virtual_duckdb_memory_mib`) applies to each virtual
  graph and is not carved out of the process budget as §4 describes: N graphs
  can use N times it on top of `[memory]`. Spilling is off (an empty
  `temp_directory`), so an operation that would offload to disk fails with the
  memory error instead of writing outside every limit. Results stream from
  DuckDB and are charged to the query budget row by row.

- **V1.1.** Untyped, multi-type and undirected relationships and ambiguous
  unlabeled nodes expand into a `UNION ALL` of table combinations (64 per
  clause, 150 table references per query, measured against DuckDB's per-scan
  memory); `labels(n)` folds statically or reads the row's discriminator.
  Schema discovery procedures run through the stored executor over a catalog
  built from the mapping, so shapes and errors match stored graphs. Variable
  length, multi-label nodes and `EXISTS` stay refused.

## Measurement targets (all **Not measured**)

| Measure | Target | Baseline |
|---|---|---|
| Topology build | 1B edges in ≤ 10 min on 16 vCPU / 64 GiB, within budget | DuckLake sync into a stored graph |
| Topology size | ≤ 4 bytes per edge per direction, p50 on LDBC SNB SF100 | Stored adjacency bytes |
| 1-hop governed, warm | p95 ≤ 1.5× the stored graph's p95, same data and host | Stored graph |
| 3-hop count, variable length ≤ 6, triangles | ≥ 10× faster than the pushdown tier and DuckDB SQL | DuckDB, pushdown tier |
| Governed vs ungoverned | ≤ 10% overhead | Same query without ACL |
| Remote round trips | O(tables touched), never O(rows) | `PROFILE` |
| Freshness | Index lag p95 ≤ 60 s after a DuckLake snapshot changing ≤ 1% of rows | — |

Conditions (design call): V2 targets are measured with data on local NVMe and
properties returned through late fetch. An object-storage profile is reported
without a target until the property cache lands (V4). The freshness target
uses a 100M-edge fixture.

Comparisons follow [BENCHMARKS.md](../../BENCHMARKS.md): identical results and
documented differences. Engines compared: Brainwire stored, Brainwire virtual
by tier, DuckDB SQL, DuckPGQ, PuppyGraph, LadybugDB, and Neo4j Virtual Graph
where its license permits.

## Risks

- **Dependency weight** (DataFusion, `duckdb`, Delta, Iceberg): feature-gated
  crate, default build unchanged.
- **Keys and references not enforced by lakes**: validated at build; duplicates
  fail the build.
- **Hubs on power-law graphs**: per-graph memory cap, memory-mapped segments,
  bottom-up expansion.
- **Warehouse cost surprises**: cost guard and cost in `EXPLAIN`.
- **Young drivers** (the ADBC Databricks and Redshift drivers are recent):
  keep REST APIs as the fallback.
- **Scope**: this is a multi-quarter program. V0 decides whether V2 proceeds.

## Left to the builder

Compression codecs, segment layout, the cost-model formula, bitmap cache
eviction, morsel size, the exact stable element id encoding, and the order of
Cypher constructs within each phase, provided the differential and ACL gates
hold.
