# Virtual graphs over DuckDB and DuckLake

A virtual graph is a named, read-only graph whose nodes and relationships are
rows of tables that stay where they are. Brainwire translates each Cypher query
into one DuckDB SQL statement, runs it against the source and returns the rows
over Bolt. Nothing is copied into a stored graph, so there is no sync to run
and no second copy to keep current.

This is an experimental V1, unreleased. It is **read-only**, runs **pushdown
queries only** (no local topology index yet), and exists only in a build with
the `virtual-duckdb` feature: the default build and the published images have no
virtual graphs. Only a standalone server loads them; cluster and replica nodes
do not. Create or drop a graph, then **restart the server**; definitions load at
start. Results stream from DuckDB and are materialised per query within the
query budget. Brainwire never downloads DuckDB extensions at run time. Performance targets in the
[design](design/2026-12-02-virtual-graphs.md) are not measured.

```mermaid
graph LR
  C[Client] -->|Bolt: USE graph, RUN| B[Bolt server]
  B --> T[Cypher translator]
  T -->|SQL + bind parameters| D[DuckDB source snapshot]
  D -->|rows, ACL rule per row| A[ACL recheck]
  A --> B
  B -->|RECORD, SUCCESS| C
```

## 1. Build with virtual graphs

DuckDB 1.5.5 is bundled by the `duckdb` crate, so no system DuckDB is needed:

```sh
cargo build -p brainwire-server --features virtual-duckdb --bins
```

Optional settings, in the `[server]` table of the config file or as
`BRAINWIRE_SERVER_VIRTUAL_DUCKDB_*` environment variables:

| Key | Default | Meaning |
| --- | --- | --- |
| `virtual_duckdb_memory_mib` | 256 | DuckDB memory limit of each virtual graph, on top of the `[memory]` budget |
| `virtual_duckdb_threads` | 2 | DuckDB threads |
| `virtual_duckdb_extension_dir` | unset | Directory holding extension files |

A DuckLake source needs the `ducklake` extension file (and `sqlite` for a
SQLite catalog) in `virtual_duckdb_extension_dir`. Extensions are never
installed or autoloaded.

Each virtual graph opens its own DuckDB instance with these limits, so N graphs
can use N times `virtual_duckdb_memory_mib`, on top of the `[memory]` budget.
DuckDB never spills to disk: a sort or aggregate that needs more memory fails
with the memory error (`Neo.TransientError.General.MemoryPressure`).

## 2. Describe the graph

Sample tables in `shop.duckdb`: `customers(id, name, region, allow)`,
`products(sku, title, allow)` and `orders(order_id, customer_id, sku, qty)`.

**JSON mapping** (`shop.json`):

```json
{
  "version": "1",
  "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
  "governed": true,
  "nodes": [
    {"label": "Customer", "table": "customers", "key": ["id"],
     "properties": {"name": "name", "region": "region"},
     "acl": {"allow": "allow"}},
    {"label": "Product", "table": "products", "key": ["sku"],
     "properties": {"title": "title"},
     "acl": {"allow": "allow"}}
  ],
  "edges": [
    {"type": "ORDERED", "table": "orders", "key": ["order_id"],
     "source": {"label": "Customer", "columns": ["customer_id"]},
     "target": {"label": "Product", "columns": ["sku"]},
     "properties": {"qty": "qty"}}
  ]
}
```

A DuckLake source is
`{"kind":"ducklake","catalog":"/data/lake.sqlite","data_path":"/data/lake/","snapshot":"latest"}`
(`snapshot` is `"latest"` or a number; it is resolved once per Bolt transaction).

**SQL/PGQ DDL** (`shop.sql`) describes the same structure. A companion JSON
(`shop-companion.json`, passed as `--mapping`) holds what DDL cannot express:
`version`, `source`, `governed` and `acl` columns per label. The graph name in
the DDL must equal the name given to `vgraph create`:

```sql
CREATE PROPERTY GRAPH shop
  VERTEX TABLES (customers KEY (id) LABEL Customer PROPERTIES (name, region),
                 products KEY (sku) LABEL Product PROPERTIES (title))
  EDGE TABLES (orders KEY (order_id)
    SOURCE KEY (customer_id) REFERENCES customers (id)
    DESTINATION KEY (sku) REFERENCES products (sku)
    LABEL ORDERED PROPERTIES (qty));
```

```json
{"version": "1", "source": {"kind": "duckdb", "path": "/data/shop.duckdb"},
 "governed": true,
 "acl": {"Customer": {"allow": "allow"}, "Product": {"allow": "allow"}}}
```

Rules: key columns must be integer, string, boolean, date or timestamp;
decimals are accepted only with scale 0. Each edge-table row is one
relationship. Dates and timestamps are ISO-8601 strings everywhere, as in a
stored graph: comparisons, `STARTS WITH`, `toLower`, keys and `entity_id` all
see the text a query returns (`2024-03-05`, `2024-03-05T01:02:03.5`; a
`TIMESTAMPTZ` is UTC with a `Z` suffix, `2024-03-04T23:02:03Z`).

A graph with `"governed": true` must declare `acl` columns for every label; an
ungoverned graph must declare none (see [permissions](#6-permissions)).

## 3. Create and check

```sh
brainwire vgraph create shop --mapping shop.json
# or, from DDL plus its companion JSON:
brainwire vgraph create shop --ddl shop.sql --mapping shop-companion.json
brainwire vgraph status shop --json
brainwire vgraph drop shop
```

`create` validates the source: column types, unique non-null keys, ACL list
columns, and reports dangling edges. Relative source paths (the DuckDB file, a
DuckLake catalog file and a local data path) are resolved against the directory
`create` runs in and stored as absolute paths. Definitions are stored in
`data_dir/.vgraphs/`; a virtual graph and a stored graph cannot share a name
(`db create` and `vgraph create` both refuse). Restart the server after
`create` or `drop`.

## 4. Query over Bolt

Select the graph by name like any other graph; grants are per graph name, as for
stored graphs.

```cypher
MATCH (c:Customer)-[o:ORDERED]->(p:Product)
WHERE c.region = 'north'
RETURN c.name AS customer, p.title AS product, sum(o.qty) AS units
ORDER BY units DESC LIMIT 10
```

Writes return `Neo.ClientError.Statement.NotSupported`. One source snapshot is
used per Bolt transaction. Element ids are `v:<Label>:<entity_id>` for nodes and
`v:<TYPE>:<edge entity_id>` for relationships; nodes expose `entity_id`.

## 5. Read the SQL with EXPLAIN

```cypher
EXPLAIN MATCH (c:Customer) RETURN c.name
```

returns one row with the columns `tier`, `source`, `snapshot` and `sql`, for example
`pushdown`, `duckdb`, null and `SELECT "n0"."name" AS "c0" FROM "customers" AS "n0" WHERE ("n0"."id" IS NOT NULL)`.

## 6. Permissions

An unrestricted reader sees every row. For a restricted reader (a static
`node_visibility` policy or delegated `brainwire_visibility` claims) every node
goes through the stored graph's `NodeAcl` rule: SQL calls a function that runs
the Rust rule, and returned nodes are checked again in Rust. Counts and
aggregates are computed after the filter, and a relationship is visible only
when both endpoints are.

- On a **governed** graph the rule reads each row's ACL columns. A row whose
  `allow` is NULL has no ACL metadata and is invisible to restricted readers.
- An **ungoverned** graph has no ACL columns at all, so, like a stored node
  without ACL metadata, every row is invisible to restricted readers. Use it for
  data that only unrestricted principals read.

See [node ACL](node-acl.md).

## 7. Supported Cypher

| Supported | Refused (`NotSupported`) |
| --- | --- |
| Fixed-length, directed `MATCH`, one relationship type per hop | Variable-length relationships, path variables |
| `OPTIONAL MATCH`, `WHERE`, `WITH`, `RETURN` | Undirected, untyped or multi-type relationships; multi-label nodes |
| `count`, `sum`, `avg`, `min`, `max`, `collect` of scalars, `DISTINCT` | `collect` of nodes or relationships |
| `ORDER BY`, `SKIP`, `LIMIT`, `UNION`, `UNION ALL`, `CASE` | `UNWIND`, `EXISTS`, list comprehension, `reduce`, quantifiers, map projection |
| `toLower`, `toUpper`, `trim`, `size`, `coalesce`, `abs`, `toString`, `toInteger`, `toFloat`, `labels`, `type`, `elementId` | Regex `=~`, index or slice, `id()`, `CALL`, writes, any other function (for example `round`, `substring`, `replace`) |

The refusal names the construct. List output of nodes or relationships and the
wider function set are planned with the later operators.

## 8. Limits

- Pushdown only: multi-hop patterns run as SQL joins, with no local topology
  index and no cost guard yet.
- Each `RUN` streams from DuckDB and is materialised within the query memory
  budget; the memory stays reserved until the result is consumed. DuckDB's own
  memory is per graph and never spills to disk (see section 1).
- Graphs are loaded at server start; the source must be a DuckDB file or a
  DuckLake catalog. Delta, Redshift and Iceberg are not implemented.
- No freshness modes: one snapshot is pinned per Bolt transaction.
- Only a standalone server loads virtual graphs; cluster and replica nodes do
  not.
- Arithmetic follows DuckDB in three places: integer division goes through a
  float, so results beyond 2^53 lose precision; integer division by zero is an
  error and modulo by zero is null, where Cypher raises an error for both; and
  `toInteger` of a string rounds (`'1.9'` becomes 2) where Cypher truncates.
- `RETURN DISTINCT` with `ORDER BY` on something not returned (for example
  `RETURN DISTINCT c ORDER BY c.name`) is refused; order by a returned value.
- `vgraph create` does not check that an edge's endpoint columns have the same
  type as the key they reference; a mismatch matches nothing or fails at query
  time.
- Verification: `crates/server/tests/virtual_differential.py` loads the same
  data into stored graphs and compares a governed and an ungoverned virtual
  graph with them for three readers (CI job `virtual`). No performance target
  has been measured.
