# Warehouse sources: Redshift and Databricks, read live

A virtual graph can read Amazon Redshift and Databricks SQL **live**: no export,
no sync. Each Cypher statement is translated to DuckDB SQL as for any
[virtual graph](virtual-graphs.md); every reference to a warehouse table
becomes a remote `SELECT` of what that reference needs, and DuckDB computes the
rest (joins, aggregates, ordering, the ACL filter). A warehouse graph can also
be attached to a stored graph in a [hybrid graph](hybrid-graphs.md). It is
read-only: Brainwire never writes to the warehouse, not even temp tables.

This is experimental (beta). It is in builds with the `virtual-duckdb` feature
(the `-virtual` image). Design: [warehouse sources](design/2026-12-07-warehouse-sources.md).

```mermaid
flowchart LR
  C[Bolt client] --> T[Cypher to DuckDB SQL]
  T --> P["scan per table reference:<br/>mapped columns, own-column filters,<br/>key IN lists, LIMIT"]
  P -->|"Redshift: PostgreSQL protocol, text<br/>Databricks: SQL API, Arrow"| W[(warehouse)]
  W -->|rows| S[DuckDB temp table<br/>of the transaction]
  S --> D["DuckDB: joins, aggregates,<br/>ORDER BY, ACL per row"]
  D --> C
```

## Mapping

The source names each table the mapping uses, by a logical name, and where it
lives in the warehouse (`table`, `schema.table` or `database.schema.table`).
Nodes and edges refer to the logical names.

**Redshift** (`port` defaults to 5439):

```json
{"kind": "redshift", "host": "examplecluster.abc123.us-east-1.redshift.amazonaws.com",
 "port": 5439, "database": "dev", "user": "graph_reader",
 "tables": {"customers": "sales.customers", "orders": "sales.orders"}}
```

**Databricks** (`catalog` and `schema` are optional defaults for one-part names):

```json
{"kind": "databricks", "host": "adb-1234567890123456.7.azuredatabricks.net",
 "warehouse_id": "abcdef1234567890", "catalog": "main", "schema": "sales",
 "tables": {"customers": "customers", "orders": "sales.orders"}}
```

`host` is a host name only (Databricks also takes `host:port`): no scheme, path
or user info. A password, token or any other secret in the mapping is refused.
`"cache": true` is refused on a warehouse source, and so is `vgraph
materialize`: both read whole tables. To cache or materialize, export the
tables (`UNLOAD` to Parquet, Delta files) and map a `files` source.

`vgraph create` describes every table and runs the usual checks (key columns
unique and non-null, ACL list types, dangling edges) as `count(*)` statements in
the warehouse.

## Credentials

Only from the server's environment, never in the mapping or the logs.

| Warehouse | How |
| --- | --- |
| Redshift | `PGPASSWORD`, or a `~/.pgpass` line (`host:port:database:user:password`, mode 0600, or `PGPASSFILE`). IAM authentication is not supported yet. |
| Databricks | `DATABRICKS_TOKEN` (a personal access token), or OAuth M2M with `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` (a service principal). |

The principal needs read access only: `SELECT` on the tables (Redshift), or
`CAN USE` on the SQL warehouse plus `USE CATALOG`, `USE SCHEMA` and `SELECT`
(Databricks). The warehouse's own grants, row filters and column masks apply to
what Brainwire reads; Brainwire's ACL then applies to every row on top.

Transport: Redshift requires TLS (rustls, Mozilla root certificates) unless the
host is loopback; Databricks is HTTPS unless the host is loopback. A rejected
login fails with a client error that names the variable to check, never its
value.

## Types

| Warehouse type | Read as |
| --- | --- |
| SMALLINT, INTEGER, BIGINT (Redshift); BYTE, SHORT, INT, LONG (Databricks) | integer |
| REAL, DOUBLE PRECISION; FLOAT, DOUBLE | float |
| BOOLEAN | boolean |
| VARCHAR, CHAR, TEXT; STRING | string |
| DECIMAL(p, 0) | integer (usable as a key) |
| DECIMAL(p, s) with s > 0 | **refused** with `unsupported source value` when returned; cast it in a view |
| DATE, TIMESTAMP, TIMESTAMPTZ; DATE, TIMESTAMP_NTZ, TIMESTAMP | ISO-8601 text, as everywhere |
| SUPER, JSON (Redshift) | string (the JSON text) |
| ARRAY&lt;STRING&gt; (Databricks) | list of strings |
| anything else (TIME, VARBYTE, GEOMETRY, MAP, STRUCT) | refused when the column is mapped |

**List columns.** The ACL columns `allow`, `deny`, `connector_ids` and `sources`
are lists of strings. Redshift has no array type, so on Redshift they are a
`SUPER` or `VARCHAR` column holding a **JSON array of strings**
(`["group:sales","user:ana"]`); `NULL` is no ACL. On Databricks they are
`ARRAY<STRING>`, or a `STRING` holding the same JSON.

## Snapshot

Each Bolt transaction reads one snapshot.

- **Redshift:** one connection per transaction, opened on its first warehouse
  read, with `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`. Redshift treats
  every level as its serializable (or snapshot) isolation and takes the snapshot
  at the transaction's first `SELECT`, so every later read sees the same data.
  A statement cancelled by a deadline or a reset aborts the warehouse
  transaction (Redshift has no savepoints); a later read in the same Bolt
  transaction then fails instead of silently reading a new snapshot.
- **Databricks:** the API has no multi-statement transaction. The first read of
  a table in a transaction runs `DESCRIBE HISTORY t LIMIT 1`, and every read of
  it in that transaction is `t VERSION AS OF n`. A view (no history) reads its
  latest state per statement.

## What is pushed to the warehouse

For each table reference, a `SELECT` of the columns the mapping uses, with:

- `=`, `<>`, `IN (...)`, `IS [NOT] NULL` on the table's own columns;
- `<`, `<=`, `>`, `>=` on numeric and boolean columns (string order depends on
  the warehouse collation, so string ranges are evaluated locally);
- an `entity_id` anchor, as an equality on the key;
- a **semi-join**: once one table of an equality join is fetched, the other is
  restricted to its keys (`IN`), when there are at most 10,000 distinct keys.
  An anchored hop reads only the edges and nodes around the anchor;
- the hybrid bind join's keys, as `IN` lists;
- `LIMIT` (with `SKIP`) when the reference is the only table of the clause and
  nothing else can drop rows (no other filter, grouping, ordering, or ACL filter).

`IN` lists are split into one statement per 10,000 values on Redshift and per
256 values on Databricks (named parameters). On Redshift values are inlined as
literals (the simple query protocol has no parameters); a string with a
backslash or a control character is not pushed and is filtered locally.
Everything else (functions, `STARTS WITH`, string ranges, `OR`, temporal
comparisons) runs locally: the local statement re-applies every filter, so
pushdown only reduces what is fetched.

`EXPLAIN` shows the local SQL followed by one line per scan,
`-- bw_scan_0 <- SELECT ... FROM ... WHERE ...`, values as placeholders. It
reads nothing from the warehouse, so the semi-join lists, which depend on the
rows fetched, are not shown.

## Row cap

A scan that would return more than `server.virtual_warehouse_max_rows` rows
(default 1,000,000; environment `BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_MAX_ROWS`)
fails with `Neo.ClientError.Statement.ArgumentError`, naming the table and the
setting. Add a selective filter (a key, an anchored start), raise the cap, or
copy the table to files. `MATCH (n:Label) RETURN count(n)` over a large table
is the typical case: in this version the rows are fetched and counted locally.

## How this differs from exporting with UNLOAD

| | Live (this page) | `UNLOAD` / Delta files ([virtual graphs](virtual-graphs.md#sources)) |
| --- | --- | --- |
| Freshness | the warehouse now, one snapshot per transaction | the last export |
| Warehouse compute | every query (a scan per table reference) | only the export |
| Governance | warehouse grants, views, row filters and masks apply | bypassed (files are read directly) |
| Large scans and counts | capped; best for anchored reads | fast, any size |
| Cache, `vgraph materialize` | no | yes |

## Limits

- Scan-level pushdown only: a join or aggregate over large tables fetches their
  rows. Full-statement pushdown (compiling the whole query to the warehouse's
  SQL, as Neo4j's Virtual Graph does) is the planned next step (M2 in the design).
- One connection per Bolt transaction that reads Redshift; no pool yet.
- No IAM authentication for Redshift; no Unity Catalog credential vending.
- Verified against PostgreSQL 16 standing in for Redshift and a local mock of
  the Databricks API (`scripts/warehouse_it.sh`, run in CI), not against a real
  cluster or workspace. Redshift's acceptance of `REPEATABLE READ READ ONLY`,
  Databricks' `VERSION AS OF` on every table type, the Arrow types a real
  warehouse sends, and the parameter limit per statement come from vendor
  documentation, not from a run. The kit below checks them on your account.

## Try it on your Redshift / Databricks

`scripts/warehouse_live_check.sh` runs against an existing small table of your
choice. It only reads: it creates a virtual graph and a tiny stored graph
locally, never writes to the warehouse, and never prints secrets.

1. Copy and edit a template: `examples/warehouse/redshift.json` or
   `examples/warehouse/databricks.json`. Point `tables.items` at your table and
   set `key` and one property column. The template is ungoverned (no ACL
   columns needed).
2. Export the credentials in your shell (`PGPASSWORD`, or `DATABRICKS_TOKEN`).
3. Run it with a `virtual-duckdb` build:

   ```sh
   BRAINWIRE_BINARY=target/release/brainwire \
   WH_MAPPING=my-redshift.json WH_KEY=42 \
     scripts/warehouse_live_check.sh
   ```

   `WH_KEY` is one key value present in the table. The script prints
   `vgraph status`, then three timed queries (a key lookup, a hop through the
   template's self-relationship, a count) and one hybrid query joining a stored
   node to your table, each with its time and the pushed SQL from `EXPLAIN`.
