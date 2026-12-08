# Warehouse sources: Redshift and Databricks, read live

Status: **M1 implemented** (2026-12-07; see [warehouse sources](../warehouse-sources.md)).
M2 is proposed. Builds on [virtual graphs](2026-12-02-virtual-graphs.md) and
[hybrid graphs](2026-12-04-hybrid-graphs.md).

## The problem

A virtual graph reads DuckDB files, DuckLake and Parquet or Delta files. A
Redshift table is read only through an `UNLOAD` export, and a Databricks table
only through its Delta files in storage. Both are copies or bypass the
warehouse's own governance (views, row filters, column masks). Owners want a
graph that reads the warehouse **live**, in one consistent snapshot per
transaction, with Brainwire's ACL on every row, without writing to the
warehouse.

## M1: scan-level pushdown, DuckDB computes

```mermaid
flowchart LR
  Q[Cypher] --> T[translator: DuckDB SQL AST]
  T --> P["pushdown pass<br/>per warehouse table reference:<br/>mapped columns, own-column predicates,<br/>key IN lists, LIMIT"]
  P -->|one remote SELECT per scan| W[(Redshift / Databricks)]
  W -->|rows| S["per-transaction DuckDB<br/>temp table bw_scan_n"]
  P -->|local SQL over bw_scan_n| D[DuckDB: joins, aggregates,<br/>ORDER BY, ACL filter]
  S --> D
  D --> R[rows + Rust ACL recheck]
```

The Cypher statement is still translated to one DuckDB statement. Before it is
rendered, a pass walks the SQL tree and turns every reference to a warehouse
table into a **scan**: a remote `SELECT` of the table's mapped columns with
everything that can be pushed, whose result lands in a DuckDB temp table of the
Bolt transaction's connection. The local statement then reads the temp tables
and runs as before, ACL included. Pushdown only ever narrows the rows fetched;
the local statement re-applies every predicate, so a predicate the pass cannot
push is simply evaluated locally.

Pushed, per table reference, when every column in the conjunct is the table's
own (not read through `bw_iso`):

- `=`, `<>`, `IN (values)`, `IS [NOT] NULL` on numeric and boolean columns;
  `=`, `IN` and `IS [NOT] NULL` on character columns as a superset (a warehouse
  may call more strings equal: trailing blanks, case-insensitive collations),
  never with a `LIMIT`; string `<>` stays local (review round 1);
- `<`, `<=`, `>`, `>=` on numeric and boolean columns only (string order
  depends on the warehouse collation, so string ranges stay local);
- the hybrid bind join's key list, as chunked `IN` lists;
- a semi-join: scans are fetched anchored ones first, and an equality join to
  an already fetched scan restricts the next one to its distinct values (`IN`,
  at most 10,000), so an anchored hop reads only the neighbourhood (added during
  M1: without it every hop fetches whole edge tables and hits the cap);
- `CAST(key AS VARCHAR) = value` (an `entity_id` anchor) as an equality on the key;
- `LIMIT` (plus `OFFSET`) when the reference is the only table of a select with
  no other filter, grouping, ordering, `DISTINCT` or aggregate, and no ACL filter.

A scan with no pushed `LIMIT` asks for `server.virtual_warehouse_max_rows + 1`
rows (default 1,000,000); receiving more fails the query with a client error
that names the table and suggests a filter or a copy (`UNLOAD` to a `files`
source, which supports the cache and `vgraph materialize`). Joins, aggregates,
ordering and the ACL filter run in DuckDB.

### Snapshot

- **Redshift:** one session per Brainwire transaction, opened on its first scan,
  with `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`. Redshift maps the
  level to its own serializable or snapshot isolation and takes the snapshot at
  the first `SELECT` on a user table; PostgreSQL takes it at the first statement.
  Every later scan of the transaction reads that snapshot. A cancelled statement
  aborts the remote transaction (Redshift has no savepoints), so later reads in
  the same Brainwire transaction fail instead of silently taking a new snapshot.
- **Databricks:** the API has no multi-statement transaction. On a table's first
  scan in a transaction, `DESCRIBE HISTORY t LIMIT 1` reads its latest Delta
  version `n`, and every scan of the transaction reads `t VERSION AS OF n`. A
  table without history (a view) reads its latest state per statement.
  Verified against a mock of the API, not against a workspace.

### Transport and types

- **Redshift:** the PostgreSQL protocol (`postgres` crate), **simple query
  only**: text results, no extended protocol, no `COPY`, no binary format.
  Values are inlined as literals; a string is pushed only when it has no
  backslash or control character (Redshift treats `\` as an escape), so a
  value that cannot be written safely stays a local filter. TLS (rustls, Mozilla
  roots) is required unless the host is loopback. Column types come from
  `information_schema.columns` at open (the crate's simple-query rows carry no
  type OIDs, and the catalog also gives numeric scale). Text is staged as
  `VARCHAR` and cast in DuckDB.
- **Databricks:** the SQL Statement Execution API, `format: ARROW_STREAM`,
  `disposition: EXTERNAL_LINKS`, `wait_timeout: 0s`, polling, chunk links
  fetched without the bearer token, cancel on deadline or reset. Every value is
  a named parameter. Arrow batches go through DuckDB's Arrow appender.
- **Types** follow the existing rules: integers, `DECIMAL(p,0)` and booleans
  as they are; `DECIMAL(p,s>0)` refused when read; `DATE` and timestamps as
  ISO-8601 text; `SUPER`, `json` and other text as strings. A **list column**
  (the ACL `allow`, `deny`, `connector_ids` and `sources`) is a JSON array of
  strings in a `SUPER` or `VARCHAR` column on Redshift and `ARRAY<STRING>` on
  Databricks.

### Auth

Never in the mapping. Redshift: `PGPASSWORD` or `~/.pgpass` (a mapping with a
password is refused); IAM is later. Databricks: `DATABRICKS_TOKEN` (a PAT), or
`DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` for OAuth M2M. Errors name
the variable, never its value.

### Hybrid

An attached virtual graph may be a warehouse graph. The bind join's keys (64,
then batches of up to 65,536) are pushed as deduplicated `IN` lists of at most
10,000 values per statement: literals on Redshift; on Databricks one named
parameter per value up to 256, else one JSON array parameter
(`array_contains(from_json(..))`). A batch larger than that is several
statements appended to one temp table, each keeping only the rows whose value
is in its own part. Nothing is ever written to the warehouse (no temp tables there).

### Not in M1

The local cache and `vgraph materialize` are refused on warehouse sources (both
read whole tables; export with `UNLOAD` and map a `files` source). No IAM auth,
no ORDER BY pushdown. (Connection pooling for Redshift and parallel snapshot
pins for Databricks landed after M1: see [warehouse sources](../warehouse-sources.md#connection-pool).)

## M2: full-statement pushdown

What Neo4j's Virtual Graph does: compile the whole statement to the warehouse
dialect, so joins and aggregates run where the data is and only the result
travels. It is the better plan for wide joins and counts over large tables.
It needs a second renderer per dialect (Redshift's PostgreSQL 8 dialect,
Databricks SQL) for everything the translator emits (`list_has_any` for ACL,
`json_array` entity ids, `bw_iso`), ACL evaluated in the warehouse (the
predicate form in `duck::visible_sql` already exists; the Rust recheck stays),
and a cost rule to choose between M1 and M2 per statement. The scan pass of M1
stays as the fallback for what a dialect cannot express. M2 also lifts the
row cap for aggregates, since only the result is fetched.
