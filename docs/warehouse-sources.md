# Warehouse sources: Redshift and Databricks, read live (plus Unity Catalog and Fabric)

A virtual graph can read Amazon Redshift and Databricks SQL **live**: no export,
no sync. Each Cypher statement is translated to DuckDB SQL as for any
[virtual graph](virtual-graphs.md); every reference to a warehouse table
becomes a remote `SELECT` of what that reference needs, and DuckDB computes the
rest (joins, ordering, the ACL filter, and the aggregates the warehouse is not
sent). An aggregate over one table is sent to the warehouse (see
[Aggregates](#aggregates)). A warehouse graph can also
be attached to a stored graph in a [hybrid graph](hybrid-graphs.md). It is
read-only: Brainwire never writes to the warehouse, not even temp tables.

This is experimental (beta). It is in builds with the `virtual-duckdb` feature
(the `-virtual` image). Design: [warehouse sources](design/2026-12-07-warehouse-sources.md).

```mermaid
flowchart LR
  C[Bolt client] --> T[Cypher to DuckDB SQL]
  T --> P["scan per table reference:<br/>mapped columns, own-column filters,<br/>key IN lists, LIMIT;<br/>or a single-table aggregate<br/>(unrestricted reader)"]
  P -->|"Redshift: PostgreSQL protocol, text<br/>Databricks: SQL API, Arrow"| W[(warehouse)]
  W -->|"rows, or grouped rows"| S[DuckDB temp table<br/>of the transaction]
  S --> D["DuckDB: joins, other aggregates,<br/>ORDER BY, ACL per row"]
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
`"cache": true` is refused on a `redshift` or `databricks` source (it would
read whole tables through the warehouse for every snapshot); `vgraph
materialize` copies one into a stored graph ([Materialize](#materialize)).
`unity` and `fabric` read the Delta files in place, so they take the local
cache like a `files` source, keyed by each table's pinned Delta version
([virtual graphs, section 13](virtual-graphs.md#13-local-cache)): traversals
then stop reading object storage.

`vgraph create` describes every table and runs the usual checks (key columns
unique and non-null, ACL list types, dangling edges) as `count(*)` statements in
the warehouse.

## Credentials

Never in the mapping, on disk or in the logs. A running server takes them per
virtual graph with `CALL dbms.vgraph.setCredentials(name, {...})` (see
[Online administration](hybrid-graphs.md#online-administration)), held in memory
only; otherwise from the server's environment, as below.

| Kind | `setCredentials` map |
| --- | --- |
| `redshift` | `{user, password}` |
| `databricks`, `unity` | `{token}` or `{client_id, client_secret}`, sent only to that graph's `host`: two graphs may read two workspaces |
| `fabric` | `{tenant_id, client_id, client_secret}` |
| `files` on S3 | `{access_key_id, secret_access_key, session_token?}` |
| `ducklake` | `{pg_password, s3_access_key_id, s3_secret_access_key}` (each part optional) |

Online credentials are tried before the environment's and kept only once the
source opens with them. After a restart they are gone: a graph whose source
needs credentials and does not open from the environment has status
`credentials_required`, and a query on it fails with
`Neo.TransientError.Database.DatabaseUnavailable`, "credentials required for
virtual graph <name>".

Without online credentials:

| Warehouse | How |
| --- | --- |
| Redshift | `PGPASSWORD` together with `PGHOST` (the password goes only to that host; for any other host it is ignored), or a `~/.pgpass` line (`host:port:database:user:password`, mode 0600, or `PGPASSFILE`; read as libpq does). IAM authentication is not supported yet. |
| Databricks | `DATABRICKS_HOST` (the workspace, `https://<host>`: the credentials go only there) and `DATABRICKS_TOKEN` (a personal access token), or OAuth M2M with `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` (a service principal). |

Whoever can write a mapping cannot send these secrets to another host. A
Redshift mapping whose host is not `PGHOST` gets a password only from a
`~/.pgpass` line for that host, and fails to open without one. A Databricks
mapping whose host is not `DATABRICKS_HOST` is refused, so a server process
reads **one Databricks workspace**; several Redshift clusters work through
`~/.pgpass`.

The principal needs read access only: `SELECT` on the tables (Redshift), or
`CAN USE` on the SQL warehouse plus `USE CATALOG`, `USE SCHEMA` and `SELECT`
(Databricks). The warehouse's own grants, row filters and column masks apply to
what Brainwire reads; Brainwire's ACL then applies to every row on top.

Transport: Redshift requires TLS (rustls, Mozilla root certificates) unless the
host is `localhost` or a literal loopback address (`127.0.0.1`); Databricks is
HTTPS under the same rule. A DNS name is never treated as loopback. A rejected
login fails with a client error that names the variable to check, never its
value.

### Credential expiry

Vended storage credentials (Unity Catalog temporary table credentials, the
Fabric/OneLake Entra token) and the Databricks OAuth token expire on **wall-clock
time**, so a host that slept (a laptop lid, a paused VM) does not mistake an
expired credential for a fresh one. When the storage or the warehouse refuses a
read for its credentials, Brainwire gets new ones once and retries the read
once; a second refusal is returned as the error.

## Unity Catalog without a SQL warehouse

Kind `unity` reads a Databricks table's Delta files in place, with no SQL
warehouse running:

```json
{"kind": "unity", "host": "adb-1234567890123456.7.azuredatabricks.net",
 "catalog": "main", "schema": "crm", "tables": {"orders": "orders"}}
```

At open Brainwire asks Unity Catalog for each table's storage location
(`GET /api/2.1/unity-catalog/tables/<full_name>`); each transaction first asks
for temporary credentials (`POST /api/2.1/unity-catalog/temporary-table-credentials`,
operation `READ`) when the current ones are missing or expire within 5 minutes,
then reads the table as a `files` Delta table pinned at its latest version.
`schema` is optional, for `unity` and `databricks` alike: without it every
table is `schema.table`, so one source spans several schemas. Credentials as
for `databricks`; the principal needs `EXTERNAL USE SCHEMA` and
`SELECT`. Only S3 locations (and local paths) are read; Azure and GCS locations
are refused. `region` and `s3` (as in a `files` source) are optional. Without
a region (and without a custom `s3.endpoint`), Brainwire asks S3 for the
bucket's region once (`HEAD https://s3.amazonaws.com/<bucket>`, header
`x-amz-bucket-region`) and remembers it for the life of the process, so a
bucket outside `us-east-1` reads without configuration. A failed lookup is not
remembered and leaves the region unset.

## Microsoft Fabric OneLake

Kind `fabric` reads the Delta tables of a lakehouse or warehouse from OneLake,
with no SQL endpoint:

```json
{"kind": "fabric", "workspace": "sales", "item": "crm.Lakehouse",
 "tables": {"orders": "dbo.orders", "people": "people"}}
```

A table `schema.table` is read at
`abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<item>/Tables/<schema>/<table>`
(`<item>/Tables/<table>` without a schema), pinned per transaction like a
`files` Delta table. Brainwire gets an Entra token for
`https://storage.azure.com/` with the service principal's client credentials
(`setCredentials`, or `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`,
`AZURE_CLIENT_SECRET`) and gets a new one 5 minutes before it expires. Needs
the DuckDB `azure` extension (bundled in the `-virtual` image). Tested against
Azurite (`scripts/lake_it.sh`), not yet against OneLake itself.

## Types

| Warehouse type | Read as |
| --- | --- |
| SMALLINT, INTEGER, BIGINT (Redshift); BYTE, SHORT, INT, LONG (Databricks) | integer |
| REAL, DOUBLE PRECISION; FLOAT, DOUBLE | float, exactly: Redshift sessions set `extra_float_digits = 2` (17 digits for a DOUBLE PRECISION) and a REAL is selected as `CAST(col AS FLOAT8)`, since Redshift prints a REAL with 8 digits and 9 are needed; Databricks sends Arrow. A REAL keeps single precision, as a DuckDB `FLOAT` column reads |
| BOOLEAN | boolean |
| VARCHAR, CHAR, TEXT; STRING | string |
| DECIMAL(p, 0) | integer (usable as a key) |
| DECIMAL(p, s) with s > 0 | float, the double nearest the exact value (precision limit in [virtual graphs](virtual-graphs.md)) |
| DECIMAL with no declared scale (an unconstrained `numeric`) | **refused** when returned or read; cast it in a view |
| DATE, TIMESTAMP, TIMESTAMPTZ; DATE, TIMESTAMP_NTZ, TIMESTAMP | ISO-8601 text, as everywhere; a TIMESTAMPTZ (Redshift) or TIMESTAMP (Databricks) is UTC with a `Z` suffix, as a DuckDB `TIMESTAMPTZ` column reads (Redshift sessions set `timezone = 'UTC'` and `datestyle = 'ISO, MDY'`) |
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

- **Redshift:** one connection per transaction, taken from the [pool](#connection-pool)
  (or opened) on its first warehouse read, with `BEGIN ISOLATION LEVEL REPEATABLE
  READ READ ONLY`. Redshift treats
  every level as its serializable (or snapshot) isolation and takes the snapshot
  at the transaction's first `SELECT`, so every later read sees the same data.
  A statement cancelled by a deadline or a reset aborts the warehouse
  transaction (Redshift has no savepoints); a later read in the same Bolt
  transaction then fails instead of silently reading a new snapshot. A snapshot
  belongs to one Bolt transaction: at its end the connection rolls back, and the
  next transaction begins a new one.
- **Databricks:** the API has no multi-statement transaction. The first read of
  a table in a transaction runs `DESCRIBE HISTORY t LIMIT 1` (the API has no
  multi-statement call, so a statement that needs several tables pins them all at
  once, in parallel, before its first scan, even a table a skipped scan then
  never reads), and every read of it in that transaction is `t VERSION AS OF n`. Only an error meaning "no Delta
  history" (a view: `EXPECT_TABLE_NOT_VIEW`, a non-Delta table) makes it read
  the latest state per statement; any other failure fails the read. `EXPLAIN`
  in the transaction shows the pin, or that there is none. Statements are
  submitted with `wait_timeout: 0s` and polled, so a deadline or a reset
  cancels them within one poll interval (at most 1 s).

## Connection pool

Opening a Redshift connection (TCP, TLS, login, session settings) costs about
100 to 300 ms against a real cluster, so connections are pooled per (host, port,
database, user) and shared by every graph of the process.

- A transaction takes the most recently used idle connection, or opens one (the
  password is read from the environment or `~/.pgpass` at that moment, so a
  rotated password applies to every new connection). It runs `BEGIN ISOLATION
  LEVEL REPEATABLE READ READ ONLY` as before, and at the transaction's end the
  connection rolls back and returns to the pool.
- A connection is closed once it is 30 minutes old, however busy, so a rotated
  password, a removed credential or a changed DNS answer reaches a busy pool too.
- A server that stops answering does not hold a transaction that already has a
  pooled connection: the pooled `BEGIN` and the closing `ROLLBACK` are bounded
  (5 s), and a cancelled or timed-out statement that the server does not answer
  within 1 s is abandoned. An abandoned connection is never pooled, but it is
  closed only when the server answers or the connection breaks, so until then it
  holds one thread and one warehouse session (a dead peer ends it after about
  30 to 60 s through the TCP user timeout, Linux, and keepalive; a server that
  acknowledges but never answers, not before the stall ends). A `BEGIN` that
  fails this way opens a new connection. Opening a new connection is not bounded
  by the query's deadline or a reset: its TCP connect times out after 15 s, but
  the login that follows waits for as long as the server stalls.
- A connection whose statement failed, was cancelled (deadline or reset), or
  that cannot roll back, is closed and never returned. A pooled connection the
  server has closed is dropped when its `BEGIN` fails, and the next one is tried.
- An idle connection is closed after `server.virtual_warehouse_pool_idle_secs`
  (default 60; environment `BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_POOL_IDLE_SECS`).
  The pool keeps at most `server.virtual_warehouse_pool_size` idle connections
  (default 8, **in all across clusters**;
  `BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_POOL_SIZE`); a connection returned beyond
  that is closed, and 0 turns the pool off. An idle time of 0 closes every idle
  connection at the next sweep, which in effect turns the pool off too. The size limits
  idle connections, not concurrent transactions: each open transaction has a
  connection of its own.

```mermaid
flowchart LR
  T[Bolt transaction] -->|first warehouse read| P{idle connection?}
  P -->|yes| B["BEGIN ... REPEATABLE READ"]
  P -->|no| N["connect, SET, BEGIN"]
  N --> Q[reads]
  B --> Q
  Q -->|commit or rollback, no error| R["ROLLBACK, back to the pool"]
  Q -->|error or cancel| X[close]
```

## What is pushed to the warehouse

For each table reference, a `SELECT` of the columns the mapping uses, with:

- `=`, `<>`, `IN (...)`, `IS [NOT] NULL` on numeric and boolean columns;
- `=`, `IN (...)` and `IS [NOT] NULL` on character columns, as a **superset**: a
  warehouse may call more strings equal than DuckDB does (Redshift ignores
  trailing blanks and may compare case-insensitively; Databricks has
  `UTF8_LCASE`), never fewer, and the local re-check keeps the exact ones. A
  string `<>` and string ranges (`<`, `>`) would drop rows, so they are evaluated
  locally, and a string equality is never sent with a `LIMIT`;
- nothing on `SUPER`, `json` or `uuid` columns (they compare by their own rules);
- `<`, `<=`, `>`, `>=` on numeric and boolean columns;
- on an integer column, a float literal only below 2^53 in magnitude: past it DuckDB
  compares in double (2^63-1 and 2^63 are one value) and a warehouse may compare
  exactly, dropping rows DuckDB keeps; such a comparison is filtered locally;
- on a `REAL` column (`FLOAT` on Databricks), an integer only up to 2^24 in
  magnitude: DuckDB compares a `REAL` with an integer in single precision,
  Redshift and Databricks in double, so `weight = 16777217` would drop a
  16777216 row DuckDB keeps; a larger integer is filtered locally. Decimals are
  pushed: one compares in double everywhere, and an `IN` list of them, which
  PostgreSQL casts to single precision, can only match more rows, so it is sent
  as a superset and never with a `LIMIT`. A `DOUBLE PRECISION` (`DOUBLE`) column
  compares in double everywhere and takes any finite value;
- an `entity_id` anchor (`{entity_id: x}`, `entity_id IN $ids`), as an equality
  or an `IN` on the key: for a string key the strings (a superset, like any
  string `IN`), for an integer key the values that are an integer's text (`'7'`,
  not `'007'`), the only ones a key can equal;
- a **semi-join**: once one table of an equality join is fetched, the other is
  restricted to its keys (`IN`), when there are at most 10,000 distinct keys.
  An anchored hop reads only the edges and nodes around the anchor;
- the hybrid bind join's keys, as `IN` lists;
- `LIMIT` (with `SKIP`) when the reference is the only table of the clause and
  nothing else can drop rows (no other filter, grouping, ordering, or ACL filter).

`IN` lists are deduplicated and split into one statement per 10,000 values. On
Databricks a list of up to 256 values is one named parameter per value, a longer
one is a single JSON array parameter
(`array_contains(from_json(:p0, 'array<bigint>'), col)`). Each statement of a
split list keeps only the rows whose value is in its own part by DuckDB's
comparison, so a row a warehouse matches through two parts enters once. On
Redshift values are inlined as literals (the simple query protocol has no
parameters); a predicate with a string that has a backslash or a control
character, a whole `IN` list included, is not pushed and is filtered locally.
Everything else (functions, `STARTS WITH`, string ranges, `OR`, temporal
comparisons) runs locally: the local statement re-applies every filter, so
pushdown only reduces what is fetched.

### Aggregates

An aggregate over **one** table reference (`MATCH (n:Label) RETURN count(n)`, a
grouped count, a sum) is computed by the warehouse, and only the grouped rows
are fetched, when all of this holds:

- the reader has no visibility rule (an unrestricted reader), **or** the source
  is Databricks and the reader's ACL can be pushed exactly: the `allow` column
  is a string array, the reader has no table scope and no deny-all or allow-all
  rule, and has at most 64 principals and document grants (rendered as
  `array_contains(...)`, document grants as `exists(...)`). Over 1M rows with
  half visible, `count(n)` went from 418 to 125 ms and a grouped aggregate from
  415 to 129 ms, and only the grouped rows cross the wire. Any other restricted
  reader keeps the local path: the aggregate runs in DuckDB over the candidate
  rows. On Redshift that is always the case (the ACL is list membership over
  JSON text; it has no exact pushed form);
- every `WHERE` condition is pushed exactly, since nothing re-checks it once the
  aggregate is pushed: `=`, `<>`, ranges and `IN` (at most 10,000 values) on
  integer, float and boolean columns, and `IS [NOT] NULL` on any column the
  warehouse compares like DuckDB (strings included: NULL has no collation); an
  integer column compared with integers only; a `REAL` column compared only with
  values it holds exactly (integers up to 2^24 in magnitude, floats such as
  `2.5`, not `1.1`), stricter than a scan. DuckDB compares a `REAL` with an
  integer in single precision and with a float in double, while PostgreSQL
  casts an `IN` list over a `REAL` to single precision; values exact in single
  precision compare alike either way. A `DOUBLE` column takes any finite value.
  A string `=` or `IN` is pushed as a superset, so it keeps the aggregate local;
- the aggregates are `count(*)`, `count(x)` (any column), `count(DISTINCT x)`
  of an integer or boolean column, `sum` and `avg` of an integer column
  (`DECIMAL(p,0)` included), `min` and `max` of an integer or float column;
  `GROUP BY` keys are plain integer or boolean columns of the table; and the
  aggregates' arguments are plain columns (not expressions);
- no column involved is `SUPER`, `json`, `uuid`, a list or a temporal column.

The results are DuckDB's: `sum` is sent as `sum(CAST(x AS DECIMAL(38,0)))`, so
it never overflows in the warehouse and a sum past `BIGINT` fails with DuckDB's
own error; `avg` of an integer is that exact sum divided by the count, as a
`DOUBLE` (a warehouse's own `avg` of integers may truncate). DuckDB's own `avg`
divides in `long double`: on x86-64 a pushed integer `avg` may differ from it
in the last bit (on AArch64 they are the same). A `REAL` is read
as `FLOAT8` on Redshift. Everything around the aggregates (`coalesce` of an
empty sum to 0, arithmetic, `CASE`, `ORDER BY`, `SKIP`/`LIMIT`, `DISTINCT`, a
`WITH ... WHERE` on them) runs in DuckDB over the grouped rows.

### Joins under an aggregate

An aggregate over an **inner join** of tables of one warehouse
(`MATCH (a:A)-[r:R]->(b:B) RETURN count(r)`, a grouped sum over the join) is
sent as one statement: the warehouse joins, filters and groups by every column
the query reads outside its aggregates, computing partial counts, sums, minimums
and maximums. DuckDB then re-aggregates the grouped rows (it adds the counts and
sums, and takes the minimum of the minimums). See
`docs/design/2026-12-11-warehouse-join-pushdown.md`.

- The join equalities must connect every table, with integer, boolean or string
  columns on both sides. A string equality or filter is sent as a superset and
  checked again locally. Every string group column also groups by its `md5`, so
  `'ok'`, `'OK'` and `'ok '` stay apart under any collation (Redshift ignores
  trailing blanks; a case-insensitive column ignores case).
- `sum` takes integers and `DECIMAL(p,s)` columns (summed exactly as
  `DECIMAL(38,s)`), never `DOUBLE`. `avg` takes integers. A `DISTINCT` aggregate
  reads a group column.
- The same visibility rule as a single table applies: no row ACL on any of the
  tables. Under row ACL the join stays local.

A hybrid graph's link aggregate (`MATCH (o:Order)-[:PLACED_BY]->(c:Client)
RETURN c.id, count(o)`) whose stored side is every node of the label runs its
fragment once, grouped by the link column at the warehouse, and probes each
key's stored nodes. A key with no stored node, or with a node the reader does
not see, counts nothing. A stored side with a filter or an index lookup keeps
the bind join: the stored keys go in batches, and each batch's aggregate runs in
DuckDB.

Kept local on purpose: string `GROUP BY` keys and string `count(DISTINCT)` over
one table, string `min`/`max` (a warehouse orders strings by its collation),
`sum`/`avg` of floats (rounding depends on the order of the additions),
`collect`, left joins (`OPTIONAL MATCH`), and joins with a table that is not in
the warehouse.

`EXPLAIN` shows the local SQL followed by one line per scan,
`-- bw_scan_0 <- SELECT ... FROM ... WHERE ...`, values as placeholders. It
reads nothing from the warehouse, so the semi-join lists, which depend on the
rows fetched, are not shown. A pushed aggregate shows as
`-- bw_scan_0 <- SELECT "flag", count(*) AS "bw:a0" FROM ... GROUP BY "flag"`,
and the local SQL reads `"bw:a0"` instead of counting.

A reader who sees nothing (`deny_all`) sends no statement at all.

## Row cap

A scan that would return more than `server.virtual_warehouse_max_rows` rows
(default 1,000,000; environment `BRAINWIRE_SERVER_VIRTUAL_WAREHOUSE_MAX_ROWS`)
fails with `Neo.ClientError.Statement.ArgumentError`, naming the table and the
setting. Add a selective filter (a key, an anchored start), raise the cap, or
copy the table to files. An aggregate the warehouse computes fetches only its
grouped rows, so the cap bounds the groups, not the table:
`MATCH (n:Label) RETURN count(n)` reads one row. An aggregate kept local (a
restricted reader of a label with ACL columns, a string key) still fetches the
rows it reads. A label with a table-level ACL (mapping constants)
pushes the aggregate for every reader who may see it, and reads nothing for a
reader who may not.

The detailed message names the table and the cap, so it says how many rows
exist. A restricted reader (anyone but an unrestricted principal) gets only
`result too large; add a selective filter`, with the same code; the byte limit
below answers it the same way.

The cap bounds rows, not bytes: a wide table (long strings, `SUPER`) can use
rows × row width per scan. Lower `virtual_warehouse_max_rows` for wide tables.
The bytes of each fetched batch (the text rows or Arrow batches, by their size
in memory, with 16 bytes per cell) are also charged to the query's memory budget
(the `[memory]` budget and its shared pool) before DuckDB copies them: once
for the buffer while it loads, and once each for the staging table and the temp
table they become. The staging and temp tables' charge is released when the
tables are really freed (DuckDB frees a dropped table at the next commit), which
is when the next statement or bind batch of the transaction loads
its scans, or when the transaction ends. A scan the budget refuses fails with the
engine's memory-limit error (`Neo.TransientError.General.MemoryPressure`),
before the row cap if the budget is smaller. A scan also fails once more than
`server.virtual_duckdb_memory_mib` bytes have been downloaded: on Databricks
while its Arrow chunks arrive, and the remaining chunks are not fetched; on
Redshift only once the result has arrived, because the client receives a
statement's rows whole (bytes are the values' text). On Databricks the count is
of the bytes downloaded (the Arrow stream after HTTP decoding): if the Arrow
chunks are compressed, that is the compressed size, and the rows DuckDB holds
can be several times larger. This build does not decode Arrow streams with
compressed buffers (LZ4, ZSTD) and fails on them with an error.

The cap does not apply to `vgraph materialize`, which reads whole tables in
pages ([Materialize](#materialize)).

The cap error is a coarse signal to a restricted reader: it tells them that more
than the cap of rows match their filter, counting rows they cannot see (the scan
runs before the ACL filter). A reader who sees nothing sends no scan.

## Materialize

`vgraph materialize` fills a stored graph from a warehouse mapping and keeps it
current, through the same pipeline as every other source
([virtual graphs, section 11](virtual-graphs.md#11-materialize-into-a-stored-graph)):
bulk first load, upserts, deletes, dangling edges, the state, the marker and
the report.

```sh
brainwire vgraph materialize shop --into shop_copy
```

```mermaid
graph TD
  P["pin the run's snapshot:<br/>Redshift one REPEATABLE READ READ ONLY transaction,<br/>Databricks each table's Delta version"] --> K{change data?}
  K -->|"Databricks, CDF on, rows only since the state"| F["table_changes(t, state version + 1, pinned version)"]
  K -->|"Redshift, or no CDF"| C["copy the mapped columns in pages<br/>into a DuckDB file of the run"]
  F --> M[materialize pipeline: diff, write, state]
  C --> M
```

- **One snapshot per run.** Redshift: the run's reads go through one
  `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY` session (taken from the
  [pool](#connection-pool) or opened), so every table is read at the
  snapshot of the first `SELECT`. Databricks: every mapped table is pinned at
  the start of the run (`DESCRIBE HISTORY t LIMIT 1`), and every read of it is
  `VERSION AS OF` that version; a view (no Delta history) is read at its latest
  state. The run records each table's version and that commit's time in its
  state. The pins are taken one table after another (Delta has no snapshot
  across tables): a writer that commits to two tables between two pins can
  leave an edge dangling for one run, until the next run reads it back.
- **Pages, not the row cap.** A table to read whole is copied, only its mapped
  columns, into a DuckDB database file in the run's scratch directory, page by
  page: a Redshift cursor (`DECLARE ... CURSOR`, `FETCH FORWARD 1000`, the
  maximum a single-node cluster takes), or one Databricks result chunk at a
  time. The process holds one page; the copy is on disk; the run's DuckDB keeps
  the limits of every materialize (`server.virtual_duckdb_memory_mib`, spill),
  and the store side `--bulk-memory`. `server.virtual_warehouse_max_rows` does
  not apply. A page larger than `server.virtual_duckdb_memory_mib` fails. The
  copy is removed at the end of the run.
- **Change detection**, per table in the report (`change_detection`):
  - `databricks_cdf`: when the table has `delta.enableChangeDataFeed = true`,
    the run reads `table_changes(t, v + 1, w)` from the state's version `v` to
    the pinned `w`, only the mapped columns, and applies it as the DuckLake feed
    does: a touched key's row is the last insert or update postimage, or none.
    Only the change rows cross the network. A table whose version did not move
    reads nothing (`"skipped": "no changes"`). It hashes instead, with the
    reason, when the table has no Delta history (a view), the state has no
    version for it, the pinned version is older than the state's, the state's
    version is no longer in the table's history with the same commit time (the
    table was replaced, or its history expired), a commit of the range is not
    one of `WRITE`, `MERGE`, `UPDATE`, `DELETE`, `STREAMING UPDATE`, `COPY INTO`,
    `OPTIMIZE`, `VACUUM START`, `VACUUM END` (a schema change, a replace, a
    restore, a property change; an overwrite that also replaces the schema is
    logged as `WRITE` and goes through the feed, which reads every row it
    rewrote), the feed is not available for the range (not
    enabled from the state's version on, or vacuumed), or a touched key repeats.
  - `hash`: Redshift has no change feed, so each run copies every table and
    compares the key and hash of every row, with the reason in the report. A
    Databricks table hashes for the reasons above.
- **First load and `--full`** copy every table, then go through the bulk loader
  or transactions as for any source.

```json
{"mode": "transactional", "tables": {"Customer": {"upserted": 3, "deleted": 1, "unchanged": 2500, "dangling": 0, "change_detection": "databricks_cdf"}}, "seconds": 1.2}
```

Limits:

- A Redshift run holds one transaction (and its snapshot) for as long as it
  copies, and the cursor's result is materialized on the leader node (Redshift
  bounds the result set size of cursors by node type). A long copy of a large
  table keeps old row versions from being vacuumed meanwhile.
- A Redshift table is copied whole every run, even with nothing changed: the
  network and warehouse cost of a run grows with the tables. A watermark column
  is not supported yet.
- A Databricks table with the change feed still rewrites its state file each
  run it changed (as the DuckLake feed does).
- A warehouse returns rows in no fixed order, so for a key that repeats in a
  table, which row wins can differ between runs (on a DuckDB file it is the
  last row). Keys should be unique, as for every source.
- `table_changes`, `DESCRIBE HISTORY` with commit times, and the operation
  names come from the Databricks documentation; the stand-in is a mock. The
  [live check](#try-it-on-your-redshift--databricks) runs a first load and a
  run with no change on your account.

## How this differs from exporting with UNLOAD

| | Live (this page) | `UNLOAD` / Delta files ([virtual graphs](virtual-graphs.md#sources)) |
| --- | --- | --- |
| Freshness | the warehouse now, one snapshot per transaction | the last export |
| Warehouse compute | every query (a scan per table reference) | only the export |
| Governance | warehouse grants, views, row filters and masks apply | bypassed (files are read directly) |
| Large scans, joins and local aggregates | capped; best for anchored reads (single-table aggregates are pushed and read only their groups) | fast, any size |
| Cache | no | yes |
| `vgraph materialize` | yes ([Materialize](#materialize)); Databricks finds changes through the change data feed, Redshift hashes every row | yes |

## Limits

- Column types are read when the graph opens and kept for the life of the
  process. After a mapped column changes type in the warehouse (a table
  replaced by a full refresh or a rename, a column dropped and added again),
  restart the server or drop and create the graph again: until then the old
  type decides what is pushed (a `DOUBLE` that became a `REAL` would be pushed
  by the `DOUBLE` rules) and how values are read.
- Scan-level pushdown, plus aggregates over one table or an inner join. A join
  without an aggregate, and an aggregate that stays local, fetch their rows.
  Compiling a whole row-returning query to the warehouse's SQL is not done.
- A pushed link or join aggregate fetches all its groups at once: the row cap
  bounds the number of groups. A bind join's key batches bound the memory a
  link aggregate holds; the grouped fragment does not.
- Pushed float `min`/`max`, and pushed float ranges (`WHERE n.x > 5`), assume
  NaN is the greatest value, as in DuckDB, PostgreSQL and Databricks; Redshift's
  NaN ordering is not verified.
- Each Bolt transaction that reads Redshift holds one connection for its whole
  duration (pooled between transactions, not within one).
- `OPTIONAL MATCH` is a left join of a sub-query, which takes no semi-join: its
  side reads whole tables (capped) even from an anchored node.
- Redshift names are matched as written: use the lowercase names Redshift
  stores (it folds unquoted identifiers to lowercase). A three-part name is
  described in the current database only.
- A Redshift result is buffered whole by the client before it can be charged, and
  a Databricks result is charged per fetched part (one statement, or one part of a
  split `IN` list) once it has arrived: the per-scan byte limit (`server.virtual_duckdb_memory_mib`) is what bounds that one buffer.
- No IAM authentication for Redshift. Unity Catalog credential vending (kind
  `unity`) reads S3 locations only; Azure and GCS locations are refused.
- Verified against PostgreSQL 16 standing in for Redshift and a local mock of
  the Databricks API, with Delta versions, history and a change data feed
  (`scripts/warehouse_it.sh`, run in CI), not against a real cluster or
  workspace. Redshift's acceptance of `REPEATABLE READ READ ONLY`,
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
2. Export the credentials in your shell: `PGHOST` and `PGPASSWORD`, or
   `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.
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
   It then checks what the stand-ins cannot: the connection is TLS (any non-loopback
   host), two reads in one transaction return the same rows (a plumbing check
   only: on a table nobody writes it cannot show a snapshot), a string `<>` is
   not pushed, every value of the property round-trips through a pushed
   equality (floats and padded strings), the aggregates the warehouse computes
   (counts, and sum, min and max of a numeric property) equal DuckDB's over the
   fetched rows (a failure of the pushed statement is printed as it is; only the
   local comparison is skipped on a table over the row cap), and a 1 s deadline
   on a full scan returns or fails within about 2 s. Last, with the server
   stopped, it materializes the table into a local stored graph twice: a first
   load, then a run with no change, which must write nothing (each table's
   `change_detection` is printed: `databricks_cdf` when the table has the change
   data feed on).
