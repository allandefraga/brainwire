# Virtual graphs over lakehouse and warehouse tables

A virtual graph is a named, read-only graph whose nodes and relationships are
rows of tables that stay where they are: DuckDB, DuckLake, Parquet and Delta
files, Unity Catalog and Fabric Delta tables, or a live Redshift or Databricks
warehouse. Brainwire translates each Cypher query into one DuckDB SQL
statement, runs it against the source and returns the rows over Bolt. Nothing is copied into a stored graph, so there is no sync to run
and no second copy to keep current.

This is experimental (beta). It is **read-only**, runs **pushdown
queries only** (no local topology index yet). The published image has it since 0.41;
a build from source needs the `virtual-duckdb` feature
([image or build](#1-build-with-virtual-graphs)). Only a standalone server loads them; cluster and replica nodes
do not. Definitions load at start; a running server also creates, replaces and
drops them online with `CALL dbms.vgraph.create/drop` (see
[online administration](hybrid-graphs.md#online-administration)), while the
`vgraph` CLI changes the stored definition and needs a restart. Results stream from DuckDB and are materialised per query within the
query budget. Brainwire never downloads DuckDB extensions at run time. Measured numbers are in section 10; not every target in the
[design](design/2026-12-02-virtual-graphs.md) is measured.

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

Use the published image, `ghcr.io/<owner>/brainwire:<tag>`. It has DuckDB 2.0.1
and the extensions its sources load (`delta`, `httpfs`, `aws`, `azure`,
`ducklake`, `sqlite_scanner`, `postgres_scanner`) in
`/opt/brainwire/duckdb-extensions`, the image's default extension directory:
fetched when the image is built, never at run time. `<tag>-virtual` is the same
image. Up to 0.40 it was a separate one, and the plain `<tag>` had no virtual
graphs.

To build it, no system DuckDB is needed, the `duckdb` crate bundles it:

```sh
cargo build --release -p brainwire-server --features virtual-duckdb --bins
# or the image
docker build --build-arg FEATURES=virtual-duckdb -t brainwire:virtual .
```

Optional settings, in the `[server]` table of the config file or as
`BRAINWIRE_SERVER_VIRTUAL_DUCKDB_*` environment variables:

| Key | Default | Meaning |
| --- | --- | --- |
| `virtual_duckdb_memory_mib` | 1024, at most 1/4 of the container | DuckDB memory limit of each virtual graph, carved out of `[memory] virtual` |
| `virtual_duckdb_spill_mib` | 4096 | Disk each graph's DuckDB may spill to when an operation needs more than its memory; 0 turns spilling off |
| `virtual_duckdb_threads` | 0 | DuckDB threads per graph; 0 is half the cores, at most 8 |
| `virtual_duckdb_extension_dir` | unset | Directory holding extension files |

A DuckLake source needs the `ducklake` extension file (and `sqlite` for a
SQLite catalog) in `virtual_duckdb_extension_dir`. A `files` source needs `delta`
for a Delta table, `httpfs` for any remote path, `aws` for `s3://` paths and
`azure` for Azure paths. Extensions are never installed or autoloaded.

Each virtual graph opens its own DuckDB instance with these limits. Every
instance (an open graph, a cache build) reserves its memory limit from one
shared total, `[memory] virtual` (`BRAINWIRE_MEMORY_VIRTUAL`), when one is set;
the default `0` is no shared total, so N graphs can use N times the limit. When less than the
limit is left an instance gets what remains, at least 64 MiB; below that it
fails with `virtual graph memory exhausted: <held> of <total> MiB
(memory.virtual)`. Closing a graph gives its share back.
A join, sort or aggregate that needs more than the memory limit spills to a
private directory up to `virtual_duckdb_spill_mib` per graph: each source
spills in its own temporary directory under `data_dir/.vgraphs/.spill/serve/`
for the server and `data_dir/.vgraphs/.spill/cli/` for `vgraph status`,
`create` and `materialize`. A source's directory is removed when it closes,
and the server clears `serve/` at startup; it never touches `cli/`, so a
command running beside the server keeps its spill files. Past that cap, or with spilling off, the query fails with the memory
error (`Neo.TransientError.General.MemoryPressure`, message `virtual graph
source out of memory (server.virtual_duckdb_memory_mib)`). A hash join builds
over a whole table, and every thread builds its own part: on tables of
1,000,000 rows with UUID keys, 8 threads without spilling needed more than
4 GiB for a pattern over four relationship types, and ran within 1 GiB with
spilling on.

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

### Sources

```mermaid
graph LR
  F["duckdb: one file<br/>table, schema.table"] --> V[Virtual graph]
  D["duckdb: a directory<br/>file.schema.table"] --> V
  L["ducklake: catalog + data path<br/>pinned snapshot"] --> V
  P["files: Parquet and Delta<br/>local or object storage<br/>pinned file list / version"] --> V
  U["unity / fabric: Delta tables in place<br/>vended or Entra credentials<br/>pinned version"] --> V
  W["redshift / databricks: live<br/>SQL warehouse, filters pushed<br/>one snapshot per transaction"] --> V
```

- **One DuckDB file:** `{"kind":"duckdb","path":"/data/shop.duckdb"}`. Tables
  are `table` or `schema.table`.
- **A directory of DuckDB files:** the same kind with a directory path,
  `{"kind":"duckdb","path":"/data/export"}`. Every `*.duckdb` file in it is
  attached read-only under its file name without the extension, and a table is
  `file.schema.table`. This reads a per-element export (one file per label and
  one per relationship type) in place, with no copy. Files added later are seen
  after a restart.

  ```json
  {"label": "Person", "table": "n_Person.graph.n_Person", "key": ["entity_id"]}
  ```

- **DuckLake:**
  `{"kind":"ducklake","catalog":"sqlite:/data/lake.sqlite","data_path":"/data/lake/","snapshot":"latest"}`
  (`snapshot` is `"latest"`, a version number or a date, see
  [section 14](#14-read-the-past); the latest is resolved once per Bolt
  transaction). The catalog may be a SQLite file (`sqlite:` and its path), a
  DuckDB file (the path alone) or a Postgres database, and the data may be on
  object storage. Keep a SQLite catalog on a disk of the machine or a Docker
  volume: over a folder that Docker Desktop shares from a Mac, each read of it
  is slow.

  ```json
  {"kind": "ducklake", "snapshot": "latest",
   "catalog": "ducklake:postgres:dbname=lake_meta host=db.internal port=5432 user=reader",
   "data_path": "s3://bucket/lake/",
   "s3": {"endpoint": "minio.internal:9000", "url_style": "path", "use_ssl": false}}
  ```

  A Postgres catalog string is a libpq connection string and must not contain a
  password (`password=…` or `user:password@` is refused when the mapping is
  created): set `PGPASSWORD` in the server's environment or use a `.pgpass`
  file. An `s3://` `data_path` is read with the same S3 reader and secret as a
  `files` source (next bullet), so credentials and the optional `s3` block work
  the same way. The snapshot is pinned per transaction and keys the cache as with
  a SQLite catalog; two transactions on different snapshots read different
  rows at the same time.
- **Parquet and Delta files:** a `files` source maps table names to files, read
  in place through DuckDB's own readers, locally or in object storage.

  ```json
  {"kind": "files", "region": "us-east-1",
   "tables": {"customers": {"format": "parquet", "path": "/data/customers"},
              "orders": {"format": "delta", "path": "s3://bucket/lake/orders"}}}
  ```

  A table name is a plain identifier (at most 64 bytes, 1 to 1000 tables) and is
  what `table` in a node or edge refers to. `format` is `parquet` or `delta`.
  `path` is a local path or a URL with the scheme `s3`, `s3a`, `gs`, `gcs`,
  `az`, `azure`, `abfss` or `https`. A Parquet path that is a directory (local)
  or ends with `/` (remote) reads every `*.parquet` under it with Hive
  partitioning (`region=eu/` becomes a `region` column); a path with `*`, `?` or
  `[` is a glob used as given; any other path is one file. `region` is optional
  and goes to the S3 secret. A Delta path and a Parquet directory path cannot
  contain `*`, `?`, `[` or `]` (they are listed with a glob). An `https://` path
  cannot be listed: it must name one Parquet file, with no trailing `/` and no
  glob.

  Credentials are never in the mapping. A remote path makes the source create a
  `credential_chain` secret at open (S3, GCS or Azure by scheme): the
  environment, profile files and instance roles of the server's host decide
  access. The secret refreshes itself (`REFRESH auto`) and is not validated at
  open, so a host without credentials still opens the graph and the error
  appears when a query reads the table. `https://` needs none.

  **S3-compatible stores.** To read from MinIO, Cloudflare R2, Ceph or any other
  S3 API, add an `s3` block to the `files` (or `ducklake`) source:

  ```json
  {"kind": "files", "s3": {"endpoint": "minio.internal:9000", "url_style": "path", "use_ssl": false},
   "tables": {"orders": {"format": "parquet", "path": "s3://bucket/orders/"}}}
  ```

  `endpoint` is `host` or `host:port` only (no scheme, path or user info; a
  value with any of them is refused). `url_style` is `path` (`host/bucket/key`,
  what MinIO and Ceph use by default) or `vhost` (`bucket.host/key`, the AWS
  default). `use_ssl` is `true` by default. `region` may also go in the block. All four fields are optional and
  default to AWS. Credentials stay out of the mapping: the standard AWS
  variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
  `AWS_REGION`), profile files and instance roles of the server's host decide
  access, MinIO included. An `s3` block on a source with no `s3://` path is
  refused.

  Each Bolt transaction reads one snapshot of every table, pinned when it
  begins: a Delta table at its latest version (the highest `_delta_log/*.json`
  file), a Parquet table at the files its listing matched. Files added later are
  seen by the next transaction, not mid-transaction. Pinning costs one listing
  per table per transaction; on a remote path that is one object-store LIST
  call per table per transaction. A Parquet table's file list is inlined into
  each transaction's pinned view, so a table with many thousands of files makes
  every transaction list them and send a long statement; compact small files.

  A Delta version is read once: the first transaction that sees it attaches it
  (DuckDB `ATTACH … (TYPE delta, PIN_SNAPSHOT, VERSION n)`), which replays the
  Delta log and lists every data file, and later transactions on the same
  version reuse that snapshot. If the log cannot be read whole, the transaction
  fails and the next one starts over: no query reads a partial list. A
  version no transaction reads any more is detached once a newer one replaces
  it. Filters are not pushed into the Delta reader (it would replay the log for
  each filtered scan to skip files by their log statistics); Parquet row-group
  statistics still prune. Each scan still opens every data file of the version
  (a HEAD request per file on object storage); the local cache (section 13)
  avoids that. `BRAINWIRE_VIRTUAL_TRACE=1` logs each transaction's credential,
  listing and pin times to the server's stderr.

  **Redshift and Databricks, live.** A `redshift` or `databricks` source reads
  the warehouse itself, one snapshot per transaction, with filters pushed to it:
  see [warehouse sources](warehouse-sources.md). The two paragraphs below read
  exports instead.

  **Redshift.** Export each mapped table with
  `UNLOAD ('SELECT …') TO 's3://bucket/customers/' IAM_ROLE '…' FORMAT PARQUET`,
  then map those prefixes as `parquet` tables (the path ends with `/`).
  Consistency is that of the export: the graph reads what the last `UNLOAD`
  wrote. What UNLOAD writes, and how it is read:

  | UNLOAD writes | Mapped as |
  | --- | --- |
  | `<prefix><slice>_part_<part>.parquet`, such as `0000_part_00.parquet`, `0001_part_00.parquet` (`TO 's3://b/orders/'`) | a folder path ending with `/`: every `*.parquet` under it |
  | `s3://b/orders_0000_part_00.parquet` (`TO 's3://b/orders_'`) | a glob path: `s3://b/orders_*.parquet` |
  | `<prefix>manifest` (`MANIFEST`) | ignored (not `*.parquet`) |
  | `region=eu/0000_part_00.parquet` (`PARTITION BY (region)`) | the folder path; `region` becomes a column; the null partition `region=__HIVE_DEFAULT_PARTITION__` reads as NULL |

  | Redshift type | Parquet column read | Result in a property |
  | --- | --- | --- |
  | SMALLINT, INTEGER, BIGINT | integers | integer |
  | BOOLEAN | boolean | boolean |
  | VARCHAR, CHAR | UTF-8 string | string |
  | TIMESTAMP, TIMESTAMPTZ | timestamp, microseconds | ISO-8601 text (`2024-03-03T12:00:00.5`); UNLOAD writes no zone for TIMESTAMPTZ, so it is read as written |
  | DATE | date | ISO-8601 text |
  | REAL, DOUBLE PRECISION | float | float |
  | DECIMAL(p, s) with s > 0 | decimal | float, the double nearest the exact decimal (see below) |
  | DECIMAL(p, 0) | decimal | integer (usable as a key) |
  | SUPER | JSON text (string) | string |

  Do not start a prefix with `_` or `.`: Redshift Spectrum and DuckDB treat such
  files as hidden. `UNLOAD` files from the same prefix written by a later run are
  seen by the next transaction, not mid-transaction.

  **Databricks.** A Delta table is read directly from its storage location by
  DuckDB's Delta reader, with no SQL warehouse compute. Storage credentials come from the
  host's credential chain. Point `path` at the table's storage root (the folder
  that holds `_delta_log/`), not at a Unity Catalog name; to name the table in
  Unity Catalog instead, use kind `unity`.

  | Delta feature | Status |
  | --- | --- |
  | Partitioned table (partition columns are columns) | verified |
  | Many commits and a checkpoint | verified |
  | Schema evolution (a column added by a later commit; NULL for older rows) | verified |
  | `DELETE` that rewrites files | verified |
  | Deletion vectors (inline) | verified: the deleted row is not returned |
  | Column mapping mode `name` | verified |
  | Version pinning per transaction | verified: a commit written mid-transaction is not seen |
  | Column mapping mode `id`, row tracking, type widening, liquid clustering, path-based deletion vector files | not verified |
  | Unity Catalog tables with a vended credential | use kind `unity` (see [warehouse sources](warehouse-sources.md#unity-catalog-without-a-sql-warehouse)); a `files` source reads the storage path with the host's credentials |
  | Reader features the bundled `delta` extension does not handle | the read fails with the extension's error, never with partial rows (not tested per feature) |

  **Verified against.** Every row of the tables above marked verified, the
  Parquet and Delta reads, the DuckLake catalog on Postgres, snapshot pinning,
  the cache and `vgraph materialize` were run on every CI build against a MinIO
  container (path-style S3, plain HTTP) and a PostgreSQL 16 container
  (`scripts/lake_it.sh`), with synthetic data. They were **not** run against
  AWS S3, a Redshift cluster or a Databricks workspace, so the following come
  from vendor documentation and the S3 protocol, not from a run: the exact
  Parquet types a Redshift cluster writes (the UNLOAD documentation names the
  files and the partition layout but lists no type mapping, so the type table
  above is what DuckDB does with those Parquet logical types), IAM roles and
  instance profiles, AWS virtual-hosted URLs and regional endpoints, SSE-KMS
  encrypted objects, and Delta tables written by Databricks (the deletion vector
  fixture is a commit written by hand to the Delta protocol, because the Python
  Delta writer does not produce them).

  **Extensions.** `files` with Delta or remote paths and `ducklake` load DuckDB
  extensions from one directory and never download them at run time. Install the
  ones the source needs with DuckDB 2.0.1 (the version the server embeds) into
  a directory and point the server at it:

  ```sh
  python -m pip install duckdb==2.0.1
  python - <<'PY'
  import duckdb
  c = duckdb.connect()
  c.execute("SET extension_directory='/opt/brainwire/duckdb-extensions'")
  # delta + httpfs + aws: files sources; ducklake + sqlite_scanner / postgres_scanner: ducklake
  c.execute("INSTALL delta; INSTALL httpfs; INSTALL aws; INSTALL ducklake;"
            " INSTALL sqlite_scanner; INSTALL postgres_scanner")
  PY
  export BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR=/opt/brainwire/duckdb-extensions
  ```

  The same key is `server.virtual_duckdb_extension_dir` in the config file. The
  files end up in `<dir>/v2.0.1/<platform>/<name>.duckdb_extension`. A source
  with no directory configured is refused with an error naming the key and the
  files it needs: `files` needs `httpfs` (and `aws`, `azure` for those schemes)
  for remote paths and `delta` for Delta tables; `ducklake` needs `ducklake`, the
  catalog's own extension (`sqlite_scanner` or `postgres_scanner`) and, for an
  `s3://` data path, `httpfs` and `aws`. The CI job `virtual` does exactly this.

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
relationship. A `DECIMAL(p, s)` with `s > 0`, in any source, reads as a float:
the stored engine has no decimal type. The value is the double nearest the
exact decimal, so up to 15 significant digits come back unchanged and wider
values round (`DECIMAL(38, 2)` past `9999999999999.99`); `sum` and `avg` run
in DuckDB on the exact decimals before that rounding. Cast to text in the
source when every digit matters. Dates and timestamps are ISO-8601 strings everywhere, as in a
stored graph: comparisons, `STARTS WITH`, `toLower`, keys and `entity_id` all
see the text a query returns (`2024-03-05`, `2024-03-05T01:02:03.5`; a
`TIMESTAMPTZ` is UTC with a `Z` suffix, `2024-03-04T23:02:03Z`).

A graph with `"governed": true` must declare `acl` for every label; an
ungoverned graph must declare none (see [permissions](#6-permissions)). Each
`acl` field but `document_id` is a column name or a constant the same for every
row, `{"const": ...}` (a list of strings; a string for `source_table`).

### Draft it from the source

> **Experimental.** Names and limits may still change.

`vgraph draft` reads the tables and prints a first mapping, with the reasons on
stderr. It creates nothing.

```sh
brainwire vgraph draft /data/shop.duckdb > shop.json
brainwire vgraph draft ducklake:/data/lake.ducklake --data-path /data/lake > lake.json
brainwire vgraph draft source.json > files.json   # any duckdb, ducklake or files "source" object
```

```mermaid
flowchart LR
  T["tables and columns"] --> K["keys: declared, or named<br/>like one and unique"]
  K --> N["links: declared, or named<br/>after a table or its key"]
  N --> C["values looked up<br/>in that table"]
  C --> M["mapping JSON"]
  C --> W["reason and confidence<br/>of each link"]
```

```text
high confidence: (:Order)-[:CUSTOMER]->(:Customer) by orders(customer_id): it is named after the table; 100 of 100 values are there
left out imported_notes(customer_id) -> customers: it is named after the table, but only 0 of 50 values are there
undecided tasks(owner_id): its values are all keys of employees, customers; no name says which
```

- **Confidence.** `high`: a declared foreign key, or a clear name whose values are
  (nearly) all there. `medium`: a partial name, or a text column whose every value
  is a key of one table only. `low`: some values are missing, or there are none to
  check. Under half of them present, the link is left out.
- A table without a declared key takes a unique column that is named like one,
  then any unique one, then a pair of identifiers. A table whose key is just two
  links becomes a relationship; one without a key is skipped.
- Columns with names like a secret (`password`, `token`, `api_key`) are never read
  nor mapped, and no value is printed. The name is all it goes by: check the rest.
- The graph is not `governed`: readers under row permissions see nothing of it
  until you map the [access columns](#6-permissions).
- It is a proposal. Integers match any table numbered from one, so a link nobody
  named (`owner_id`) is listed as undecided, not drawn. Above 1 million rows the
  values are checked on a sample; keys never are.

## 3. Create and check

```sh
brainwire vgraph create shop --mapping shop.json
# or, from DDL plus its companion JSON:
brainwire vgraph create shop --ddl shop.sql --mapping shop-companion.json
brainwire vgraph list
brainwire vgraph show shop
brainwire vgraph status shop --json
brainwire vgraph drop shop
```

`create` validates the source: column types, unique keys, ACL list columns. A
key that repeats refuses the mapping, with the table and columns in the message.
It then reports two kinds of rows that are not part of the graph, neither of
them an error:

- `rows_without_key`, per label and relationship type: rows with a NULL in any
  key column. Such a row is no node (or no relationship): no query, count,
  aggregate, local cache or `materialize` run returns it, also when it appears
  after `create`, because every read asks the source for `key IS NOT NULL`.
- `dangling_edges`, per relationship type: edge rows whose source or target is
  NULL or matches no node.

```json
{"dangling_edges": {"PLACED_BY": 12}, "rows": {"customers": 800, "orders": 9120}, "rows_without_key": {"Customer": 0, "Order": 3, "PLACED_BY": 3}, "snapshot": null}
```

`rows` counts the rows with a whole key. Relative source paths (the DuckDB file, a
DuckLake catalog file and a local data path) are resolved against the directory
`create` runs in and stored as absolute paths. Definitions are stored in
`data_dir/.vgraphs/`; a virtual graph and a stored graph cannot share a name
(`db create` and `vgraph create` both refuse). Restart the server after the CLI's
`create` or `drop`, or change a running server with
`CALL dbms.vgraph.create(name, mappingJson)` and `dbms.vgraph.drop(name)`
(instance admins; [online administration](hybrid-graphs.md#online-administration)).

`list` prints each graph's source kind, `governed` and `cache` flags and
counts without opening any source; `show` prints one JSON document, `{"mapping": ..., "status": ...}`: the stored
mapping (with absolute source paths) and the status of its source. It exits with
status 1 when the source failed, like `status`. `password=` values and the
password in a `scheme://user:password@host` URL are shown as `***`.

`status` opens every source and prints its counts. It exits with status 1 when
any source failed to open or check (the JSON array is still printed), and prints
`no virtual graphs defined` when there are none.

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

returns one row with the columns `tier`, `source`, `snapshot`, `sql` and
`cache`, for example `pushdown`, `duckdb`, null,
`SELECT "n0"."name" AS "c0" FROM "customers" AS "n0" WHERE ("n0"."id" IS NOT NULL)`
and `false`. `cache` is `true` when the transaction reads the local cache
(section 13). For a restricted reader `snapshot` and `cache` are null and the SQL names no
version, because a write to rows it may not read changes them too.

## 6. Permissions

An unrestricted reader sees every row. For a restricted reader (a static
`node_visibility` policy or delegated `brainwire_visibility` claims) every node
goes through the stored graph's `NodeAcl` rule, compiled into a SQL predicate
over the ACL list columns (`list_has_any`, `list_has_all`), so DuckDB filters
rows vectorized inside the scan; returned nodes are checked again in Rust.
Readers with document grants use a function that runs the Rust rule. A
property test compares the predicate with the Rust rule on random ACLs and
readers. Counts and
aggregates are computed after the filter, and a relationship is visible only
when both endpoints are.

- On a **governed** graph the rule reads each row's ACL columns. A row whose
  `allow` is NULL has no ACL metadata and is invisible to restricted readers.
- An **ungoverned** graph has no ACL columns at all, so, like a stored node
  without ACL metadata, every row is invisible to restricted readers. Use it for
  data that only unrestricted principals read.

### Table-level ACL (constants)

A table whose grants apply to the whole table (a federated warehouse table)
needs no ACL column: declare the values in the mapping. Fields mix freely; an
absent optional field is empty.

```json
"acl": {"allow": {"const": ["group:i:analysts", "user:i:ana@x.com", "connector:i"]},
        "deny": {"const": []},
        "connector_ids": {"const": ["i"]},
        "sources": {"const": ["fed/orders"]}}
```

- A constant `[]` is an empty list, never NULL: `allow: {"const": []}` with
  `connector_ids` is visible to a reader whose open connectors cover them, and
  hidden from every other restricted reader. (A NULL `allow` column hides the
  row from every restricted reader.)
- Constants are checked at `create` like stored ACL metadata: at most 5000
  non-empty strings of at most 256 bytes each.
- When **every** field of a label is a constant, the rule is decided once per
  query, at plan time. A reader it hides gets no row of the label and nothing
  is read: no scan, no warehouse statement, no error or row-cap message about
  the table, so neither its existence nor its size reaches the reader. A reader
  it shows reads the label exactly as an unrestricted reader: no per-row
  filter, so aggregates, `LIMIT` and key lookups are pushed to a warehouse the
  same way (`MATCH (o:Order) RETURN count(o)` reads one row). A relationship
  stays visible only when both of its ends are.
- When some fields are columns, the constants are the same literal on every
  row of the per-row filter.
- `vgraph materialize` copies the constants into each stored node's ACL, merged
  with any column field, as it copies column ACLs; they are part of each row's
  hash, so a changed constant rewrites every node's ACL on the next run.

See [node ACL](node-acl.md).

## 7. Supported Cypher

| Supported | Refused (`NotSupported`) |
| --- | --- |
| Fixed-length `MATCH`: directed, undirected, untyped (`-[r]-`, `-[r]->`) and multi-type (`[:A\|B]`) relationships; unlabeled nodes (`MATCH (n)`) | Variable-length relationships, path variables |
| `OPTIONAL MATCH`, `WHERE`, `WITH`, `RETURN` | Multi-label nodes (`(n:A:B)`), label tests on a value |
| `count`, `sum`, `avg`, `min`, `max`, `collect`, `stDev`, `stDevP` of values (lists and maps too for `collect`), `DISTINCT` | Other aggregates (for example `percentileCont`); a node or relationship used as a value (`collect(n)`, `n IN [...]`, `coalesce(n, m)`, `size(n)`, `toString(n)`) |
| `ORDER BY`, `SKIP`, `LIMIT`, `UNION`, `UNION ALL`, `CASE`, `UNWIND` | `EXISTS`, `reduce` |
| List and map values (section 7.1): `[a, b]`, `{k: v}`, `n{.a, .*, k: v}`, `collect`, `size`, `head`, `last`, `tail`, `range`, `l[i]`, `l[a..b]`, `+`, `x IN l`, `[x IN l WHERE … \| …]`, `all`/`any`/`none`/`single` | Comparing or ordering lists and maps, a map's keys (`m.k`), iterating or indexing by an expression a list whose items differ in type |
| `toLower`, `toUpper` (also `lower`, `upper`), `trim`, `ltrim`, `rtrim`, `replace`, `substring`, `left`, `right`, `split`, `size`, `coalesce`, `abs`, `round` (one or two arguments), `ceil`, `floor`, `sign`, `sqrt`, `toString`, `toInteger`, `toFloat`, `toBoolean`, `nullIf`, `isEmpty`, `labels`, `type`, `elementId` | Regex `=~`, `id()`, writes, `CALL` (except the discovery procedures below), any other function (for example `exp`, `log`) |
| `keys(n)` and `keys(r)`: the non-null properties sorted by name, the key columns included, without `entity_id` or `acl_*`; `=`, `<>`, `IS NULL` and `IS NOT NULL` between nodes (or relationships), also union-typed and from an `OPTIONAL MATCH` (null when one side is absent); a node against a relationship or a value is never equal, as in a stored graph | Ordering nodes or relationships (`<`, `>`), `keys()` of a value |
| `labels(n)` in all its common forms: `labels(n)`, `'X' IN labels(n)`, `labels(n)[k]` (negative or out of range gives null), `size(labels(n))`, `any/all/none/single(v IN labels(n) WHERE ...)` | A property whose source type differs across the labels a variable can take |

Each node has exactly one label, so `labels(n)` is a one-element list.

### 7.1 Lists and maps

A list whose items share one type is a DuckDB `LIST`; every list operation
works on it. A list whose items differ in type (`[name, count]`) is a DuckDB
`STRUCT` with one field per position, because a DuckDB list has one item type
and would convert the items. It can be returned, collected, passed through
`WITH`, sized, and read at a literal position (`l[0]`, `head`, `last`, `tail`);
iterating it, unwinding it or indexing it by an expression is refused. A map is
a `STRUCT` too, its keys encoded so that `a` and `A` stay apart. Both read back
as Bolt lists and maps.

The values follow the stored engine: `collect` skips nulls and is `[]` over no
rows; an index counts from 0 (negative from the end) and is null out of range;
a slice clamps its bounds; `range` is inclusive and refuses a null or zero step;
`x IN l` is null when it finds no match but `l` holds a null; a quantifier is
null when no item decides it; `n{.*}` holds the non-null properties without
`entity_id` or `acl_*`, and `n{.missing}` holds `missing: null`. `UNWIND` of a
null or empty list gives no row, and of a value that is not a list one row.
`collect` right after a `WITH … ORDER BY` keeps that order (DuckDB's own
aggregate order is not stable at scale); `collect(DISTINCT x)` then keeps each
value's first place.

Refused, with a hint: `=` or `<` between lists or maps (DuckDB counts a null
item as known), `ORDER BY` a list or map, `m.k` on a map value, `+` between
lists of different item types (DuckDB would convert them), and the list
operations above over a list whose item type is unknown.

The string functions count characters (code points) as the stored engine does,
and a negative `substring`, `left` or `right` bound fails with the same
error. A date or timestamp column reads as ISO-8601 text, so
`substring(o.placed_at, 0, 7)` is its month (`2024-03`) and `left(o.placed_at,
10)` its day. The temporal functions of the
stored engine (`date()`, `datetime()`, truncation, `.year`) are not available on a
virtual graph. A WHERE conjunct that
calls one of these functions is evaluated locally, never in a warehouse.

The numeric functions also answer as the stored engine: `round`, `ceil`,
`floor` and `sqrt` return a float (an integer argument too), `round(x)` rounds
half up (`round(-2.5)` is `-2.0`), `round(x, precision)` rounds the decimal
half away from zero (`round(0.15, 1)` is `0.2`) and refuses a negative
precision, `sqrt` of a negative number is NaN and `sign` returns an integer (0
for NaN). They apply over aggregates too: `round(sum(g.valor) * 100) / 100`.

`stDev` and `stDevP` of fewer than two values (one for `stDevP`) are `0.0`,
as on a stored graph. `toBoolean` takes a boolean, an integer (non-zero is
true) or a string (trimmed `true`/`false` in any case, other text null).

A refusal fails with `Neo.ClientError.Statement.NotSupported` and the message
`unsupported on a virtual graph: <construct>; <what to do instead>`. The hint
names the supported rewrite when there is one (`write each hop as its own
pattern`, `use STARTS WITH, ENDS WITH or CONTAINS`) and otherwise suggests SQL
on the source tables, which is also the advice for large or other aggregates
and for a result or scan over the memory or row caps. The construct is one of:

| Construct | Example |
| --- | --- |
| `variable-length relationship` | `(a)-[:KNOWS*1..2]->(b)` |
| `path variable` | `p = (a)-->(b)` |
| `multiple labels` | `(n:A:B)`, `n:A:B` |
| `label test on a value` | a label test on anything but a node variable (an expression or a scalar variable) |
| `node or relationship used as a value` | `collect(n)`, `n IN [...]`, `coalesce(n, m)`, `size(n)`, `toString(n)` |
| `ordering of nodes or relationships` | `a < b` between nodes |
| `keys() of a value` | `keys(x)` where `x` is not a node or relationship |
| `property access on a value` | a property of an expression, or a key of a map value (`m.k`) |
| `property with different types across labels` | `n.code` on a union where `code` is an integer for one label and a string for another |
| `ambiguous pattern (too many table combinations)` | see below |
| `variable outside the pattern in OPTIONAL MATCH` | `OPTIONAL MATCH (x:B) WHERE x.name = a.name` with `a` from an earlier `MATCH` |
| `EXISTS`, `reduce`, `regular expression`, `id()`, `CALL` | the construct itself (`EXISTS`: also a pattern predicate) |
| `function <name>` | `function round` for `round(x)` |
| `aggregate function` | `percentileDisc(x, 0.5)` |
| `list of values of different types` | `UNWIND [n.name, n.age] AS x`, a quantifier or comprehension over such a list |
| `index or slice` | `[n.name, 1][i]` (an expression into mixed items), an index on a map |
| `comparison of lists or maps`, `ordering of lists or maps` | `[a] = [b]`, `ORDER BY collect(x)` |
| `list or map arithmetic` | `[1] + [1.5]`, `{a: 1} + 1` |
| `map projection of a value` | `x{.a}` where `x` is not a node or relationship |
| `mixed-type arithmetic` | `n.name + 1` |
| `RETURN without MATCH`, `WITH without MATCH` | `RETURN 1` |
| `UNION of differently shaped results` | a `UNION` whose parts return different shapes in the same column (a node and a value, or nodes of different labels) |

A write fails with the same code and `virtual graphs are read-only`.

How patterns resolve:

- A node with no label takes the label that the typed relationships around it
  allow, when only one label fits.
- An undirected typed relationship tries both directions and drops the one the
  known labels rule out. A self-loop is returned once.
- A pattern that is still ambiguous (an untyped or multi-type relationship, or
  a node with no label and no constraint) expands into a `UNION ALL` of every
  table combination that fits. Each row carries its own label or type, so
  `labels(n)` and `type(r)` give the right value row by row.
- A label or type the mapping does not declare matches nothing, as in a stored
  graph. In `[:A|B]` the declared alternatives still match.
- A clause may expand into at most 64 table combinations, and one query may
  reference at most 150 tables across all its unions. Beyond that the query is
  refused with `ambiguous pattern (too many table combinations)`. Name a label
  or a type to narrow it.

## 8. Discovery procedures

Database tools usually start by asking for the schema. These read-only calls
work on a virtual graph and answer from the mapping, with the same columns and
errors as a stored graph:

`CALL dbms.components()`, `CALL db.labels()`, `CALL db.relationshipTypes()`,
`CALL db.propertyKeys()`, `CALL db.schema()`, `CALL db.indexes()`,
`CALL db.showIndexes()` and `SHOW INDEXES`. `CALL db.memory()` reports the
server's query memory pool, which virtual queries share with stored ones; as on
a stored graph, only instance administrators may call it. `CALL db.changes(...)`
lists what changed between two snapshots of a DuckLake ([section
15](#15-what-changed)).

A virtual graph has no indexes, so the index calls return no rows. A graph
reading expression inside a procedure call is refused. Every other `CALL` is
refused. The calls run under the same per-query memory limit and timeout as
any other query and fail with the same memory and timeout errors as on a
stored graph.

To answer them, the server keeps one shared catalog host per process at
`<data_dir>/.vgraphs/.catalog-host` (mode 0700). It is wiped the first time it
is used after the server starts, so it holds nothing between runs.

## 9. Use from Python, agents and the terminal

The Python client, the context API and the MCP server read a virtual graph like
a stored one; writes fail with `NotSupported`.

```python
from brainwire import connect
from brainwire.context import ContextClient

with connect("bolt://127.0.0.1:7687", "shop", auth=("reader", token)) as graph:
    print(graph.run_cypher("MATCH (c:Customer) RETURN count(c) AS n"))
    print(ContextClient(graph).neighbors("Customer", "42", "ORDERED", "Product"))
```

```sh
brainwire-mcp --database shop --auth-file reader.json   # Python 3.11 or newer
brainwire shell --connect 127.0.0.1:7687 --graph shop  # ontology, memory, indexes, graph
```

The offline overview (`brainwire shell --overview`) opens local stores only; it
lists stored graphs and points a virtual graph name at `--connect`.

## 10. Plan for resource limits

Use `EXPLAIN` to see which filters run at the source. Check the configured
DuckDB memory, temporary disk allowance and query deadline before running a
large join. See [warehouse limits](warehouse-sources.md#row-cap).

## 11. Materialize into a stored graph

When a stored copy is wanted (topology index, writes, stored-graph features), the
same mapping can fill one. The first run writes every row; each later run writes
only the keys whose content changed.

The first load into a graph that holds no node of a mapped label goes through the
store's **bulk loader** instead of transactions: the rows are encoded into the same
keys and values a transaction would write (records, adjacency in both directions,
primary keys, ACLs, scalar index entries), sorted in bounded memory into RocksDB SST
files, ingested, and published as one commit. Later runs, `--full` and recovery
after a stopped run use transactions.

```mermaid
graph TD
  S[Source tables, one pinned snapshot] -->|key + content hash per row, COPY| C[Current Parquet per table]
  P[Previous Parquet per table] --> J[Join inside DuckDB]
  C --> J
  J -->|unchanged| U[Counted, never leaves DuckDB]
  J -->|new or changed keys| F[One streaming scan of those rows]
  F -->|first load: sorted SST files, one commit| G[Stored graph]
  F -->|later runs: batches of one transaction| G
  J -->|key gone or edge moved| D[Delete node or relationship]
  G --> W[Current replaces previous, remove the marker]
```

```sh
brainwire vgraph materialize shop --into shop_copy
brainwire vgraph materialize shop --into shop_copy --full --batch-size 5000
brainwire vgraph materialize shop --into shop_copy --no-bulk --bulk-memory 1GiB
brainwire vgraph materialize shop --into shop_copy --no-feed
```

The server must be stopped: the command opens the target store exclusively, like
`brainwire db`. As an offline batch job it opens the store with a 1 GiB block
cache and 256 MiB of memtables unless `memory.cache` / `memory.memtables` are set
in the config file or environment. `--into` is created with the virtual graph's ontology when it
does not exist; it cannot be a virtual graph name. `--batch-size` is rows per
store transaction (1 to 100000, default 2000). The report is pretty JSON on
stdout:

```json
{"mode": "transactional", "tables": {"Customer": {"upserted": 2, "deleted": 1, "unchanged": 1, "dangling": 0, "change_detection": "ducklake_feed"}}, "seconds": 0.4}
```

`mode` is `bulk` for a first load through the bulk loader and `transactional`
otherwise. `--no-bulk` forces transactions. `--bulk-memory` (default `1GiB`) is
the loader's budget, for a load of any size: past it, rows are written to disk as
sorted runs, and merged at the end (see
[memory and disk](online-bulk-load.md#any-size-in-bounded-memory)). The loader
declines, and the run starts over through transactions with the reason in
`bulk_fallback`, when a mapped label declares a full-text index, when the store keeps
a request ledger or is a quorum store, or when a mapped label already holds nodes. Nothing is written before it
declines.

**Bulk load details.** Node ids are the ones the store's allocator would hand out
for the same rows in the same order, and the id counters move past them in the
publishing commit, so later writes never reuse an id. The rows of a key that repeats in the
source are merged in order, as consecutive transactions would (last write
wins). Rows spill as sorted SST files into `bulk-load.tmp/` inside the store and are
merged there into files that do not overlap;
RocksDB ingests the files of a family in one call and the commit sequence advances once. The
publish needs the store to itself, so no reader or writer of the same process is
open across it. A load that stops before the ingest leaves the store unchanged;
its scratch files are removed at the next open. During the ingest the store
holds a `bulk_load_pending_v1` column family with the load's node id ranges;
the publishing commit deletes that record. Older binaries refuse to open the
store while the family exists. The next open of this version drops it: when the
record is still there, it first deletes exactly the keys of those ranges, and
when it is gone (the commit landed) it touches no data. After any failure in
the publish, the process stops writing to the store until it is reopened. The
store is then as before the run, and the materialize marker makes the next run
reconcile.

**Finding the changes.** A first load, `--full` and a reconciling run read every
row. A later run finds the changed keys one of four ways, named per table in the
report as `change_detection`:

```mermaid
graph TD
  R[Run with a state of its own] --> K{Source}
  K -->|DuckLake| F["ducklake_feed: change rows between the state's snapshot and the run's"]
  K -->|DuckDB file or directory| P{"File fingerprint as recorded?"}
  P -->|yes| U["file_fingerprint: the state is kept, nothing is read"]
  P -->|no| H["hash: key and hash of every row"]
  K -->|Parquet, Delta| H
  K -->|Redshift| H
  K -->|Databricks| D["databricks_cdf: table_changes between the state's Delta version and the pinned one"]
  D -->|"no CDF, vacuumed, schema change or replace, version not the state's, repeated key"| H
  F -->|"catalog change, snapshot or table not the same, mapping or version changed, repeated key"| H
```

- `ducklake_feed`: the state records the DuckLake snapshot it was built from. The
  run reads `ducklake_table_changes` from the next snapshot to its pinned one, per
  table, and applies it to the state: a touched key's row now is the inserted or
  updated row of the last snapshot that touched it, or none (deleted, or its key
  changed). Only the touched rows are hashed and read in full. A table with no
  change rows keeps its state (`"skipped": "no changes"`). The state also records
  that snapshot's time and schema version and each mapped table's `table_uuid`.
  The run hashes instead, with the reason in each table's `reason`, when the state
  has no snapshot; the snapshot is no longer in the catalog (expired) or has
  another time or schema version (the catalog was rebuilt or restored, which
  reuses ids); a snapshot of the range is missing (expired); a mapped table has
  another `table_uuid` (dropped and created again, or renamed and replaced); a
  snapshot in the range did more than insert and delete rows (a table created,
  altered or dropped, a compaction, inlined data flushed to files); the mapping or
  the Brainwire or DuckDB version changed (by version number: two builds of the
  same version count as one); or a mapped column is named
  `snapshot_id`, `rowid` or `change_type`. A table whose touched keys repeat in the
  source is hashed alone. Files added with `ducklake_add_data_files` are fed like
  inserts; DuckLake does not see a later change to such a file made outside it,
  and neither does the feed.
- `file_fingerprint`: the state records each DuckDB file's device, inode, size,
  modification and status-change times and a SHA-256 of its first 12 KiB (the
  main header and both database headers, whose checkpoint counter changes at
  every checkpoint). A table whose file has the same fingerprint keeps its state
  (`"skipped": "file unchanged"`); in a directory only the tables of a changed
  file are hashed. DuckDB writes a commit to the write-ahead log first, so a file
  with a `.wal` next to it is always hashed. A file rewritten with the same bytes
  is hashed (its status-change time differs) and writes nothing; a file whose
  modification time was set back is hashed as well, since the status-change time
  cannot be set back. A file is always hashed when one of its views may read more
  than the file: anything but a table or view of the same file or a CTE (a file
  path such as `FROM 'orders.parquet'`, a table function, a table macro, the
  catalog schemas, another database), a `CURRENT_*` value, or a function DuckDB
  does not declare `CONSISTENT` (`now`, `random`, a macro). A view over the file's
  own tables with ordinary functions does not stop the skip. A view whose rows are
  not fixed by its tables (`USING SAMPLE` without `REPEATABLE`, `LIMIT` without
  `ORDER BY`) is not detected: a skipped run keeps the rows the last hashing run
  read. Not on Windows: there every run hashes.
- `databricks_cdf`: a Databricks table with the change data feed on reads
  `table_changes` from the state's pinned Delta version to the run's, and applies
  it as `ducklake_feed` does ([warehouse sources](warehouse-sources.md#materialize),
  with the cases that hash instead).
- `hash`: the key and hash of every source row, compared inside DuckDB (below).
  `--no-feed` forces it for every table. The tests compare the stored graph of both
  ways, every column family, after inserts, updates, deletes, key changes, moved
  and dangling edges, repeated commits, schema changes, compactions, rebuilt and
  expired catalogs, rewritten files and views; that is evidence for those cases,
  not a proof for every change. A Parquet or Delta source is always hashed, and so
  is a Redshift source (it has no change feed).

A warehouse source (Redshift, Databricks) reads one snapshot per run (Redshift one
`REPEATABLE READ READ ONLY` transaction, Databricks every table pinned with
`VERSION AS OF` at the start) and copies the tables it reads whole into a DuckDB
file of the run, in pages, before the steps below; the live row cap does not
apply ([warehouse sources](warehouse-sources.md#materialize)).

An edge table whose own rows did not change is still recomputed when a node label
at one of its ends gained or lost keys: rows that become dangling are deleted,
and rows that stop dangling are read back from the source. In a run that does not
reconcile, the rows that take a new id (new keys, moved relationships) reach the
store first, in key order and then source order, so both ways allocate the same
ids when keys are unique; updates follow in source order. A key that repeats in
the source keeps its last row, as in a first load.

Per label and relationship type: `upserted` rows written, `deleted` removed,
`unchanged` skipped by hash, `dangling` edge rows whose source or target is not a
current row (not written, and removed if an earlier run wrote them).

**State.** Hashes are kept in `data_dir/.vgraphs/materialized/<virtual>@<target>/`,
one Parquet file per mapped table, named in hex (`key, hash, source, target`; directory 0700,
files 0600), a second file per edge table with its dangling rows, and `source.json`
(the mapping, the DuckLake snapshot with its time, schema version and table uuids,
the DuckDB file fingerprints, and the Brainwire and DuckDB versions the state was
built from). A state written by an older version has no `source.json`: its next run
hashes every table once. The comparison runs inside the source's DuckDB, in the run's pinned
transaction: the current keys and hashes of each table are written to a new
Parquet file, joined with the previous one, and only new, changed and gone keys
reach the process; full rows are read in one streaming scan per table, never per
batch. Edge rows whose endpoints are not current node keys are found by a join
against the node files. The new files replace the old ones only after every
batch of the run committed. Before the first commit a run creates
`<state>.inprogress`; it removes it after the new state is in place. Each run
also stores a random token in the state and, in its last transaction, in the
target store. A run that finds the marker (a previous run stopped after
writing), or a token that differs from the target's (the target was recreated
or restored from an older copy), reconciles the whole graph, like `--full`: its
previous state is read from the graph itself, so it rewrites every row and
deletes mapped-label nodes and mapped-type relationships the source no longer
has. Two runs refuse, since the graph has data materialize did not write: a
first run (no state) into a graph that already holds nodes of a mapped label,
and a run whose mapping gained a label that already holds nodes. Rerun with
`--full` to take it over. Source keys must be unique per table: duplicate keys
are rewritten every run, last write wins. Change detection uses DuckDB's
`hash()`, so a DuckDB upgrade rewrites every row once. The state takes disk: about 45 MB per
million node rows and 145 MB per million edge rows, plus the same again while a
run writes the next state.

The bulk loader stages sorted runs on disk and works in its bulk-memory budget
whatever the number of rows. Budget for DuckDB, RocksDB and
the temporary files on the same host when planning a materialization.

**Guarantees.**

- Identity equals the virtual graph's: `entity_id` of a node and `edge_key` of a
  relationship are the values the virtual graph returns.
- Properties convert as the virtual graph converts them; a source value that
  becomes NULL removes the property (and an ACL that becomes NULL removes the
  stored ACL).
- Dangling edges are counted and removed, never fatal.
- A run that stops part way converges on the next run.

**Limits.**

- Offline only: stop the server while it runs, then restart to serve the copy.
- Materialize owns the mapped labels and relationship types of the target. A
  run always deletes the keys its previous state owned and the source no longer
  has; `--full`, recovery from the marker and a token mismatch reconcile the
  mapped labels and types against the source, deleting any stored node or
  `edge_key` relationship of them that the source lacks.
- A table the change feed touched, or whose DuckDB file changed, still rewrites
  its whole state file and joins it with the last one, so that part of a run
  grows with the table, not with the change. A DuckDB file changed by one row is
  hashed whole. A Parquet, Delta or Redshift source, and a DuckLake range with a
  schema change or a compaction, hash every row; a Redshift run also copies every
  table it reads through the network.
- The change feed assumes keys are unique, like the hash comparison: a run that
  sees a touched key repeat hashes that table instead.

## 12. Limits

One part of a query (between `UNION`s) holds at most 1000 clauses, 128 comma-separated
patterns and 64 relationships; a larger one is refused before it is planned.

- Pushdown only: multi-hop patterns run as SQL joins, with no topology index
  and no cost guard yet. The local cache (section 13) makes those joins prune by
  sorted row groups; it is not an adjacency index.
- A `UNION ALL` expansion (section 7) is bounded by 64 table combinations per
  clause and 150 table references per query, but a large result can still reach
  the DuckDB memory limit and fail with the memory error.
- Each `RUN` streams from DuckDB in pages of 1,000 rows, so a result of any
  size is read with up to two pages in memory; the time waiting for the client
  is not counted toward the query timeout, but time the server spends computing
  the next page while the client is idle is. DuckDB's own memory is per graph
  and spills to disk up to a cap (see section 1).
- A restricted reader's principals are written into the SQL as a literal list
  in every vertex reference (up to four times each), so a reader with
  thousands of principals makes every query's SQL, and its planning, larger
  and slower.
- Each distinct node or relationship a result returns keeps an identity entry
  (about 64 bytes plus its key) until the result ends, and these count toward
  the per-query memory limit: a result returning more distinct entities than the
  limit allows fails with the memory error instead of growing the server.
- Graphs are loaded at server start (or created online); the source must be a
  DuckDB file, a directory of DuckDB files, a DuckLake catalog, Parquet and
  Delta files (`files`), Unity Catalog (`unity`) or Fabric OneLake (`fabric`)
  Delta tables, or a live Redshift or Databricks connection
  ([warehouse sources](warehouse-sources.md)). Iceberg is not implemented.
- On a hybrid graph, a stored node reached from several virtual sources (for
  example `MATCH (o:Order)-->(c:Customer)<--(t:Ticket) RETURN count(DISTINCT c)`)
  reads each source's link keys once, grouped at the source, and intersects
  them in memory (`SemiJoin` in `EXPLAIN`) when the query reads only the stored
  node and match counts. The key sets count toward the per-query memory limit
  and do not spill. See
  [the design](design/2026-12-11-warehouse-join-pushdown.md).
- No freshness modes: one snapshot is pinned per Bolt transaction.
- Only a standalone server loads virtual graphs; cluster and replica nodes do
  not.
- Integer arithmetic follows Neo4j: division and modulo by zero fail with
  `ArithmeticError` (`/ by zero`), `x % -1` is 0 even for the minimum integer,
  and a `sum` over any integer column (unsigned included) fails on overflow.
- `RETURN DISTINCT` with `ORDER BY` on something not returned (for example
  `RETURN DISTINCT c ORDER BY c.name`) is refused; order by a returned value.
- `vgraph create` does not check that an edge's endpoint columns have the same
  type as the key they reference; a mismatch matches nothing or fails at query
  time.
- Verification: `crates/server/tests/virtual_differential.py` loads the same
  data into stored graphs and compares a governed and an ungoverned virtual
  graph with them for three readers (CI job `virtual`), on three fixtures: one
  file, a per-type table layout, and the same layout as a directory of files.
  The design's performance targets have not been measured.

## 13. Local cache

Opt in per graph with `"cache": true` at the top of the mapping (or of the
companion JSON of the DDL form); the default is `false`.

```json
{"version": "1", "source": {"kind": "duckdb", "path": "/data/export"}, "cache": true, "nodes": [...]}
```

### Why

A pattern anchored on one node,
`MATCH (e:Usuario {entity_id: $a})-[r1]-(m)-[r2]-(x) RETURN m, r2, x LIMIT 51`,
over 4 labels and 4 relationship types of 1,000,000 rows each (UUID keys) in
DuckDB files, costs about 98 ms: every table reference is a full scan with a
filter (about 14 ms each at 2 threads), because the source files are unsorted
and have no index. The same SQL over local copies of the same tables, each node
table sorted by its key and each edge table stored twice (sorted by its source
columns and by its target columns), with DuckDB `ROW_GROUP_SIZE 4096`, reading
the copy sorted by the joined endpoint, returns identical rows in about 15 ms:
DuckDB's join filters skip row groups by their min/max. 16,384-row groups gave
20.6 ms and 2,048 gave 18.1 ms (with a slower build); a sorted Parquet copy gave
604 ms (no pruning across the join, metadata read again), so the cache is a
DuckDB file. Building the 12 copies of 8M rows took 6.5 s. Through the server
over Bolt (release build, median of 15), the same query went from 102 ms to
17 ms with the cache, and from 126 ms to 26 ms for a restricted reader, with
identical rows; the cache of those 8 tables took 1.9 GB. The cache also keeps
a remote source (object storage, an exported warehouse) off the network for
traversals.

### What is copied

```mermaid
graph LR
  S[(Source tables)] -->|"mapped columns,<br/>ORDER BY key"| N["n:&lt;table&gt;"]
  S -->|"ORDER BY source columns"| ES["s:&lt;TYPE&gt;:&lt;table&gt;"]
  S -->|"ORDER BY target columns"| ET["t:&lt;TYPE&gt;:&lt;table&gt;"]
  N & ES & ET --> F["bwcache_&lt;n&gt;.duckdb<br/>4,096-row groups"]
```

One DuckDB file per build under `data_dir/.vgraphs/.cache/<graph>/` (directory
0700, files 0600):

- each node table: its mapped columns (key, properties, ACL columns, document
  id column) sorted by the key;
- each edge table: its mapped columns (key, source and target columns,
  properties) twice, once sorted by the source columns and once by the target
  columns.

Table names come from the mapped name, with `/` for its dots (`n:`, `s:<TYPE>:`,
`t:<TYPE>:` prefixes). Temporal columns are copied as they are. The disk taken
is about the size of the mapped columns, edges twice.

A node reference reads its node copy. An edge in a hop reads the copy sorted by
the endpoint the join starts from (an incoming hop reads the copy by target);
everywhere else, including an undirected hop over a self-typed edge, the copy by
source. The ACL filter and the temporal conversion apply as on the source.

### Snapshot rule

A transaction reads the cache only when it was built from exactly the snapshot
the transaction reads:

| Source | Cache key |
| --- | --- |
| `duckdb` (file or directory) | fixed until restart (files added later are seen after a restart), one build at start |
| `ducklake` | the transaction's pinned snapshot id |
| `files` | the transaction's pinned Delta versions, and each pinned Parquet file's path, size and modification time (read from the listing or a stat at `begin`, never the file's contents): a file overwritten under the same name is a new key |
| `unity`, `fabric` | as `files`: each table's pinned Delta version. The build gets the serving instance's current vended secrets (Unity table credentials, the Entra token) in memory, never on disk |
| `redshift`, `databricks` | refused: the cache would copy whole tables through the warehouse at every snapshot |

```mermaid
sequenceDiagram
  participant T as Transaction
  participant C as Cache
  participant B as Build
  T->>C: begin (key K)
  alt ready cache built at K
    C-->>T: read the cache (EXPLAIN cache: true)
  else no cache or another key
    C-->>T: read the source (EXPLAIN cache: false)
    C->>B: build at K (one at a time; the latest request waits)
    B-->>C: attach read-only as bwcache_n
  end
```

When the key differs, or no cache is ready, the transaction reads the source as
before and a rebuild for its key starts in the background. One build runs per
graph at a time; a request during a build is remembered (the latest key only)
and runs after it. Across graphs, builds take turns: one runs at a time in the
whole server. A failed build (an error or a panic) is logged with the graph
name and reads stay on the source; the same key is built again only 30 seconds
later, on a new request, while a different key builds at once. A build runs in its own in-memory
DuckDB with the source's memory, thread, spill and extension settings, reads the
source read-only at the key's snapshot, and writes a file in a private (0700)
temporary directory that is checkpointed, made 0600 and renamed into place; the serving instance attaches it read-only
as `bwcache_<n>`. A transaction holds the generation it started with until it
ends, so a rebuild never changes what an open transaction reads; a generation
neither current nor held is detached and its file deleted (a refused detach
is retried at each later swap and at shutdown). Server start deletes
every cache file and builds again: the cache is derived data.

### Limits

- A build reads every mapped table in full; until it finishes, reads go to the
  source. A source that changes often (a DuckLake catalog written every few
  seconds, a Parquet directory with steady appends) rebuilds as often and may
  rarely be served from the cache.
- Cache builds run one at a time across the server: graphs that need a build
  at once (every cached graph at start) wait their turn, and each reads the
  source until its own build is done.
- A running build uses its own DuckDB with the graph's memory and spill caps,
  beside the serving instance, so while it runs that graph can use twice
  `virtual_duckdb_memory_mib` and twice `virtual_duckdb_spill_mib`.
- `vgraph materialize` and `vgraph create` read the source; only the serving
  process builds and reads the cache.
- The cache wins on queries anchored on a key (lookups, pages, traversals) and
  can be slower than the source on restricted scans over whole tables (a label
  count 34 ms against 17 ms on 1,000,000 rows), because it uses small row groups.
- A Parquet file rewritten under the same name while a build reads it can
  leave new rows under the old key; a Parquet source pinned by file name reads
  the new rows too, so reads stay consistent with the source.
- A graph whose `files` tables include an `https://` path cannot set
  `"cache": true`: an https server need not send `Last-Modified`, so a file
  replaced under the same URL could not be told apart. The mapping is refused.

## 14. Read the past

> **Experimental.** Names and limits may still change.

A DuckLake keeps a snapshot of every commit, so a virtual graph over one can
answer as it was at a version or at a date. Nothing is copied: DuckDB reads the
tables at that snapshot.

```mermaid
flowchart LR
  D["date or version"] --> R["snapshot in force<br/>at that instant"]
  R --> S["every table read<br/>at that snapshot"]
  S --> A["Cypher answer"]
  N["reader's access now"] -. "restricted readers:<br/>allowed then and now" .-> A
```

**For one transaction**, send `brainwire_snapshot` in the transaction metadata,
from any Neo4j driver:

```python
from neo4j import GraphDatabase

with GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("reader", token)) as driver:
    with driver.session(database="lake") as session:
        with session.begin_transaction(metadata={"brainwire_snapshot": "2026-12-01"}) as tx:
            print(tx.run("MATCH (c:Customer) RETURN count(c) AS n").single()["n"])
```

**For a graph**, fix it in the definition, for example to keep the state of a
closed quarter under its own name: `"snapshot": 41` or
`"snapshot": "2026-10-01T00:00:00-03:00"`. The version of a date is found when
the graph opens. A fixed graph refuses `brainwire_snapshot`.

- A date is an instant: `2026-12-01` is its midnight in UTC, and a time without a
  zone is UTC. The snapshot read is the last one committed at or before it.
- A version that never existed or was expired, a date before the oldest snapshot
  or in the future, and a source that keeps no snapshots are refused with the
  reason. So is a date whose snapshot cannot be known because the ones after the
  last kept were expired.
- The mapping is the one of today. A table that did not exist yet, or a mapped
  column with another name then, is refused by name; the other labels answer.
- The [local cache](#13-local-cache) serves only the snapshot it was built from,
  so a transaction that chooses another one reads the lake.

**Permissions.** A restricted reader sees a node only when its row lets them in
**both at the snapshot read and now**, so the past never returns what was taken
away since, and a node deleted since is hidden from them. A label whose access
is all [constants](#table-level-acl-constants) has one answer for the whole
table: a reader it lets in sees its deleted rows too. The same rule holds for a
graph fixed by its definition. They choose a snapshot by date only, because
version numbers count every commit, and refusals do not name versions to them.
Unrestricted readers see the snapshot as it was.

## 15. What changed

> **Experimental.** Names and limits may still change. The call compares the mapped tables whole,
> so its cost follows their size, not the number of changes.

`CALL db.changes(from[, to[, limit]])` lists the nodes and relationships added,
changed and removed between two snapshots of a DuckLake, each a version or a date
as in [section 14](#14-read-the-past). It answers "what changed this week?"
without a history table.

```cypher
CALL db.changes('2026-12-21', '2026-12-28')
YIELD change, kind, type, key, properties
RETURN type, change, count(*) AS n ORDER BY n DESC
```

```mermaid
flowchart LR
  A["graph at from<br/>as this reader reads it"] --> D["compared by key<br/>inside DuckDB"]
  B["graph at to<br/>as this reader reads it"] --> D
  D --> R["added, changed, removed"]
```

| Column | Value |
| --- | --- |
| `change` | `added`, `changed` or `removed` |
| `kind` | `node` or `relationship` |
| `type` | the label or relationship type |
| `key` | the element's `entity_id` |
| `properties` | for `changed`, the names of the properties that differ, with `startNode` and `endNode` when a relationship moved; never their values |
| `total` | how many changes there are, listed or not |

- `to` defaults to the snapshot the transaction reads, and `limit` to 1,000 (at
  most 100,000). Rows come by kind, type, key and change. Read `total` to know
  whether the list is whole.
- The two ends are compared: a value changed and changed back is not listed. A
  relationship is there only while both its nodes are, so removing a node removes
  its relationships.
- A mapped column renamed in between is the same property. One added in between
  counts as a change where it holds a value. A table that did not exist yet
  gives only added elements. A table that had another name is refused.
- Only the two ends must still be in the lake; snapshots in between may be expired.
- The mapped tables are read whole at both ends, whatever changed: about a second
  for a million rows. Ask once and keep the answer rather than poll.
- After `YIELD`, only `WHERE`, `WITH` and `RETURN` may follow. To read the
  elements, match the keys in a second query.

**Permissions.** The list is exactly the difference between the two graphs the
reader could read at those snapshots under the rule of section 14: access then
and now. Hidden records are in neither, so they appear nowhere, `total`
included. Two consequences for a restricted reader: a node they were given
access to in between is `added`, and one deleted since is not listed at all,
because nothing is left to say whether they may still know of it. Removals from a
table whose access is constant are listed. An unrestricted reader gets every
removal.
