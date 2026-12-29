# Send a query result to DuckDB, DuckLake, Arrow or Parquet

`brainwire.lake` takes the result of a read-only Cypher query (or a `CALL algo...`)
to a table you own. Install the extra once: `python -m pip install '.[lake]'`
(adds `duckdb` and `pyarrow`; they are loaded only when you use this module).

```mermaid
flowchart LR
  G[(Brainwire graph)] -- "Cypher, read-only, in batches" --> A[Arrow batches]
  A --> T[DuckDB or DuckLake table]
  A --> P[Parquet file]
  T -- SQL join --> S[your SQL]
```

The result is never held whole in memory: rows arrive in batches of `batch_rows`
(default 10,000) and go straight on.

## Copy and paste

```python
import duckdb
from brainwire import connect, lake

con = duckdb.connect("report.duckdb")          # or a DuckLake you attached
q = "MATCH (c:Customer) RETURN c.entity_id AS id, c.name AS name, c.segment AS segment"

with connect("bolt://127.0.0.1:7687", "demo", auth=None) as graph:
    lake.to_table(graph, q, con, "customers")                          # replace
    lake.to_table(graph, q, con, "customers", mode="append")           # add rows
    lake.to_table(graph, q, con, "customers", mode="merge", key="id")  # update + insert
    lake.to_parquet(graph, q, "customers.parquet")
    reader = lake.to_arrow(graph, q)                                   # pyarrow.RecordBatchReader
```

For a DuckLake table, load the extension, attach it and name the table with its
catalog: `lake.to_table(graph, q, con, ("lake", "main", "customers"))`.

## Tables

| Mode | What it does |
|---|---|
| `replace` (default) | The table gets exactly the result. |
| `append` | Adds the rows; the table is created if it is missing. |
| `merge` | Needs `key=` (a column or a list). Updates rows that changed, inserts new ones. With `delete_missing=True` it also deletes the rows the result no longer has. |

- **One transaction.** If anything fails midway (the query, a value that does not fit),
  the old table stays as it was. If your connection is already in a transaction, the
  write joins it: nothing is committed or rolled back for you.
- **A merge with no change writes nothing**, not even a new DuckLake snapshot. A second
  identical run is free.
- **Keys.** A `NULL` or a repeated key in the result is refused before anything changes.
- **Names** are quoted for you. Pass a table as a name, or as a `(catalog, schema, name)` tuple.

## Types

Column types come from the first batch: integers, floats, booleans, strings, dates,
times, datetimes, durations (without months), lists and maps. A later value that does
not fit raises an error; nothing is converted silently. A column that is `NULL` in the
whole first batch has no type: pass `schema=` (a `pyarrow.Schema`) to set the types.

A node, relationship or path cannot be a column. Return its properties
(`RETURN n.name AS name`).

**Nothing is lost in silence.** A map with a key the type does not have, and a time or duration
with nanoseconds, raise an error: pass `schema=`, or return `toString()` of the time.

**Zero rows.** The result then has no values to take types from. Pass `schema=`, or
write to a table that exists (`append`, `merge`, or `replace`, which keeps its column
types). Without either, you get an error that says so.

## Join the graph with lake tables in SQL

```python
lake.cypher_table(graph, con, "people", "MATCH (c:Customer) RETURN c.entity_id AS cid, c.segment AS segment")
con.sql("SELECT p.segment, sum(o.amount) FROM people p JOIN lake.main.orders o USING (cid) GROUP BY 1")
```

`cypher_table` copies the result into a temporary table of that connection **when you
call it**. SQL queries do not read the graph again; call it again to refresh. The table
goes away when the connection closes.

## Permissions

The result holds only what the login of your client may read. **The table you write no
longer carries the graph's permissions: whoever can read the table sees all of it.**
Write to a place that has the access you want, or export with a login that sees only
what the readers of the table may see. See [node visibility](node-acl.md).
