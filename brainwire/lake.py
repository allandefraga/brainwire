"""Take the result of a read-only Cypher query to Arrow, Parquet, DuckDB and DuckLake.

Needs the ``lake`` extra (``duckdb`` and ``pyarrow``), imported only when used.
The result holds what the client's own login may read; a table written from it
no longer carries the graph's permissions.
"""
import os
import uuid
from contextlib import contextmanager, suppress
from datetime import timedelta
from itertools import islice

from .client import _server_errors


def _need(name):
    try:
        return __import__(name)
    except ImportError:
        raise ImportError(f"{name} is needed here: pip install 'brainwire[lake]'") from None


def _py(v):
    """Python value Arrow can take; a node, relationship or path is refused."""
    if v is None or isinstance(v, (bool, int, float, str, bytes)):
        return v
    if type(v) in (list, tuple):  # neo4j's Duration is a tuple too
        return [_py(x) for x in v]
    if isinstance(v, dict):
        return {k: _py(x) for k, x in v.items()}
    from neo4j.graph import Node, Path, Relationship
    from neo4j.time import Date, DateTime, Duration, Time
    if isinstance(v, (Node, Relationship, Path)):
        raise ValueError("a node, relationship or path cannot be a column: "
                         "return its properties, e.g. RETURN n.name AS name")
    if isinstance(v, (DateTime, Time, Duration)) and (
            v.nanoseconds if isinstance(v, Duration) else v.nanosecond) % 1000:
        raise ValueError("a time has nanoseconds, which would be lost: return toString() of it")
    if isinstance(v, (Date, DateTime, Time)):
        return v.to_native()
    if isinstance(v, Duration):
        if v.months:
            raise ValueError("a duration with months has no fixed length: return days or seconds")
        return timedelta(days=v.days, seconds=v.seconds, microseconds=v.nanoseconds // 1000)
    return v  # Arrow reports what it cannot take


def _loses(v, kind):
    """A key of map ``v`` that the Arrow type ``kind`` has no place for: Arrow would drop it."""
    from pyarrow import types
    if types.is_struct(kind) and isinstance(v, dict):
        places = {f.name: f.type for f in kind}
        return next((lost for k, x in v.items()
                     if (lost := _loses(x, places[k]) if k in places else k) is not None), None)
    if isinstance(v, list) and types.is_nested(kind) and hasattr(kind, "value_type"):
        return next((lost for x in v if (lost := _loses(x, kind.value_type)) is not None), None)
    return None


def _rows(client, query, parameters):
    """Yield the column names, then each row; one read-only session, closed at the end."""
    session = client.driver.session(database=client.database, fetch_size=1000,
                                    default_access_mode="READ")
    try:
        result = _server_errors(session.run)(query, dict(parameters or {}))
        yield result.keys()
        it = iter(result)
        fetch = _server_errors(lambda: next(it).values())
        while True:
            try:
                yield fetch()
            except StopIteration:
                break
        _server_errors(result.consume)()
    finally:
        session.close()


def _reader(client, query, parameters, batch_rows, schema, fallback=None):
    pa = _need("pyarrow")
    if type(batch_rows) is not int or batch_rows <= 0:
        raise ValueError("batch_rows must be a positive integer")
    src = _rows(client, query, parameters)
    names = next(src)

    def chunk():
        rows = list(islice(src, batch_rows))
        return [[_py(v) for v in col] for col in zip(*rows)] if rows else None

    first = chunk()
    if schema is None and first is None and fallback is not None:
        schema = fallback(names)
    if schema is None:
        if first is None:
            raise ValueError("the query returned no rows, so the column types are unknown: "
                             "pass schema= (a pyarrow.Schema)")
        schema = pa.schema([(n, pa.array(c).type) for n, c in zip(names, first)])
    elif list(schema.names) != list(names):
        raise ValueError(f"schema columns {list(schema.names)} differ from the query's {list(names)}")

    def batches(cols):
        while cols:
            arrays = []
            for field, col in zip(schema, cols):
                try:
                    if pa.types.is_nested(field.type) and (lost := _loses(col, pa.list_(field.type))):
                        raise pa.ArrowInvalid(f"the map key {lost!r} is not in the type")
                    arrays.append(pa.array(col, type=field.type))
                except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError) as error:
                    raise ValueError(
                        f"column {field.name!r}: a value does not fit {field.type} "
                        f"(types come from the first batch; pass schema= to set them): {error}"
                    ) from None
            yield pa.RecordBatch.from_arrays(arrays, schema=schema)
            cols = chunk()

    return pa.RecordBatchReader.from_batches(schema, batches(first))


def to_arrow(client, query, parameters=None, *, batch_rows=10_000, schema=None):
    """Return a ``pyarrow.RecordBatchReader`` that streams the result in batches.

    Column types come from the first batch unless ``schema`` (a ``pyarrow.Schema``)
    is given; a later value that does not fit raises ``ValueError``. A result
    with no rows needs ``schema``.
    """
    return _reader(client, query, parameters, batch_rows, schema)


def to_parquet(client, query, path, parameters=None, *, batch_rows=10_000, schema=None):
    """Write the result to a Parquet file; a reader sees the old file or the whole new one."""
    _need("pyarrow")
    import pyarrow.parquet as pq
    reader = to_arrow(client, query, parameters, batch_rows=batch_rows, schema=schema)
    tmp = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        with pq.ParquetWriter(tmp, reader.schema) as writer:
            for batch in reader:
                writer.write_batch(batch)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def _q(name):
    return '"' + name.replace('"', '""') + '"'


def _name(table):
    parts = [table] if isinstance(table, str) else list(table)
    if not 1 <= len(parts) <= 3 or not all(isinstance(p, str) and p for p in parts):
        raise ValueError("table is a name or a (catalog, schema, name) tuple of names")
    return parts


@contextmanager
def _transaction(con):
    """One transaction; inside the caller's own, join it and leave commit and rollback to them."""
    # Outside a transaction every statement is its own, so the id changes between two calls.
    txid = lambda: con.execute("SELECT current_transaction_id()").fetchall()[0][0]
    own = txid() != txid()
    if own:
        con.execute("BEGIN")
    try:
        yield
    except BaseException:
        if own:
            con.execute("ROLLBACK")
        raise
    if own:
        con.execute("COMMIT")


@contextmanager
def _registered(con, reader):
    name = "_bw_" + uuid.uuid4().hex
    con.register(name, reader)
    try:
        yield _q(name)
    finally:
        with suppress(Exception):  # inside an aborted transaction of the caller this fails
            con.unregister(name)


def _table_schema(con, parts):
    pad = [None] * (3 - len(parts)) + parts
    found = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_catalog = "
        "coalesce(?, current_database()) AND table_schema = coalesce(?, current_schema()) "
        "AND table_name = ?", pad).fetchall()[0][0]
    if not found:
        return None
    return con.sql(f"SELECT * FROM {'.'.join(map(_q, parts))} LIMIT 0").to_arrow_table().schema


def to_table(client, query, connection, table, *, mode="replace", key=None, delete_missing=False,
             parameters=None, schema=None, batch_rows=10_000):
    """Write the result to a DuckDB or attached DuckLake table, in one transaction.

    ``mode``: ``replace`` (new content, same name), ``append``, or ``merge`` (needs
    ``key``, a column name or a list: update changed rows, insert new ones, and with
    ``delete_missing=True`` delete the rows the result no longer has; with nothing to
    change, nothing is written). ``table`` is a name or a ``(catalog, schema, name)``
    tuple. A failure leaves the table as it was. Inside a transaction of your own,
    this joins it: nothing is committed or rolled back here. With no rows and no
    ``schema``, an existing table gives the types.
    """
    if mode not in ("replace", "append", "merge"):
        raise ValueError("mode must be 'replace', 'append' or 'merge'")
    keys = [key] if isinstance(key, str) else list(key or [])
    if (mode == "merge") != bool(keys):
        raise ValueError("key is for mode='merge' and mode='merge' needs a key")
    parts = _name(table)
    full = ".".join(map(_q, parts))
    existing = _table_schema(connection, parts)

    def fallback(names):
        if existing is None or not set(names) <= set(existing.names):
            return None
        return _need("pyarrow").schema([existing.field(n) for n in names])

    reader = _reader(client, query, parameters, batch_rows, schema, fallback)
    cols = reader.schema.names
    if missing := [k for k in keys if k not in cols]:
        raise ValueError(f"key columns {missing} are not in the result")
    with _registered(connection, reader) as src, _transaction(connection):
        run = connection.execute
        if mode == "merge":
            _merge(connection, full, src, cols, keys, delete_missing, existing is None)
        elif existing is None or mode == "replace":
            run(f"CREATE OR REPLACE TABLE {full} AS SELECT * FROM {src}")
        else:
            run(f"INSERT INTO {full} BY NAME SELECT * FROM {src}")


def _merge(con, full, src, cols, keys, delete_missing, new):
    run = con.execute
    stage = _q("_bw_stage_" + uuid.uuid4().hex)
    run(f"CREATE TEMP TABLE {stage} AS SELECT * FROM {src}")
    try:
        on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in keys)
        if run(f"SELECT count(*) FROM {stage} WHERE " + " OR ".join(f"{_q(k)} IS NULL" for k in keys)).fetchall()[0][0]:
            raise ValueError("the result has a NULL in the key: merge needs a value in every key column")
        group = ", ".join(map(_q, keys))
        if run(f"SELECT count(*) FROM (SELECT 1 FROM {stage} GROUP BY {group} HAVING count(*) > 1)").fetchall()[0][0]:
            raise ValueError("the result has the same key more than once: merge needs one row per key")
        if new:
            run(f"CREATE TABLE {full} AS SELECT * FROM {stage}")
            return
        rest = [c for c in cols if c not in keys]
        changed = " OR ".join(f"t.{_q(c)} IS DISTINCT FROM s.{_q(c)}" for c in rest) or "false"
        sets = ", ".join(f"{_q(c)} = s.{_q(c)}" for c in rest)
        count = lambda sql: run(f"SELECT count(*) {sql}").fetchall()[0][0]
        # Each statement runs only when it has rows, so an unchanged result writes nothing.
        if delete_missing and count(f"FROM {full} t WHERE NOT EXISTS (SELECT 1 FROM {stage} s WHERE {on})"):
            run(f"DELETE FROM {full} AS t WHERE NOT EXISTS (SELECT 1 FROM {stage} s WHERE {on})")
        if rest and count(f"FROM {full} t JOIN {stage} s ON {on} WHERE {changed}"):
            run(f"UPDATE {full} AS t SET {sets} FROM {stage} s WHERE {on} AND ({changed})")
        if count(f"FROM {stage} s WHERE NOT EXISTS (SELECT 1 FROM {full} t WHERE {on})"):
            run(f"INSERT INTO {full} BY NAME SELECT s.* FROM {stage} s "
                f"WHERE NOT EXISTS (SELECT 1 FROM {full} t WHERE {on})")
    finally:
        run(f"DROP TABLE IF EXISTS {stage}")


def cypher_table(client, connection, name, query, parameters=None, *, schema=None, batch_rows=10_000):
    """Copy the result into a TEMP table of this DuckDB connection, to join it in SQL.

    It is a copy taken now: SQL queries do not read the graph again. Call it again
    to refresh (it replaces the table). The table goes away with the connection.
    """
    reader = _reader(client, query, parameters, batch_rows, schema)
    with _registered(connection, reader) as src:
        connection.execute(f"CREATE OR REPLACE TEMP TABLE {_q(name)} AS SELECT * FROM {src}")
