"""A local stand-in for the Databricks SQL Statement Execution API, for scripts/warehouse_it.sh.

It executes the statements it receives on DuckDB (tables copied from a DuckDB file into schema
`shop`, each table versioned like a Delta table), answers ARROW_STREAM + EXTERNAL_LINKS with
chunk links it serves itself, and JSON_ARRAY + INLINE for small statements. Every statement is
PENDING when submitted, so clients must poll. It checks the bearer token (and that chunk
downloads carry none), answers OAuth M2M token requests, and supports cancel and FAILED states.

    python scripts/databricks_mock.py --source oracle.duckdb --port 0 --port-file p.txt

Control endpoints (tests only): POST /mock/config {"delay_ms": n} keeps new statements RUNNING
for n ms, and {"drop": {"/oidc/v1/token": n, "/api/2.0/sql/statements": n}} closes the next n
connections of that path without a reply (a transport error, as a peer closing a reused
connection gives); POST /mock/commit {"table": "customers", "sql": "UPDATE {t} SET ...",
"operation": "WRITE"} writes a new version (the operation is what DESCRIBE HISTORY shows).
Delta's own change-row shapes for that version: "overwrite": true (every old row a delete and
every new row an insert, even for a key in both), "moves": [[old_key, new_key]] (an update
that changed the key: update_preimage of the old row, update_postimage of the new),
"noop": [key] (an update that changed nothing: identical pre- and postimage), and
"restamp": true (every earlier version gets a new commit time, as a table replaced and
written up to past the state's version shows);
POST /mock/cdf {"table": "shop.customers", "key": "id"} turns the change data feed on for the
versions after the current one (`table_changes` pairs a key's old and new rows of one version as
update_preimage / update_postimage); POST /mock/vacuum {"table": ...} drops the change data of
every version up to the current one; GET /mock/state returns the cancelled statement ids and the
statements seen.

Unity Catalog credential vending (the `unity` kind): POST /mock/unity {"tables": {"main.crm.orders":
"s3://lake/dbx/items"}, "keys": [access_key_id, secret_access_key], "ttl_s": n} registers Delta
tables; GET /api/2.1/unity-catalog/tables/<full_name> describes one and POST
/api/2.1/unity-catalog/temporary-table-credentials vends the keys for n seconds. /mock/state
counts the vending calls ("vended"). {"host_tokens": {"localhost:<port>": token}} in
/mock/config makes requests addressed to that Host need that token instead of the default one
(two workspaces with two tokens on one stand-in).

Microsoft Entra client credentials (the `fabric` kind, with AZURE_AUTHORITY_HOST pointed here):
POST /<tenant>/oauth2/v2.0/token answers a service principal whose secret is "entra" in
/mock/config ({"entra": {"secret": s, "ttl_s": n}}) with a token for https://storage.azure.com/
valid n seconds; /mock/state counts them ("entra_tokens").
"""
import argparse
import base64
import io
import json
import os
import re
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb
import pyarrow as pa

TOKEN = os.environ.get("MOCK_DATABRICKS_TOKEN", "")
CLIENT = (os.environ.get("MOCK_DATABRICKS_CLIENT_ID", ""), os.environ.get("MOCK_DATABRICKS_CLIENT_SECRET", ""))
# MOCK_CHUNK_ROWS: rows per Arrow chunk (a benchmark sets a realistic size).
CHUNK_ROWS = int(os.environ.get("MOCK_CHUNK_ROWS", "100"))
LOCK = threading.Lock()
STATE = {"delay_ms": 0, "versions": {}, "history": {}, "cdf": {}, "vacuumed": {}, "shapes": {}, "statements": {}, "cancelled": [], "seen": [], "drop": {},
         "dropped": [], "host_tokens": {}, "unity": {"tables": {}, "keys": ["", ""], "ttl_s": 3600}, "vended": 0,
         "entra": {"secret": "", "ttl_s": 3600}, "entra_tokens": 0}
CON = None


def db_type(t: pa.DataType):
    if pa.types.is_int64(t):
        return "LONG", "bigint"
    if pa.types.is_int32(t):
        return "INT", "int"
    if pa.types.is_float32(t):
        return "FLOAT", "float"
    if pa.types.is_floating(t):
        return "DOUBLE", "double"
    if pa.types.is_boolean(t):
        return "BOOLEAN", "boolean"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "STRING", "string"
    if pa.types.is_date32(t):
        return "DATE", "date"
    if pa.types.is_timestamp(t):
        return ("TIMESTAMP" if t.tz else "TIMESTAMP_NTZ"), "timestamp"
    if pa.types.is_list(t):
        return "ARRAY", "array<string>"
    if pa.types.is_decimal(t):
        return "DECIMAL", f"decimal({t.precision},{t.scale})"
    return "STRING", str(t)


def manifest(table: pa.Table, chunks: int):
    cols = []
    for i, f in enumerate(table.schema):
        name, text = db_type(f.type)
        c = {"name": f.name, "type_name": name, "type_text": text, "position": i}
        if pa.types.is_decimal(f.type):
            c["type_precision"], c["type_scale"] = f.type.precision, f.type.scale
        cols.append(c)
    return {"format": "ARROW_STREAM", "schema": {"column_count": len(cols), "columns": cols},
            "total_chunk_count": chunks, "total_row_count": table.num_rows, "truncated": False}


def to_duckdb(sql: str):
    """Databricks SQL (backticks, VERSION AS OF, array_contains(from_json(..)), :named) to DuckDB."""
    sql = sql.replace("`", '"')
    types = {"bigint": "BIGINT", "string": "VARCHAR", "double": "DOUBLE", "boolean": "BOOLEAN"}
    sql = re.sub(r"array_contains\(from_json\((:p\d+), 'array<(\w+)>'\), (\"[^\"]+\")\)",
                 lambda m: f"list_contains(CAST(CAST({m.group(1)} AS JSON) AS {types[m.group(2)]}[]), {m.group(3)})",
                 sql)

    # An exact ACL's document test: `exists(arr, bw_e -> startswith(bw_e, :p))`.
    sql = re.sub(r'exists\(("[^"]+"(?:\."[^"]+")?), bw_e -> startswith\(bw_e, (:p\d+)\)\)',
                 r"(len(list_filter(\1, lambda bw_e: starts_with(bw_e, \2))) > 0)", sql)

    def version(m):
        parts = m.group(1).split(".")
        parts[-1] = '"' + parts[-1].strip('"') + f'__v{m.group(2)}"'
        return ".".join(parts)

    sql = re.sub(r'((?:"[^"]+"\.)*"[^"]+") VERSION AS OF (\d+)', version, sql)
    return re.sub(r":(p\d+)", r"$\1", sql)


def param(p):
    v, t = p.get("value"), p.get("type", "STRING")
    if v is None:
        return None
    return {"BIGINT": int, "INT": int, "DOUBLE": float}.get(t, lambda x: x.lower() == "true" if t == "BOOLEAN" else x)(v)


NOW = [0]


def stamp():
    """A commit time no other commit has (a replaced table gets new ones)."""
    NOW[0] += 1
    return f"2026-12-09T00:00:00.{NOW[0]:06d}Z"


def changes(cur, name, start, end):
    """`table_changes(name, start, end)` as a view over the version tables: per version, the
    rows it removed and added; with the table's key, a key in both is an update."""
    if name not in STATE["cdf"]:
        raise ValueError(f"[DELTA_MISSING_CHANGE_DATA] change data feed is not enabled on {name}")
    key, since = STATE["cdf"][name]
    if start <= since:
        raise ValueError(f"[DELTA_MISSING_CHANGE_DATA] change data was not recorded for version {start}")
    if start <= STATE["vacuumed"].get(name, -1):
        raise ValueError(f"[DELTA_CHANGE_DATA_FILE_NOT_FOUND] change data of version {start} was vacuumed")
    if end > STATE["versions"][name]:
        raise ValueError(f"[DELTA_INVALID_CDC_RANGE] version {end} does not exist")
    schema, t = name.split(".")
    parts = []
    for v in range(start, end + 1):
        old, new = f'"{schema}"."{t}__v{v - 1}"', f'"{schema}"."{t}__v{v}"'
        k = f'"{key}"'
        at = dict(STATE["history"][name])[v][0]
        shape = STATE["shapes"].get((name, v), {})
        meta = f"{v}::BIGINT AS _commit_version, TIMESTAMPTZ '{at}' AS _commit_timestamp"
        if shape.get("overwrite"):
            parts.append(f"(SELECT *, 'delete' AS _change_type, {meta} FROM {old} "
                         f"UNION ALL SELECT *, 'insert', {v}::BIGINT, TIMESTAMPTZ '{at}' FROM {new})")
            continue
        lit = lambda x: "'" + str(x).replace("'", "''") + "'"  # noqa: E731
        moved_old = [lit(a) for a, _ in shape.get("moves", [])] or ["NULL"]
        moved_new = [lit(b) for _, b in shape.get("moves", [])] or ["NULL"]
        noop = [lit(x) for x in shape.get("noop", [])] or ["NULL"]
        parts.append(
            f"(SELECT *, 'update_preimage' AS _change_type, {meta} FROM {old} "
            f"WHERE {k} IN ({', '.join(noop)}) UNION ALL "
            f"SELECT *, 'update_postimage', {v}::BIGINT, TIMESTAMPTZ '{at}' FROM {new} "
            f"WHERE {k} IN ({', '.join(noop)}))")
        parts.append(
            f"(WITH gone AS (SELECT * FROM {old} EXCEPT ALL SELECT * FROM {new}), "
            f"came AS (SELECT * FROM {new} EXCEPT ALL SELECT * FROM {old}) "
            f"SELECT *, CASE WHEN {k} IN (SELECT {k} FROM came) OR {k} IN ({', '.join(moved_old)}) "
            f"THEN 'update_preimage' ELSE 'delete' END "
            f"AS _change_type, {meta} FROM gone "
            f"UNION ALL SELECT *, CASE WHEN {k} IN (SELECT {k} FROM gone) OR {k} IN ({', '.join(moved_new)}) "
            f"THEN 'update_postimage' ELSE 'insert' END, "
            f"{v}::BIGINT, TIMESTAMPTZ '{at}' FROM came)")
    cur.execute("CREATE OR REPLACE TEMP VIEW bw_changes AS " + " UNION ALL ".join(parts))
    return "bw_changes"


def execute(stmt):
    sql = stmt["statement"]
    m = re.match(r"DESCRIBE HISTORY ((?:`[^`]+`\.)*`[^`]+`)( LIMIT 1)?$", sql)
    with LOCK:
        cur = CON.cursor()
        if m:
            name = ".".join(m.group(1).replace("`", "").split(".")[-2:])
            if STATE.get("history_error"):
                raise ValueError(STATE["history_error"])
            if name not in STATE["versions"]:
                raise ValueError(f"[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] {name} is a view")
            rows = sorted(STATE["history"][name], reverse=True)[:1 if m.group(2) else None]
            return pa.table({"version": pa.array([v for v, _ in rows], pa.int64()),
                             "timestamp": pa.array([at for _, (at, _) in rows]),
                             "operation": pa.array([op for _, (_, op) in rows])})
        params = {p["name"]: param(p) for p in stmt.get("parameters") or []}
        if "table_changes(:p0, :p1, :p2)" in sql:
            name = ".".join(params.pop("p0").replace("`", "").split(".")[-2:])
            view = changes(cur, name, params.pop("p1"), params.pop("p2"))
            sql = sql.replace("table_changes(:p0, :p1, :p2)", view)
        return cur.execute(to_duckdb(sql), params).to_arrow_table()


class Handler(BaseHTTPRequestHandler):
    # Keep-alive, as the real API: an HTTP/1.0 reply without `Connection: close` lets the client
    # pool a connection this server has closed, and a later request on it fails at random.
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def reply(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def authorized(self):
        want = STATE["host_tokens"].get(self.headers.get("Host", ""), TOKEN)
        if self.headers.get("Authorization") == f"Bearer {want}":
            return True
        self.reply(401, {"error_code": "UNAUTHENTICATED", "message": "Invalid access token."})
        return False

    def status(self, sid):
        s = STATE["statements"][sid]
        if s["state"] in ("PENDING", "RUNNING") and time.time() >= s["ready_at"]:
            try:
                table = execute(s["req"])
                if s["req"].get("disposition") == "INLINE":
                    s["result"] = {"data_array": [[None if v is None else str(v) for v in row.values()]
                                                  for row in table.to_pylist()]}
                    s["manifest"] = manifest(table, 1)
                else:
                    chunks = []
                    for start in range(0, max(table.num_rows, 1), CHUNK_ROWS):
                        sink = io.BytesIO()
                        with pa.ipc.new_stream(sink, table.schema) as w:
                            w.write_table(table.slice(start, CHUNK_ROWS))
                        chunks.append(sink.getvalue())
                    s["chunks"] = chunks if table.num_rows else []
                    s["manifest"] = manifest(table, len(s["chunks"]))
                    s["result"] = {"external_links": self.links(sid, 0)} if s["chunks"] else {}
                s["state"] = "SUCCEEDED"
            except Exception as e:  # noqa: BLE001 - every failure is a FAILED statement
                s["state"], s["error"] = "FAILED", {"error_code": "BAD_REQUEST", "message": str(e)}
        elif s["state"] == "PENDING":
            s["state"] = "RUNNING"
        out = {"statement_id": sid, "status": {"state": s["state"]}}
        if "error" in s:
            out["status"]["error"] = s["error"]
        if s["state"] == "SUCCEEDED":
            out["manifest"], out["result"] = s["manifest"], s["result"]
        return out

    def links(self, sid, i):
        host = f"http://127.0.0.1:{self.server.server_port}"
        n = len(STATE["statements"][sid]["chunks"])
        link = {"chunk_index": i, "external_link": f"{host}/mock/chunks/{sid}/{i}",
                "expiration": "2099-01-01T00:00:00Z"}
        if i + 1 < n:
            link["next_chunk_index"] = i + 1
        return [link]

    def do_POST(self):
        path = self.path
        # Read the body before any reply: on a kept-alive connection an unread body would be
        # taken for the next request.
        data = self.body()
        with LOCK:
            drop = STATE["drop"].get(path, 0) > 0
            if drop:
                STATE["drop"][path] -= 1
                STATE["dropped"].append(path)
        if drop:
            self.close_connection = True
            return
        if path == "/oidc/v1/token":
            want = base64.b64encode(f"{CLIENT[0]}:{CLIENT[1]}".encode()).decode()
            if not CLIENT[0] or self.headers.get("Authorization") != f"Basic {want}":
                return self.reply(401, {"error": "invalid_client"})
            return self.reply(200, {"access_token": TOKEN, "token_type": "Bearer", "expires_in": 3600})
        if path == "/mock/config":
            STATE.update(json.loads(data))
            return self.reply(200, {})
        if re.match(r"/[^/]+/oauth2/v2\.0/token$", path):
            form = dict(urllib.parse.parse_qsl(data.decode()))
            e = STATE["entra"]
            if (form.get("grant_type") != "client_credentials" or not e["secret"]
                    or form.get("client_secret") != e["secret"]
                    or form.get("scope") != "https://storage.azure.com/.default"):
                return self.reply(401, {"error": "invalid_client"})
            with LOCK:
                STATE["entra_tokens"] += 1
            return self.reply(200, {"access_token": f"entra-{uuid.uuid4()}", "token_type": "Bearer",
                                    "expires_in": e["ttl_s"]})
        if path == "/mock/unity":
            STATE["unity"].update(json.loads(data))
            return self.reply(200, {})
        if path == "/mock/load":
            req = json.loads(data)
            with LOCK:
                load(req["path"], req["schema"])
            return self.reply(200, {})
        if path == "/mock/commit":
            req = json.loads(data)
            with LOCK:
                commit(req["table"], req["sql"], req.get("operation", "WRITE"), req)
            return self.reply(200, {})
        if path in ("/mock/cdf", "/mock/vacuum"):
            req = json.loads(data)
            with LOCK:
                name = req["table"] if "." in req["table"] else f"shop.{req['table']}"
                if path == "/mock/cdf":
                    STATE["cdf"][name] = (req["key"], STATE["versions"][name])
                else:
                    STATE["vacuumed"][name] = STATE["versions"][name]
            return self.reply(200, {})
        if not self.authorized():
            return
        if path == "/api/2.0/sql/statements":
            req = json.loads(data)
            sid = str(uuid.uuid4())
            STATE["seen"].append({"id": sid, "statement": req["statement"], "format": req.get("format"),
                                  "disposition": req.get("disposition"),
                                  "parameters": req.get("parameters") or []})
            STATE["statements"][sid] = {"req": req, "state": "PENDING", "chunks": [],
                                        "ready_at": time.time() + STATE["delay_ms"] / 1000}
            # wait_timeout: the API holds the response until the statement ends or it elapses.
            wait = int(str(req.get("wait_timeout", "10s")).rstrip("s") or 0)
            until = time.time() + wait
            while wait and time.time() < until and STATE["statements"][sid]["ready_at"] > time.time():
                time.sleep(0.02)
            if wait and STATE["statements"][sid]["ready_at"] <= time.time():
                return self.reply(200, self.status(sid))
            return self.reply(200, {"statement_id": sid, "status": {"state": "PENDING"}})
        if path == "/api/2.1/unity-catalog/temporary-table-credentials":
            req = json.loads(data)
            u = STATE["unity"]
            if req.get("operation") != "READ" or req.get("table_id") not in u["tables"]:
                return self.reply(404, {"error_code": "TABLE_DOES_NOT_EXIST"})
            with LOCK:
                STATE["vended"] += 1
            key, secret = u["keys"]
            return self.reply(200, {"aws_temp_credentials": {"access_key_id": key, "secret_access_key": secret,
                                                             "session_token": ""},
                                    "expiration_time": int((time.time() + u["ttl_s"]) * 1000)})
        m = re.match(r"/api/2.0/sql/statements/([^/]+)/cancel$", path)
        if m and m.group(1) in STATE["statements"]:
            STATE["statements"][m.group(1)]["state"] = "CANCELED"
            STATE["cancelled"].append(m.group(1))
            return self.reply(200, {})
        self.reply(404, {"message": "not found"})

    def do_GET(self):
        path = self.path
        if path == "/mock/state":
            return self.reply(200, {"cancelled": STATE["cancelled"], "seen": STATE["seen"],
                                    "dropped": STATE["dropped"], "vended": STATE["vended"],
                                    "entra_tokens": STATE["entra_tokens"]})
        m = re.match(r"/mock/chunks/([^/]+)/(\d+)$", path)
        if m:
            if self.headers.get("Authorization"):
                return self.reply(400, {"message": "a presigned link must not carry credentials"})
            return self.reply(200, STATE["statements"][m.group(1)]["chunks"][int(m.group(2))],
                              "application/vnd.apache.arrow.stream")
        if not self.authorized():
            return
        m = re.match(r"/api/2.1/unity-catalog/tables/([^/?]+)$", path)
        if m:
            location = STATE["unity"]["tables"].get(m.group(1))
            if location is None:
                return self.reply(404, {"error_code": "TABLE_DOES_NOT_EXIST"})
            # The table id is the name here; the real API returns a UUID.
            return self.reply(200, {"full_name": m.group(1), "table_id": m.group(1),
                                    "storage_location": location, "data_source_format": "DELTA"})
        m = re.match(r"/api/2.0/sql/statements/([^/]+)/result/chunks/(\d+)$", path)
        if m:
            return self.reply(200, {"external_links": self.links(m.group(1), int(m.group(2)))})
        m = re.match(r"/api/2.0/sql/statements/([^/]+)$", path)
        if m and m.group(1) in STATE["statements"]:
            return self.reply(200, self.status(m.group(1)))
        self.reply(404, {"message": "not found"})


def load(path, schema):
    """Copies every table of a DuckDB file into `schema`, each at version 0."""
    CON.execute(f"ATTACH '{path}' AS src (READ_ONLY)")
    CON.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    CON.execute(f'CREATE SCHEMA "{schema}"')
    for (t,) in CON.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'src'").fetchall():
        cols = [c for (c,) in CON.execute(f'SELECT column_name FROM (DESCRIBE src."{t}")').fetchall()]
        # A UTF8_LCASE column: equality ignores case, like the Redshift stand-in's.
        star = "* REPLACE (nick COLLATE NOCASE AS nick)" if "nick" in cols else "*"
        CON.execute(f'CREATE TABLE "{schema}"."{t}__v0" AS SELECT {star} FROM src."{t}"')
        CON.execute(f'CREATE VIEW "{schema}"."{t}" AS SELECT * FROM "{schema}"."{t}__v0"')
        STATE["versions"][f"{schema}.{t}"] = 0
        STATE["history"][f"{schema}.{t}"] = [(0, (stamp(), "CREATE TABLE AS SELECT"))]
        STATE["cdf"].pop(f"{schema}.{t}", None)
        STATE["vacuumed"].pop(f"{schema}.{t}", None)
    CON.execute("DETACH src")


def commit(table, sql, operation="WRITE", shape=None):
    """A new Delta version of `table` (`schema.table`, schema `shop` by default): a copy of the
    latest with `sql` applied."""
    schema, t = table.split(".") if "." in table else ("shop", table)
    key = f"{schema}.{t}"
    v = STATE["versions"][key]
    CON.execute(f'CREATE TABLE "{schema}"."{t}__v{v + 1}" AS SELECT * FROM "{schema}"."{t}__v{v}"')
    CON.execute(sql.replace("{t}", f'"{schema}"."{t}__v{v + 1}"'))
    CON.execute(f'CREATE OR REPLACE VIEW "{schema}"."{t}" AS SELECT * FROM "{schema}"."{t}__v{v + 1}"')
    STATE["versions"][key] = v + 1
    shape = shape or {}
    if shape.get("restamp"):
        STATE["history"][key] = [(n, (stamp(), op)) for n, (_, op) in STATE["history"][key]]
    STATE["history"][key].append((v + 1, (stamp(), operation)))
    STATE["shapes"][(key, v + 1)] = {k: shape[k] for k in ("overwrite", "moves", "noop") if k in shape}


def main():
    global CON
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", help="a DuckDB file whose tables become schema `shop`")
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--port-file")
    a = ap.parse_args()
    CON = duckdb.connect()
    CON.execute("SET GLOBAL TimeZone = 'UTC'")
    if a.source:
        load(a.source, "shop")
    # Parallel tests open many connections at once; the default backlog of 5 resets some.
    ThreadingHTTPServer.request_queue_size = 256
    server = ThreadingHTTPServer(("127.0.0.1", a.port), Handler)
    if a.port_file:
        with open(a.port_file, "w") as f:
            f.write(str(server.server_port))
    server.serve_forever()


if __name__ == "__main__":
    main()
