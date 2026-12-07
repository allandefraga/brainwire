"""A local stand-in for the Databricks SQL Statement Execution API, for scripts/warehouse_it.sh.

It executes the statements it receives on DuckDB (tables copied from a DuckDB file into schema
`shop`, each table versioned like a Delta table), answers ARROW_STREAM + EXTERNAL_LINKS with
chunk links it serves itself, and JSON_ARRAY + INLINE for small statements. Every statement is
PENDING when submitted, so clients must poll. It checks the bearer token (and that chunk
downloads carry none), answers OAuth M2M token requests, and supports cancel and FAILED states.

    python scripts/databricks_mock.py --source oracle.duckdb --port 0 --port-file p.txt

Control endpoints (tests only): POST /mock/config {"delay_ms": n} keeps new statements RUNNING
for n ms; POST /mock/commit {"table": "customers", "sql": "UPDATE {t} SET ..."} writes a new
version; GET /mock/state returns the cancelled statement ids and the statements seen.
"""
import argparse
import base64
import io
import json
import os
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb
import pyarrow as pa

TOKEN = os.environ.get("MOCK_DATABRICKS_TOKEN", "")
CLIENT = (os.environ.get("MOCK_DATABRICKS_CLIENT_ID", ""), os.environ.get("MOCK_DATABRICKS_CLIENT_SECRET", ""))
CHUNK_ROWS = 100
LOCK = threading.Lock()
STATE = {"delay_ms": 0, "versions": {}, "statements": {}, "cancelled": [], "seen": []}
CON = None


def db_type(t: pa.DataType):
    if pa.types.is_int64(t):
        return "LONG", "bigint"
    if pa.types.is_int32(t):
        return "INT", "int"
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
    """Databricks SQL (backticks, VERSION AS OF, :named) to DuckDB."""
    sql = sql.replace("`", '"')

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


def execute(stmt):
    sql = stmt["statement"]
    m = re.match(r"DESCRIBE HISTORY ((?:`[^`]+`\.)*`[^`]+`) LIMIT 1$", sql)
    with LOCK:
        cur = CON.cursor()
        if m:
            name = ".".join(m.group(1).replace("`", "").split(".")[-2:])
            if name not in STATE["versions"]:
                raise ValueError(f"[DELTA_TABLE_NOT_FOUND] {name} has no history")
            return pa.table({"version": pa.array([STATE["versions"][name]], pa.int64()),
                             "operation": pa.array(["WRITE"])})
        params = {p["name"]: param(p) for p in stmt.get("parameters") or []}
        return cur.execute(to_duckdb(sql), params).to_arrow_table()


class Handler(BaseHTTPRequestHandler):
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
        if self.headers.get("Authorization") == f"Bearer {TOKEN}":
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
        if path == "/oidc/v1/token":
            want = base64.b64encode(f"{CLIENT[0]}:{CLIENT[1]}".encode()).decode()
            if not CLIENT[0] or self.headers.get("Authorization") != f"Basic {want}":
                return self.reply(401, {"error": "invalid_client"})
            return self.reply(200, {"access_token": TOKEN, "token_type": "Bearer", "expires_in": 3600})
        if path == "/mock/config":
            STATE.update(json.loads(self.body()))
            return self.reply(200, {})
        if path == "/mock/load":
            req = json.loads(self.body())
            with LOCK:
                load(req["path"], req["schema"])
            return self.reply(200, {})
        if path == "/mock/commit":
            req = json.loads(self.body())
            with LOCK:
                commit(req["table"], req["sql"])
            return self.reply(200, {})
        if not self.authorized():
            return
        if path == "/api/2.0/sql/statements":
            req = json.loads(self.body())
            sid = str(uuid.uuid4())
            STATE["seen"].append({"statement": req["statement"], "format": req.get("format"),
                                  "disposition": req.get("disposition"),
                                  "parameters": req.get("parameters") or []})
            STATE["statements"][sid] = {"req": req, "state": "PENDING", "chunks": [],
                                        "ready_at": time.time() + STATE["delay_ms"] / 1000}
            return self.reply(200, {"statement_id": sid, "status": {"state": "PENDING"}})
        m = re.match(r"/api/2.0/sql/statements/([^/]+)/cancel$", path)
        if m and m.group(1) in STATE["statements"]:
            STATE["statements"][m.group(1)]["state"] = "CANCELED"
            STATE["cancelled"].append(m.group(1))
            return self.reply(200, {})
        self.reply(404, {"message": "not found"})

    def do_GET(self):
        path = self.path
        if path == "/mock/state":
            return self.reply(200, {"cancelled": STATE["cancelled"], "seen": STATE["seen"]})
        m = re.match(r"/mock/chunks/([^/]+)/(\d+)$", path)
        if m:
            if self.headers.get("Authorization"):
                return self.reply(400, {"message": "a presigned link must not carry credentials"})
            return self.reply(200, STATE["statements"][m.group(1)]["chunks"][int(m.group(2))],
                              "application/vnd.apache.arrow.stream")
        if not self.authorized():
            return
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
        CON.execute(f'CREATE TABLE "{schema}"."{t}__v0" AS SELECT * FROM src."{t}"')
        CON.execute(f'CREATE VIEW "{schema}"."{t}" AS SELECT * FROM "{schema}"."{t}__v0"')
        STATE["versions"][f"{schema}.{t}"] = 0
    CON.execute("DETACH src")


def commit(table, sql):
    """A new Delta version of `table` (`schema.table`, schema `shop` by default): a copy of the
    latest with `sql` applied."""
    schema, t = table.split(".") if "." in table else ("shop", table)
    key = f"{schema}.{t}"
    v = STATE["versions"][key]
    CON.execute(f'CREATE TABLE "{schema}"."{t}__v{v + 1}" AS SELECT * FROM "{schema}"."{t}__v{v}"')
    CON.execute(sql.replace("{t}", f'"{schema}"."{t}__v{v + 1}"'))
    CON.execute(f'CREATE OR REPLACE VIEW "{schema}"."{t}" AS SELECT * FROM "{schema}"."{t}__v{v + 1}"')
    STATE["versions"][key] = v + 1


def main():
    global CON
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True)
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--port-file")
    a = ap.parse_args()
    CON = duckdb.connect()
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
