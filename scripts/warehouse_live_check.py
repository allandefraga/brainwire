"""Reads one small table of your Redshift or Databricks account live, through Brainwire.

Run through scripts/warehouse_live_check.sh (see docs/warehouse-sources.md, "Try it on your
Redshift / Databricks"). Only reads the warehouse: it creates a virtual graph and a tiny stored
graph in a temporary directory, prints `vgraph status`, three timed queries (a key lookup, a hop,
a count) and one hybrid query (a stored node linked to your table), each with the statements it
pushed to the warehouse (EXPLAIN). Credentials come from the environment and are never printed.

    WH_MAPPING   the mapping (a copy of examples/warehouse/*.json pointed at your table)
    WH_KEY       one key value present in the table
    BRAINWIRE_BINARY   a build with the virtual-duckdb feature
"""
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from neo4j import GraphDatabase

SECRETS = ("PGPASSWORD", "DATABRICKS_TOKEN", "DATABRICKS_CLIENT_SECRET")


def scrub(text: str) -> str:
    for k in SECRETS:
        v = os.environ.get(k)
        if v:
            text = text.replace(v, "***")
    return text


def main():
    binary = Path(os.environ["BRAINWIRE_BINARY"]).resolve()
    mapping = json.loads(Path(os.environ["WH_MAPPING"]).read_text())
    key = os.environ["WH_KEY"]
    node = mapping["nodes"][0]
    label, table, key_col = node["label"], node["table"], node["key"][0]
    edge = (mapping.get("edges") or [None])[0]
    root = Path(tempfile.mkdtemp(prefix="bw-wh-live-"))
    token = os.urandom(32).hex()
    (root / "policy.json").write_text(json.dumps({"principals": [{
        "id": "admin", "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
        "graphs": {"wh": "read", "local": "write"}, "instance_admin": True}]}))
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
    env.update(
        BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_DEFAULT_DATABASE="local",
        BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}", BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"),
        BRAINWIRE_MEMORY_CACHE="128MiB", BRAINWIRE_MEMORY_MEMTABLES="32MiB", BRAINWIRE_MEMORY_QUERY="512MiB")

    def cli(*args):
        r = subprocess.run([str(binary), *args], env=env, cwd=root, capture_output=True, text=True)
        out = scrub(r.stdout + r.stderr)
        if r.returncode != 0:
            raise SystemExit(f"brainwire {' '.join(args)} failed:\n{out}")
        return out

    (root / "wh.json").write_text(json.dumps(mapping))
    t = time.monotonic()
    cli("vgraph", "create", "wh", "--mapping", str(root / "wh.json"))
    print(f"vgraph create: {time.monotonic() - t:.2f} s")
    print(cli("vgraph", "status", "wh", "--json"))
    # A stored graph with one Anchor node, linked to the table by its key column.
    (root / "onto.json").write_text(json.dumps(
        {"version": "1", "nodes": [{"label": "Anchor", "properties": []}], "edges": []}))
    cli("db", "create", "local", "--ontology", str(root / "onto.json"))
    (root / "hybrid.json").write_text(json.dumps({"version": "1", "attach": ["wh"], "links": [
        {"type": "ROW_OF", "virtual": "wh", "table": table, "key": node["key"],
         "source": {"label": label, "columns": node["key"]},
         "target": {"label": "Anchor", "columns": [key_col]}}]}))
    cli("hgraph", "attach", "local", "--definition", str(root / "hybrid.json"))

    log = (root / "server.log").open("w")
    server = subprocess.Popen([str(binary), "serve"], env=env, stdout=log, stderr=log, cwd=root)
    try:
        for _ in range(2000):
            if server.poll() is not None:
                raise SystemExit(scrub((root / "server.log").read_text()))
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.025)
        driver = GraphDatabase.driver(f"bolt://127.0.0.1:{port}", auth=("admin", token))
        with driver.session(database="local") as s:
            s.run("CREATE (:Anchor {entity_id: $k})", k=key).consume()

        def timed(db, title, query):
            with driver.session(database=db) as s:
                # One row on a virtual graph; one row per operator on a hybrid graph.
                plan = [r.data() for r in s.run("EXPLAIN " + query, k=key)]
                t = time.monotonic()
                rows = [r.data() for r in s.run(query, k=key)]
                ms = (time.monotonic() - t) * 1000
            print(f"\n== {title}: {ms:.0f} ms, {len(rows)} row(s)")
            print("   ", query)
            for r in rows[:5]:
                print("   ", r)
            pushed = [line for p in plan for line in (p.get("sql") or "").splitlines()
                      if line.startswith("--")]
            print("   pushed:", "\n    ".join(pushed) if pushed else plan)

        prop = next(iter(node.get("properties") or {key_col: key_col}))
        timed("wh", "lookup", f"MATCH (n:{label} {{entity_id: $k}}) RETURN n.{prop} AS v")
        if edge:
            timed("wh", "hop", f"MATCH (n:{label} {{entity_id: $k}})-[r:{edge['type']}]->(m) RETURN m.entity_id AS m LIMIT 10")
        timed("wh", "count", f"MATCH (n:{label}) RETURN count(n) AS n")
        timed("local", "hybrid", f"MATCH (a:Anchor {{entity_id: $k}})<-[:ROW_OF]-(n:{label}) RETURN a.entity_id AS a, n.{prop} AS v")
        driver.close()
    finally:
        server.kill()
        server.wait()
    print(f"\nnothing was written to the warehouse; local files in {root}")


if __name__ == "__main__":
    try:
        main()
    except KeyError as e:
        sys.exit(f"missing environment variable {e}")
