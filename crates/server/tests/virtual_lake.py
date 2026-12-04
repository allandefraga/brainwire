"""Virtual graphs over object storage, over Bolt, plus `vgraph materialize`.

Run by scripts/lake_it.sh after it seeded MinIO and Postgres (see there for the environment):

    BRAINWIRE_BINARY=target/debug/brainwire scripts/lake_it.sh

Creates three virtual graphs with the CLI (Parquet exported like Redshift UNLOAD, a Delta table,
a DuckLake on a Postgres catalog; the Delta one with the local cache), queries them over Bolt,
and materializes the Parquet graph into a stored one, whose answers must equal the virtual
graph's. Needs the neo4j driver. Exit 1 on any difference.
"""
import argparse
import hashlib
import json
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path

from neo4j import GraphDatabase


def s3():
    return {"endpoint": os.environ["LAKE_S3_ENDPOINT"], "url_style": "path", "use_ssl": False}


def files(tables):
    return {"kind": "files", "s3": s3(), "tables": tables}


GRAPHS = {
    "rs": {
        "version": "1",
        "source": files({
            "orders": {"format": "parquet", "path": "s3://lake/redshift/orders/"},
            "customers": {"format": "parquet", "path": "s3://lake/redshift/customers_*.parquet"}}),
        "nodes": [
            {"label": "Customer", "table": "customers", "key": ["customer_id"], "properties": {"name": "name"}},
            {"label": "Order", "table": "orders", "key": ["order_id"],
             "properties": {"qty": "qty", "paid": "paid", "placed_at": "placed_at", "note": "note"}}],
        "edges": [{"type": "PLACED", "table": "orders", "key": ["order_id"],
                   "source": {"label": "Customer", "columns": ["customer_id"]},
                   "target": {"label": "Order", "columns": ["order_id"]}}],
    },
    "dbx": {
        "version": "1", "cache": True,
        "source": files({"items": {"format": "delta", "path": "s3://lake/dbx/items"}}),
        "nodes": [{"label": "Item", "table": "items", "key": ["id"], "properties": {"v": "v", "p": "p"}}],
    },
    "dl": {
        "version": "1",
        "source": {"kind": "ducklake", "snapshot": "latest", "data_path": "s3://lake/ducklake/", "s3": s3(),
                   "catalog": "ducklake:postgres:dbname=lake_meta host={PGHOST} port={PGPORT} user={PGUSER}".format(**os.environ)},
        "nodes": [{"label": "Person", "table": "people", "key": ["id"], "properties": {"name": "name"}}],
    },
}

CHECKS = [
    ("rs", "MATCH (o:Order) RETURN count(o) AS n", 6),
    ("rs", "MATCH (c:Customer {customer_id: 1})-[:PLACED]->(o) RETURN count(o) AS n", 2),
    ("rs", "MATCH (o:Order) WHERE o.entity_id = '2' RETURN o.placed_at AS n", "2024-03-03T12:00:00.5"),
    ("dbx", "MATCH (i:Item) RETURN count(i) AS n", 16),
    ("dl", "MATCH (p:Person) RETURN count(p) AS n", 3),
]


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", required=True)
    binary = Path(ap.parse_args().binary).resolve()
    root = Path(tempfile.mkdtemp(prefix="bw-lake-"))
    token = os.urandom(32).hex()
    (root / "policy.json").write_text(json.dumps({"principals": [{
        "id": "admin", "token_sha256": hashlib.sha256(token.encode()).hexdigest(),
        "graphs": {g: "write" for g in [*GRAPHS, "rs_stored"]}, "instance_admin": True}]}))
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
    env.update(
        BRAINWIRE_SERVER_DATA_DIR=str(root / "data"), BRAINWIRE_SERVER_DEFAULT_DATABASE="default",
        BRAINWIRE_SERVER_LISTEN=f"127.0.0.1:{port}", BRAINWIRE_SERVER_AUTH_FILE=str(root / "policy.json"),
        BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR=os.environ["BRAINWIRE_TEST_FILES_EXTENSION_DIR"],
        BRAINWIRE_MEMORY_CACHE="128MiB", BRAINWIRE_MEMORY_MEMTABLES="32MiB", BRAINWIRE_MEMORY_QUERY="256MiB")

    def cli(*args):
        return subprocess.check_output([str(binary), *args], env=env, cwd=root)

    for name, mapping in GRAPHS.items():
        path = root / f"{name}.json"
        path.write_text(json.dumps(mapping))
        cli("vgraph", "create", name, "--mapping", str(path))
    # Offline: the stored copy is written before the server starts.
    report = json.loads(cli("vgraph", "materialize", "rs", "--into", "rs_stored"))
    assert report["tables"]["Order"]["upserted"] == 6, report

    log = (root / "server.log").open("w")
    server = subprocess.Popen([str(binary), "serve"], env=env, stdout=log, stderr=log, cwd=root)
    try:
        for _ in range(800):
            assert server.poll() is None, (root / "server.log").read_text()
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
                break
            except OSError:
                time.sleep(0.025)
        driver = GraphDatabase.driver(f"bolt://127.0.0.1:{port}", auth=("admin", token))

        def one(db, query):
            with driver.session(database=db) as s:
                return s.run(query).single()["n"]

        failures = []
        for db, query, want in CHECKS:
            got = one(db, query)
            print(("ok  " if got == want else "FAIL"), db, query, "->", got)
            if got != want:
                failures.append((db, query, want, got))
        # The cache of the Delta graph is built in the background; wait, then compare.
        deadline = time.monotonic() + 120
        with driver.session(database="dbx") as s:
            while not s.run("EXPLAIN MATCH (n) RETURN n").single()["cache"]:
                assert time.monotonic() < deadline, "cache never ready"
                time.sleep(0.1)
        got = one("dbx", "MATCH (i:Item) RETURN count(i) AS n")
        print("ok  " if got == 16 else "FAIL", "dbx (cached) ->", got)
        if got != 16:
            failures.append(("dbx", "cached count", 16, got))
        # The materialized copy answers like the virtual graph.
        q = "MATCH (c:Customer)-[:PLACED]->(o:Order) RETURN c.name AS c, o.qty AS q ORDER BY o.entity_id"
        with driver.session(database="rs") as a, driver.session(database="rs_stored") as b:
            va, vb = [r.data() for r in a.run(q)], [r.data() for r in b.run(q)]
        print("ok  " if va == vb and va else "FAIL", "materialized == virtual", len(va), "rows")
        if va != vb or not va:
            failures.append(("rs_stored", q, va, vb))
        driver.close()
    finally:
        server.kill()
        server.wait()
    if failures:
        raise SystemExit(f"{len(failures)} failure(s): {failures}")


if __name__ == "__main__":
    main()
