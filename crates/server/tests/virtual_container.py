"""Optional Docker + Neo4j-driver + DuckDB acceptance for a virtual-graph image.

Run against an image built with `--build-arg FEATURES=virtual-duckdb`:

    python virtual_container.py --image brainwire:virtual

Needs `docker`, Python `duckdb==1.5.5` and `neo4j`. It creates and removes only
its own uniquely named container, volume and temporary directory. It writes a
small DuckDB file and a directory of per-table files, mounts them read-only,
creates one virtual graph for each, materializes both into stored graphs, serves
them and checks counts, a 1-hop query and the read-only refusal over Bolt.

`python virtual_container.py --self-check` validates the generated data and
mappings without Docker.
"""

import argparse
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

# One definition drives the data, both mappings and the expected answers.
PEOPLE = [(1, "Ana"), (2, "Ben"), (3, "Cy")]
COMPANIES = [(10, "Acme"), (20, "Globex")]
WORKS_AT = [(100, 1, 10), (101, 2, 10), (102, 3, 20)]
# file variant: table name; directory variant: file.schema.table.
TABLES = {
    "Person": ("people", "n_Person", "id", PEOPLE),
    "Company": ("companies", "n_Company", "id", COMPANIES),
    "WORKS_AT": ("works_at", "e_WORKS_AT", "id", WORKS_AT),
}
EXPECTED_COUNTS = {"Person": len(PEOPLE), "Company": len(COMPANIES)}
ONE_HOP = (
    "MATCH (p:Person)-[:WORKS_AT]->(c:Company) WHERE c.name = 'Acme' "
    "RETURN p.name AS name ORDER BY name"
)
ONE_HOP_EXPECTED = ["Ana", "Ben"]
MOUNT = "/work"
# The DuckDB extensions the -virtual image bundles (Dockerfile), read with no network.
BUNDLED = ("delta", "httpfs", "aws", "azure", "ducklake", "sqlite_scanner", "postgres_scanner")
DELTA_MAPPING = {
    "version": "1",
    "source": {"kind": "files", "tables": {"people": {"format": "delta", "path": f"{MOUNT}/delta/people"}}},
    "nodes": [{"label": "Person", "table": "people", "key": ["id"], "properties": {"name": "name"}}],
}


def mapping(kind):
    """The JSON mapping for `kind` ("file" or "dir"), with container paths."""
    if kind == "file":
        source = {"kind": "duckdb", "path": f"{MOUNT}/shop.duckdb"}
        ref = lambda label: TABLES[label][0]
    else:
        source = {"kind": "duckdb", "path": f"{MOUNT}/export"}
        ref = lambda label: f"{TABLES[label][1]}.graph.{TABLES[label][1]}"
    return {
        "version": "1",
        "source": source,
        "governed": False,
        "nodes": [
            {"label": label, "table": ref(label), "key": ["id"],
             "properties": {"name": "name"}}
            for label in ("Person", "Company")
        ],
        "edges": [
            {"type": "WORKS_AT", "table": ref("WORKS_AT"), "key": ["id"],
             "source": {"label": "Person", "columns": ["person_id"]},
             "target": {"label": "Company", "columns": ["company_id"]}}
        ],
    }


def columns(label):
    return ("id", "person_id", "company_id") if label == "WORKS_AT" else ("id", "name")


def write_data(root):
    """Write shop.duckdb and export/<file>.duckdb under `root`, readable by any uid."""
    import duckdb

    root = Path(root)
    (root / "export").mkdir()
    root.chmod(0o755)
    (root / "export").chmod(0o755)

    def load(path, schema, table, label, rows):
        con = duckdb.connect(str(path))
        if schema != "main":
            con.execute(f"CREATE SCHEMA {schema}")
        ddl = ", ".join(
            f"{c} {'VARCHAR' if c == 'name' else 'BIGINT'}" for c in columns(label)
        )
        con.execute(f"CREATE TABLE {schema}.{table} ({ddl})")
        con.executemany(
            f"INSERT INTO {schema}.{table} VALUES ({', '.join('?' * len(columns(label)))})",
            rows,
        )
        con.close()
        path.chmod(0o644)

    for label, (single, per_file, _key, rows) in TABLES.items():
        # One database file for the single-file variant, one per table for the directory.
        load(root / "shop.duckdb", "main", single, label, rows)
        load(root / "export" / f"{per_file}.duckdb", "graph", per_file, label, rows)
    # A Delta table (one commit written to the protocol by hand) for the bundled `delta`.
    table = root / "delta" / "people"
    (table / "_delta_log").mkdir(parents=True)
    con = duckdb.connect()
    con.execute("CREATE TABLE people (id BIGINT, name VARCHAR)")
    con.executemany("INSERT INTO people VALUES (?, ?)", PEOPLE)
    con.execute(f"COPY people TO '{table}/part-0.parquet' (FORMAT parquet)")
    con.close()
    schema = {"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": True, "metadata": {}},
        {"name": "name", "type": "string", "nullable": True, "metadata": {}}]}
    log = [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
           {"metaData": {"id": "00000000-0000-4000-8000-000000000001",
                         "format": {"provider": "parquet", "options": {}},
                         "schemaString": json.dumps(schema), "partitionColumns": [],
                         "configuration": {}, "createdTime": 0}},
           {"add": {"path": "part-0.parquet", "partitionValues": {},
                    "size": (table / "part-0.parquet").stat().st_size,
                    "modificationTime": 0, "dataChange": True}}]
    (table / "_delta_log" / f"{0:020}.json").write_text("".join(json.dumps(l) + "\n" for l in log))
    for p in (root / "delta", table, table / "_delta_log"):
        p.chmod(0o755)
    for p in (table / "part-0.parquet", table / "_delta_log" / f"{0:020}.json"):
        p.chmod(0o644)
    (root / "delta.json").write_text(json.dumps(DELTA_MAPPING))
    (root / "delta.json").chmod(0o644)
    for name, kind in (("file", "file"), ("dir", "dir")):
        path = root / f"{name}.json"
        path.write_text(json.dumps(mapping(kind)))
        path.chmod(0o644)


def self_check():
    """Check the mappings against the data definitions, and the data when DuckDB is present."""
    for kind in ("file", "dir"):
        m = mapping(kind)
        labels = {n["label"] for n in m["nodes"]}
        assert labels == {"Person", "Company"}, labels
        for e in m["edges"]:
            assert {e["source"]["label"], e["target"]["label"]} <= labels
        assert len({n["table"] for n in m["nodes"] + m["edges"]}) == 3
        assert m["source"]["path"].startswith(MOUNT + "/")
    for rows in (PEOPLE, COMPANIES, WORKS_AT):
        assert len({r[0] for r in rows}) == len(rows)
    people, companies = {k for k, _ in PEOPLE}, {k for k, _ in COMPANIES}
    assert all(p in people and c in companies for _, p, c in WORKS_AT)
    assert [n for p, n in PEOPLE if any(
        pid == p and dict(COMPANIES)[cid] == "Acme" for _, pid, cid in WORKS_AT
    )] == ONE_HOP_EXPECTED
    try:
        import duckdb  # noqa: F401
    except ImportError:
        print("self-check: mappings ok (duckdb missing, data not written)")
        return
    root = tempfile.mkdtemp(prefix="vcontainer-selfcheck-")
    try:
        write_data(root)
        con = duckdb.connect(f"{root}/shop.duckdb", read_only=True)
        assert con.execute("SELECT count(*) FROM people").fetchone()[0] == len(PEOPLE)
        con.close()
        con = duckdb.connect(f"{root}/export/n_Person.duckdb", read_only=True)
        assert con.execute("SELECT count(*) FROM graph.n_Person").fetchone()[0] == len(PEOPLE)
        con.close()
    finally:
        shutil.rmtree(root, ignore_errors=True)
    print("self-check: ok")


ENV = (
    "--env", "BRAINWIRE_MEMORY_CACHE=256MiB",
    "--env", "BRAINWIRE_MEMORY_MEMTABLES=32MiB",
    "--env", "BRAINWIRE_MEMORY_QUERY=256MiB",
)


def run(image):
    from container_restart import docker, stop_container
    from neo4j import GraphDatabase
    from neo4j.exceptions import Neo4jError

    suffix = uuid.uuid4().hex[:12]
    container = volume = f"brainwire-vgraph-{suffix}"
    root = tempfile.mkdtemp(prefix="brainwire-vgraph-")
    mounts = ("--mount", f"type=bind,src={root},dst={MOUNT},readonly",
              "--mount", f"type=volume,src={volume},dst=/data")

    def cli(*args):
        return docker("run", "--rm", *mounts, *ENV, image, *args).stdout

    try:
        write_data(root)
        docker("volume", "create", volume)
        cli("db", "create", "main")
        for name in ("file", "dir"):
            cli("vgraph", "create", f"v_{name}", "--mapping", f"{MOUNT}/{name}.json")
            report = json.loads(cli("vgraph", "materialize", f"v_{name}", "--into", f"s_{name}"))
            for label, n in EXPECTED_COUNTS.items():
                assert report["tables"][label]["upserted"] == n, report
            assert report["tables"]["WORKS_AT"]["upserted"] == len(WORKS_AT), report
            assert all(t["dangling"] == 0 for t in report["tables"].values()), report
        # The bundled extensions, loaded with no network: a Delta table through `delta`.
        arch = docker("image", "inspect", image, "--format", "{{.Architecture}}").stdout.strip()
        ext = f"/opt/brainwire/duckdb-extensions/v1.5.5/linux_{arch}"
        docker("run", "--rm", "--entrypoint", "/bin/sh", image, "-c",
               " && ".join(f"test -s {ext}/{e}.duckdb_extension" for e in BUNDLED))
        docker("run", "--rm", "--network", "none", *mounts, *ENV, image,
               "vgraph", "create", "v_delta", "--mapping", f"{MOUNT}/delta.json")
        report = json.loads(cli("vgraph", "materialize", "v_delta", "--into", "s_delta"))
        assert report["tables"]["Person"]["upserted"] == len(PEOPLE), report
        docker("run", "--detach", "--rm", "--name", container, *mounts, *ENV,
               "--publish", "127.0.0.1::7687", "--memory", "2g",
               "--env", "BRAINWIRE_SERVER_DEFAULT_DATABASE=main",
               image, "serve", "--allow-unauthenticated-remote")
        host, port = docker("port", container, "7687/tcp").stdout.strip().rsplit(":", 1)
        for _ in range(300):
            try:
                with socket.create_connection((host, int(port)), timeout=0.1):
                    if docker("exec", container, "brainwire", "probe", "--mode", "ready",
                              "--timeout-ms", "500", check=False).returncode == 0:
                        break
            except OSError:
                pass
            time.sleep(0.1)
        else:
            raise RuntimeError("Bolt listener did not become ready")
        with GraphDatabase.driver(f"bolt://{host}:{port}", auth=None) as driver:
            for prefix in ("v", "s"):
                for name in ("file", "dir"):
                    with driver.session(database=f"{prefix}_{name}") as session:
                        for label, n in EXPECTED_COUNTS.items():
                            got = session.run(f"MATCH (n:{label}) RETURN count(n) AS n").single()["n"]
                            assert got == n, (prefix, name, label, got)
                        names = [r["name"] for r in session.run(ONE_HOP)]
                        assert names == ONE_HOP_EXPECTED, (prefix, name, names)
            for name in ("file", "dir"):
                with driver.session(database=f"v_{name}") as session:
                    try:
                        session.run("CREATE (:Person {entity_id: 'w'})").consume()
                    except Neo4jError as error:
                        assert error.code == "Neo.ClientError.Statement.NotSupported", error.code
                    else:
                        raise AssertionError("a write on a virtual graph succeeded")
        print("virtual graphs, materialize and read-only refusal: ok")
    except Exception as error:
        if isinstance(error, subprocess.CalledProcessError):
            print(error.stderr)
        print(docker("logs", container, check=False).stdout)
        raise
    finally:
        stop_container(container)
        for _ in range(30):
            if docker("volume", "rm", volume, check=False).returncode == 0:
                break
            time.sleep(0.1)
        else:
            print(f"warning: could not remove temporary volume {volume}", file=sys.stderr)
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", default="brainwire:virtual")
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()
    self_check() if args.self_check else run(args.image)
