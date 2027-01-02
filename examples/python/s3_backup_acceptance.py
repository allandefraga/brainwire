"""Acceptance run for s3_backup.py: a real server and a store in disposable containers.

    python -m examples.python.s3_backup_acceptance --server-image IMAGE --store s3 --image MINIO_IMAGE \\
        [--minio-entrypoint /opt/bitnami/minio/bin/minio] [--nodes 200000]
    python -m examples.python.s3_backup_acceptance --server-image IMAGE --store gs --image FAKE_GCS_IMAGE
    python -m examples.python.s3_backup_acceptance --server-image IMAGE --store az --image AZURITE_IMAGE

The store is MinIO (s3), fake-gcs-server (gs) or Azurite (az): emulators, not the cloud services.
Loads two graphs, backs them up, backs up again with nothing changed, changes and backs up again,
kills one backup half way, races for the lock, prunes, restores the older and the newer backup
and compares `brainwire db check` and row counts, then damages an object and expects the
restore to refuse it. Every container and volume is named s3b-* and removed at the end.
"""
import argparse
from concurrent import futures
from datetime import timedelta
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

from neo4j import GraphDatabase

from examples.python import backup_stores, s3_backup

PREFIX = "s3b"
# Azurite's own published development account (from its documentation), never a real one.
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="


def docker(*args, check=True, **kwargs):
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check, **kwargs)


def count(driver, graph):
    with driver.session(database=graph) as session:
        return session.run("MATCH (c:Customer) RETURN count(*) AS n").single()["n"]


def load(driver, graph, start, stop, batch=10_000):
    with driver.session(database=graph) as session:
        for low in range(start, stop, batch):
            session.run(
                "UNWIND range($low, $high) AS i CREATE (:Customer {entity_id: $graph + '-' + toString(i), "
                "name: 'customer ' + toString(i), email: 'c' + toString(i) + '@example.test'})",
                low=low, high=min(low + batch, stop) - 1, graph=graph).consume()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_store(args, names, user, password):
    """Start the emulator and return (url, endpoint, environment of the credentials)."""
    scheme = args.store
    if scheme == "s3":
        entry = ["--entrypoint", args.minio_entrypoint] if args.minio_entrypoint else []
        docker("run", "--detach", "--name", names["store"], "--publish", "127.0.0.1::9000", "--memory", "512m",
               "--tmpfs", "/data:mode=0700,uid=1001,gid=1001,size=1g", "--user", "1001:1001",
               "-e", f"MINIO_ROOT_USER={user}", "-e", f"MINIO_ROOT_PASSWORD={password}",
               *entry, args.image, "server", "/data")
        endpoint = "http://" + docker("port", names["store"], "9000/tcp").stdout.split("\n")[0].strip()
        return endpoint, {"AWS_ACCESS_KEY_ID": user, "AWS_SECRET_ACCESS_KEY": password,
                          "AWS_DEFAULT_REGION": "us-east-1"}
    if scheme == "gs":
        port = free_port()  # the server must know the address it is reached at
        endpoint = f"http://127.0.0.1:{port}"
        docker("run", "--detach", "--name", names["store"], "--publish", f"127.0.0.1:{port}:4443", "--memory", "512m",
               args.image, "-scheme", "http", "-port", "4443", "-backend", "memory",
               "-external-url", endpoint, "-public-host", f"127.0.0.1:{port}")
        return endpoint, {}
    docker("run", "--detach", "--name", names["store"], "--publish", "127.0.0.1::10000", "--memory", "512m",
           "--tmpfs", "/data:size=1g", args.image, "azurite-blob", "--blobHost", "0.0.0.0", "--blobPort", "10000",
           "--location", "/data", "--skipApiVersionCheck")
    address = docker("port", names["store"], "10000/tcp").stdout.split("\n")[0].strip()
    return None, {"AZURE_STORAGE_CONNECTION_STRING": (
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=" + AZURITE_KEY
        + f";BlobEndpoint=http://{address}/devstoreaccount1;")}


def make_bucket(args, store_env, endpoint):
    for _ in range(100):
        try:
            if args.store == "s3":
                import boto3
                from botocore.config import Config

                boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", config=Config(
                    s3={"addressing_style": "path"}, proxies={})).create_bucket(Bucket="backups")
            elif args.store == "gs":
                from google.auth.credentials import AnonymousCredentials
                from google.cloud import storage

                storage.Client(project="test", credentials=AnonymousCredentials(),
                               client_options={"api_endpoint": endpoint}).create_bucket("backups")
            else:
                from azure.storage.blob import BlobServiceClient

                BlobServiceClient.from_connection_string(store_env["AZURE_STORAGE_CONNECTION_STRING"]
                                                         ).create_container("backups")
            return
        except Exception:  # noqa: BLE001
            time.sleep(0.2)
    raise RuntimeError("the store did not come up")


def race(store):
    """Eight contenders for one new key, then eight for one token: exactly one of each wins."""
    with futures.ThreadPoolExecutor(8) as pool:
        won = list(pool.map(lambda i: store.create("race/lock", f"owner-{i}".encode()), range(8)))
        assert won.count(True) == 1, won
        token = store.get("race/lock", 100)[1]
        won = list(pool.map(lambda i: store.replace("race/lock", f"next-{i}".encode(), token), range(8)))
        assert won.count(True) == 1, won
    store.delete(["race/lock"])


def run(args):
    tag = secrets.token_hex(3)
    names = {"store": f"{PREFIX}-{args.store}-{tag}", "server": f"{PREFIX}-server-{tag}",
             "data": f"{PREFIX}-data-{tag}"}
    root = Path(tempfile.mkdtemp(prefix=f"{PREFIX}-"))
    checkpoints, restored = root / "checkpoints", root / "restored"
    checkpoints.mkdir()
    restored.mkdir()
    user, password = "s3b-test", secrets.token_hex(16)
    small = ["--env", "BRAINWIRE_MEMORY_CACHE=128MiB", "--env", "BRAINWIRE_MEMORY_MEMTABLES=32MiB"]
    try:
        docker("volume", "create", names["data"])
        mount = ["--mount", f"type=volume,src={names['data']},dst=/data"]
        for graph in ("default", "alpha", "beta"):
            docker("run", "--rm", *mount, *small, args.server_image, "db", "create", graph,
                   "--ontology", "/opt/brainwire/example-schema.json")
        endpoint, store_env = start_store(args, names, user, password)
        docker("run", "--detach", "--name", names["server"], "--publish", "127.0.0.1::7687", "--memory", args.server_memory,
               *mount, "--mount", f"type=bind,src={checkpoints},dst=/ckpt", *small,
               "-e", "BRAINWIRE_SERVER_CHECKPOINT_DIR=/ckpt", args.server_image, "serve",
               "--allow-unauthenticated-remote")
        bolt = "bolt://" + docker("port", names["server"], "7687/tcp").stdout.split("\n")[0].strip()
        env = dict(os.environ, PYTHONPATH=os.getcwd(), **store_env)
        os.environ.update(store_env)  # this process reads the store too
        make_bucket(args, store_env, endpoint)
        url = f"{args.store}://backups"
        store = backup_stores.open_store(url, endpoint)
        driver = GraphDatabase.driver(bolt, auth=None)
        for _ in range(100):
            try:
                driver.verify_connectivity()
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.2)

        where = ["--endpoint", endpoint] if endpoint else []

        def cli(*cli_args, check=True):
            return subprocess.run([sys.executable, "-m", "examples.python.s3_backup", *where, *cli_args],
                                  capture_output=True, text=True, env=env, check=check)

        def backup(*extra):
            result = cli("backup", "--uri", bolt, "--checkpoint-root", str(checkpoints), *extra, f"{url}/prod")
            rows = {row["graph"]: row for row in map(json.loads, result.stdout.splitlines())}
            assert not any("error" in row for row in rows.values()), rows
            return rows

        def backups(graph):
            return s3_backup.backup_ids(store, f"prod/{graph}/")

        for graph in ("alpha", "beta"):
            load(driver, graph, 0, args.nodes)
        rows_at = {}
        first = backup()
        rows_at["first"] = {g: count(driver, g) for g in ("alpha", "beta")}
        report = {"first": {g: [r["files"], r["bytes"], r["uploaded_files"], r["uploaded_bytes"], r["seconds"]]
                            for g, r in first.items() if "files" in r}}
        assert all(first[g]["uploaded_bytes"] == first[g]["bytes"] for g in ("alpha", "beta")), first
        assert os.listdir(checkpoints) == [], "local checkpoints must be removed"
        # Nothing changed: a small record, and few or no files. The first copy after a load can
        # still differ, because the server goes on compacting in the background, so settle first.
        backup()
        same = backup()
        report["unchanged"] = {g: [r["files"], r["bytes"], r["uploaded_files"], r["uploaded_bytes"], r["seconds"]]
                               for g, r in same.items() if "files" in r}
        assert all(same[g]["uploaded_bytes"] * 10 < same[g]["bytes"] for g in ("alpha", "beta")), same
        assert all(len(backups(g)) == 3 for g in ("alpha", "beta"))
        race(store)
        report["lock_race"] = "one winner of eight, for create and for replace"

        for graph in ("alpha", "beta"):
            load(driver, graph, args.nodes, args.nodes + 3000)
        # Kill a backup that holds the lock and a local checkpoint, before its manifest.
        before = {g: len(backups(g)) for g in ("alpha", "beta")}
        proc = subprocess.Popen([sys.executable, "-m", "examples.python.s3_backup", *where,
                                 "backup", "--uri", bolt, "--checkpoint-root", str(checkpoints),
                                 f"{url}/prod"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        killed = None
        while proc.poll() is None and killed is None:
            for graph in ("alpha", "beta"):
                if os.listdir(checkpoints) \
                        and store.get(f"prod/{graph}/lock", 1) is not None \
                        and len(backups(graph)) == before[graph]:
                    proc.kill()
                    killed = graph
                    break
        proc.wait()
        report["killed_mid_backup"] = killed
        # SIGKILL skips the cleanup: the next run of the graph removes what it left.
        report["leftover_local_checkpoints"] = len(os.listdir(checkpoints))
        if killed:
            assert len(backups(killed)) == before[killed]
            held = cli("backup", "--uri", bolt, "--checkpoint-root", str(checkpoints), "--graph", killed,
                       f"{url}/prod", check=False)
            assert held.returncode == 1 and "holds the lock" in held.stdout, held
            # An hour later the lock is stale and the next run takes it over; here the hour is zero.
            with patch.object(s3_backup, "STALE_LOCK", timedelta(0)):
                with s3_backup.Lock(store, f"prod/{killed}/") as lock:
                    lock.check()
                    # A write that names a token the lock does not have must be refused.
                    assert store.replace(f"prod/{killed}/lock", b"x", "1") is False, "the store ignores the token"
            report["stale_lock_taken_over"] = True
        second = backup()
        assert os.listdir(checkpoints) == [], "the dead run's checkpoint must be gone"
        # A file large enough to go up in parts.
        large = root / "large"
        large.mkdir()
        (large / "CURRENT").write_bytes(b"MANIFEST-000001\n")
        with (large / "000001.sst").open("wb") as out:
            for _ in range(args.large_mib):
                out.write(os.urandom(1 << 20))
        cli("upload", str(large), f"{url}/large/g")
        cli("restore", f"{url}/large/g", str(root / "large-back"))
        assert (root / "large-back" / "000001.sst").read_bytes() == (large / "000001.sst").read_bytes()
        report["parts_mib"] = args.large_mib
        rows_at["second"] = {g: count(driver, g) for g in ("alpha", "beta")}
        report["second"] = {g: [r["files"], r["bytes"], r["uploaded_files"], r["uploaded_bytes"], r["seconds"]]
                            for g, r in second.items() if "files" in r}
        assert all(second[g]["uploaded_bytes"] < second[g]["bytes"] for g in ("alpha", "beta")), second
        for graph in ("alpha", "beta"):
            load(driver, graph, args.nodes + 3000, args.nodes + 3500)
        third = backup()
        rows_at["third"] = {g: count(driver, g) for g in ("alpha", "beta")}
        report["third"] = {g: [r["files"], r["bytes"], r["uploaded_files"], r["uploaded_bytes"], r["seconds"]]
                           for g, r in third.items() if "files" in r}
        assert os.listdir(checkpoints) == []

        status = cli("status", f"{url}/prod", "--max-age", "1")
        assert status.returncode == 0, status.stdout
        ids = backups("alpha")
        assert len(ids) == 5, ids  # first, settle, unchanged, second, third
        dry = json.loads(cli("prune", f"{url}/prod/alpha", "--keep", "2", "--dry-run").stdout)
        objects_before = len(s3_backup.sizes(store, "prod/alpha/objects/"))
        pruned = json.loads(cli("prune", f"{url}/prod/alpha", "--keep", "2").stdout)
        assert dry["deleted_objects"] == pruned["deleted_objects"] > 0
        report["prune"] = {"objects_before": objects_before, "deleted_backups": len(pruned["deleted_backups"]),
                           "deleted_objects": pruned["deleted_objects"]}
        assert backups("alpha") == ids[3:]

        for tag_, which in (("older", "second"), ("newer", "third")):
            result = json.loads(cli("restore", f"{url}/prod/alpha", str(restored / f"alpha_{tag_}"),
                                    "--backup", ids[3 if which == "second" else 4]).stdout)
            checked = json.loads(docker(
                "run", "--rm", "--mount", f"type=bind,src={restored},dst=/data", args.server_image,
                "db", "check", f"alpha_{tag_}", "--json").stdout)
            assert checked["status"] == "ok", checked
            out = json.loads(docker(
                "run", "--rm", "--mount", f"type=bind,src={restored},dst=/data", args.server_image,
                "cypher", "--database", f"/data/alpha_{tag_}", "--query",
                "MATCH (c:Customer) RETURN count(*)").stdout)["rows"]
            assert out == [[rows_at[which]["alpha"]]], (out, rows_at)
            report[f"restore_{tag_}"] = {"files": result["files"], "check": checked["status"], "rows": out[0][0]}
        refused = cli("restore", f"{url}/prod/alpha", str(restored / "alpha_gone"), "--backup", ids[0],
                      check=False)
        assert refused.returncode == 1 and not (restored / "alpha_gone").exists()
        report["pruned_backup_refused"] = True
        # A damaged object: same size, other bytes. The restore must refuse it and leave nothing behind.
        files = s3_backup.parse_manifest(s3_backup.read(store, f"prod/alpha/backups/{ids[4]}.json"), "alpha")
        name, (size, digest) = max(files.items(), key=lambda item: item[1][0])
        store.put(f"prod/alpha/objects/{digest}", b"x" * size)
        damaged = cli("restore", f"{url}/prod/alpha", str(restored / "alpha_damaged"), check=False)
        assert damaged.returncode == 1 and "mismatch" in damaged.stderr, damaged
        assert not (restored / "alpha_damaged").exists() and not (restored / "alpha_damaged.partial").exists()
        report["damaged_object_refused"] = name
        print(json.dumps({"status": "ok", "nodes": args.nodes, **report, "rows_at": rows_at}))
    finally:
        docker("rm", "--force", "--volumes", names["store"], names["server"], check=False)
        docker("volume", "rm", "--force", names["data"], check=False)
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-image", required=True)
    parser.add_argument("--store", choices=("s3", "gs", "az"), default="s3",
                        help="MinIO, fake-gcs-server or Azurite")
    parser.add_argument("--image", "--minio-image", dest="image", required=True, help="image of the store")
    parser.add_argument("--minio-entrypoint")
    parser.add_argument("--nodes", type=int, default=200_000)
    parser.add_argument("--large-mib", type=int, default=200, help="size of the file that goes up in parts")
    parser.add_argument("--server-memory", default="2g")
    run(parser.parse_args())
