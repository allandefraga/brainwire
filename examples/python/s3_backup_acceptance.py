"""Acceptance run for s3_backup.py: a real server and MinIO in disposable containers.

    python -m examples.python.s3_backup_acceptance --server-image IMAGE --minio-image IMAGE \\
        [--minio-entrypoint /opt/bitnami/minio/bin/minio] [--nodes 200000]

Loads two graphs, backs them up twice, kills one backup half way, prunes, restores the
older and the newer backup and compares `brainwire db check` and row counts.
Every container and volume is named s3b-* and removed at the end.
"""
import argparse
from datetime import timedelta
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import boto3
from botocore.config import Config
from neo4j import GraphDatabase

from examples.python import s3_backup

PREFIX = "s3b"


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


def run(args):
    tag = secrets.token_hex(3)
    names = {"minio": f"{PREFIX}-minio-{tag}", "server": f"{PREFIX}-server-{tag}", "data": f"{PREFIX}-data-{tag}"}
    root = Path(tempfile.mkdtemp(prefix=f"{PREFIX}-"))
    checkpoints, restored = root / "checkpoints", root / "restored"
    checkpoints.mkdir()
    restored.mkdir()
    user, password = "s3b-test", secrets.token_hex(16)
    env = dict(os.environ, AWS_ACCESS_KEY_ID=user, AWS_SECRET_ACCESS_KEY=password, AWS_DEFAULT_REGION="us-east-1",
               PYTHONPATH=os.getcwd())
    small = ["--env", "BRAINWIRE_MEMORY_CACHE=256MiB", "--env", "BRAINWIRE_MEMORY_MEMTABLES=64MiB"]
    try:
        docker("volume", "create", names["data"])
        mount = ["--mount", f"type=volume,src={names['data']},dst=/data"]
        for graph in ("default", "alpha", "beta"):
            docker("run", "--rm", *mount, *small, args.server_image, "db", "create", graph,
                   "--ontology", "/opt/brainwire/example-schema.json")
        entry = ["--entrypoint", args.minio_entrypoint] if args.minio_entrypoint else []
        docker("run", "--detach", "--name", names["minio"], "--publish", "127.0.0.1::9000", "--memory", "512m",
               "--tmpfs", "/data:mode=0700,uid=1001,gid=1001,size=1g", "--user", "1001:1001",
               "-e", f"MINIO_ROOT_USER={user}", "-e", f"MINIO_ROOT_PASSWORD={password}",
               *entry, args.minio_image, "server", "/data")
        docker("run", "--detach", "--name", names["server"], "--publish", "127.0.0.1::7687", "--memory", "2g",
               *mount, "--mount", f"type=bind,src={checkpoints},dst=/ckpt", *small,
               "-e", "BRAINWIRE_SERVER_CHECKPOINT_DIR=/ckpt", args.server_image, "serve",
               "--allow-unauthenticated-remote")
        endpoint = "http://" + docker("port", names["minio"], "9000/tcp").stdout.split("\n")[0].strip()
        bolt = "bolt://" + docker("port", names["server"], "7687/tcp").stdout.split("\n")[0].strip()
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=user,
                          aws_secret_access_key=password,
                          config=Config(s3={"addressing_style": "path"}, proxies={}))
        for _ in range(100):
            try:
                s3.create_bucket(Bucket="backups")
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.2)
        driver = GraphDatabase.driver(bolt, auth=None)
        for _ in range(100):
            try:
                driver.verify_connectivity()
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.2)

        def cli(*cli_args, check=True):
            return subprocess.run([sys.executable, "-m", "examples.python.s3_backup", "--endpoint", endpoint,
                                   *cli_args], capture_output=True, text=True, env=env, check=check)

        def backup(*extra):
            result = cli("backup", "--uri", bolt, "--checkpoint-root", str(checkpoints), *extra, "s3://backups/prod")
            rows = {row["graph"]: row for row in map(json.loads, result.stdout.splitlines())}
            assert not any("error" in row for row in rows.values()), rows
            return rows

        def backups(graph):
            return s3_backup.backup_ids(s3, "backups", f"prod/{graph}/")

        for graph in ("alpha", "beta"):
            load(driver, graph, 0, args.nodes)
        rows_at = {}
        first = backup()
        rows_at["first"] = {g: count(driver, g) for g in ("alpha", "beta")}
        report = {"first": {g: [r["files"], r["bytes"], r["uploaded_files"], r["uploaded_bytes"], r["seconds"]]
                            for g, r in first.items() if "files" in r}}
        assert all(first[g]["uploaded_bytes"] == first[g]["bytes"] for g in ("alpha", "beta")), first
        assert os.listdir(checkpoints) == [], "local checkpoints must be removed"

        for graph in ("alpha", "beta"):
            load(driver, graph, args.nodes, args.nodes + 3000)
        # Kill a backup that holds the lock and a local checkpoint, before its manifest.
        before = {g: len(backups(g)) for g in ("alpha", "beta")}
        proc = subprocess.Popen([sys.executable, "-m", "examples.python.s3_backup", "--endpoint", endpoint,
                                 "backup", "--uri", bolt, "--checkpoint-root", str(checkpoints),
                                 "s3://backups/prod"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        killed = None
        while proc.poll() is None and killed is None:
            for graph in ("alpha", "beta"):
                if os.listdir(checkpoints) \
                        and s3.list_objects_v2(Bucket="backups", Prefix=f"prod/{graph}/lock").get("KeyCount") \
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
                       "s3://backups/prod", check=False)
            assert held.returncode == 1 and "holds the lock" in held.stdout, held
            # An hour later the lock is stale and the next run takes it over; here the hour is zero.
            with patch.object(s3_backup, "STALE_LOCK", timedelta(0)):
                with s3_backup.Lock(s3, "backups", f"prod/{killed}/") as lock:
                    lock.check()
                    try:
                        s3.put_object(Bucket="backups", Key=f"prod/{killed}/lock", Body=b"x", IfMatch='"0"')
                    except s3.exceptions.ClientError as exc:
                        assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == 412, exc
                    else:
                        raise AssertionError("the store ignores If-Match")
            report["stale_lock_taken_over"] = True
        second = backup()
        assert os.listdir(checkpoints) == [], "the dead run's checkpoint must be gone"
        # A file large enough to go up in parts.
        large = root / "large"
        large.mkdir()
        (large / "CURRENT").write_bytes(b"MANIFEST-000001\n")
        with (large / "000001.sst").open("wb") as out:
            for _ in range(200):
                out.write(os.urandom(1 << 20))
        cli("upload", str(large), "s3://backups/large/g")
        cli("restore", "s3://backups/large/g", str(root / "large-back"))
        assert (root / "large-back" / "000001.sst").read_bytes() == (large / "000001.sst").read_bytes()
        report["parts_mib"] = 200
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

        status = cli("status", "s3://backups/prod", "--max-age", "1")
        assert status.returncode == 0, status.stdout
        ids = backups("alpha")
        assert len(ids) == 3, ids
        dry = json.loads(cli("prune", "s3://backups/prod/alpha", "--keep", "2", "--dry-run").stdout)
        objects_before = len(s3_backup.sizes(s3, "backups", "prod/alpha/objects/"))
        pruned = json.loads(cli("prune", "s3://backups/prod/alpha", "--keep", "2").stdout)
        assert dry["deleted_objects"] == pruned["deleted_objects"] > 0
        report["prune"] = {"objects_before": objects_before, "deleted_backups": len(pruned["deleted_backups"]),
                           "deleted_objects": pruned["deleted_objects"]}
        assert backups("alpha") == ids[1:]

        for tag_, which in (("older", "second"), ("newer", "third")):
            result = json.loads(cli("restore", "s3://backups/prod/alpha", str(restored / f"alpha_{tag_}"),
                                    "--backup", ids[1 if which == "second" else 2]).stdout)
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
        refused = cli("restore", "s3://backups/prod/alpha", str(restored / "alpha_gone"), "--backup", ids[0],
                      check=False)
        assert refused.returncode == 1 and not (restored / "alpha_gone").exists()
        report["pruned_backup_refused"] = True
        print(json.dumps({"status": "ok", "nodes": args.nodes, **report, "rows_at": rows_at}))
    finally:
        docker("rm", "--force", "--volumes", names["minio"], names["server"], check=False)
        docker("volume", "rm", "--force", names["data"], check=False)
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server-image", required=True)
    parser.add_argument("--minio-image", required=True)
    parser.add_argument("--minio-entrypoint")
    parser.add_argument("--nodes", type=int, default=200_000)
    run(parser.parse_args())
