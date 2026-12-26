"""Incremental Brainwire backups in S3-compatible storage.

    s3_backup.py backup --uri bolt://host:7687 --checkpoint-root DIR s3://bucket/prefix [--keep N]
    s3_backup.py upload CHECKPOINT_DIR s3://bucket/prefix/GRAPH
    s3_backup.py status s3://bucket/prefix [--max-age HOURS]
    s3_backup.py retire s3://bucket/prefix/GRAPH
    s3_backup.py restore s3://bucket/prefix/GRAPH LOCAL_DIR [--backup ID]
    s3_backup.py prune s3://bucket/prefix/GRAPH --keep N [--dry-run]

Layout under s3://bucket/prefix/GRAPH/: objects/<sha256> (each distinct file once),
backups/<time>-<id>.json (a manifest, written last: a backup exists only if its
manifest does) and lock (one writer at a time). SST files never change, so a later
backup sends only the files the bucket does not have yet.
"""
import argparse
import concurrent.futures as futures
from contextlib import closing, nullcontext
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import hashlib
import itertools
import json
import os
from pathlib import Path
import secrets
import shutil
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

from examples.python import checkpoint_backup as local
from examples.python import s3_checkpoint as old

FORMAT = "brainwire-s3-backup/1"
MAX_MANIFEST = 256 << 20
STALE_LOCK = timedelta(hours=1)  # a live run renews its lock every RENEW seconds
RENEW = 300
WORKERS = 8
OBJECTS, BACKUPS, LOCK, RETIRED = "objects/", "backups/", "lock", "retired"
MAPPING = "mapping.json"  # the only file in a backup of a virtual graph


def location(uri, graph=False):
    parsed = urlsplit(uri)
    parts = [part for part in parsed.path.split("/") if part] if parsed.path not in ("", "/") else []
    if (parsed.scheme != "s3" or not parsed.netloc or parsed.query or parsed.fragment
            or parsed.path.endswith("//") or not all(old.SAFE_NAME.fullmatch(part) for part in parts)
            or (graph and not parts)):
        raise ValueError("expected s3://bucket/prefix" + ("/GRAPH" if graph else "") + " with ASCII names")
    return parsed.netloc, "".join(part + "/" for part in parts)


def status_of(exc):
    return getattr(exc, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")


def list_keys(client, bucket, prefix, **extra):
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix, **extra)
    for page in pages:
        yield page
    # no page cap: a billion-item graph has millions of objects


def sizes(client, bucket, prefix):
    return {item["Key"][len(prefix):]: (item["Size"], item["LastModified"])
            for page in list_keys(client, bucket, prefix) for item in page.get("Contents", [])}


def pmap(fn, items):
    """Ordered parallel map over WORKERS threads with a bounded window of pending items."""
    items = iter(items)
    with futures.ThreadPoolExecutor(WORKERS) as pool:
        pending = [pool.submit(fn, item) for item in itertools.islice(items, 2 * WORKERS)]
        while pending:
            result = pending.pop(0).result()
            for item in itertools.islice(items, 1):
                pending.append(pool.submit(fn, item))
            yield result


def read(client, bucket, key, limit=MAX_MANIFEST):
    response = client.get_object(Bucket=bucket, Key=key)
    with closing(response["Body"]) as body:
        raw = body.read(limit + 1)
    if len(raw) > limit:
        raise ValueError(f"{key} is too large")
    return raw


# --- lock -----------------------------------------------------------------

class Lock:
    """One writer per graph. A run that dies stops renewing, and an hour later the next takes over."""

    def __init__(self, client, bucket, prefix):
        self.client, self.at = client, {"Bucket": bucket, "Key": prefix + LOCK}
        self.owner, self.done = secrets.token_hex(16).encode(), threading.Event()

    def __enter__(self):
        try:
            self.client.put_object(**self.at, Body=self.owner, IfNoneMatch="*")
        except Exception as exc:
            if status_of(exc) not in (409, 412):
                raise
            self._take_over()
        self.thread = threading.Thread(target=self._renew, daemon=True)
        self.thread.start()
        return self

    def _take_over(self):
        head = self.client.head_object(**self.at)
        # The store's clock, not ours: its Date header against the object's LastModified.
        now = parsedate_to_datetime(head["ResponseMetadata"]["HTTPHeaders"]["date"])
        if now - head["LastModified"] < STALE_LOCK:
            raise RuntimeError("another backup or prune holds the lock on this graph")
        try:
            self.client.put_object(**self.at, Body=self.owner, IfMatch=head["ETag"])
        except Exception as exc:
            if status_of(exc) in (404, 409, 412):
                raise RuntimeError("another backup or prune took the stale lock first") from exc
            raise

    def _etag(self):
        """The lock's ETag while it is ours, else None."""
        try:
            response = self.client.get_object(**self.at)
        except Exception as exc:
            if status_of(exc) == 404:
                return None
            raise
        with closing(response["Body"]) as body:
            return response["ETag"] if body.read(256) == self.owner else None

    def _renew(self):
        while not self.done.wait(RENEW):
            try:
                etag = self._etag()
                if etag is None:
                    return  # taken: check() stops the run before it writes
                self.client.put_object(**self.at, Body=self.owner, IfMatch=etag)
            except Exception:  # noqa: BLE001
                continue  # a passing fault: eleven more tries before the lock goes stale

    def check(self):
        if self._etag() is None:
            raise RuntimeError("lost the lock on this graph: stopping without writing")

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()
        if self._etag() is not None:
            self.client.delete_object(**self.at)


# --- manifests ------------------------------------------------------------

def parse_manifest(raw, graph=None):
    manifest = json.loads(raw)
    entries = manifest.get("files") if isinstance(manifest, dict) else None
    if (not isinstance(entries, list) or manifest.get("format") != FORMAT
            or (graph is not None and manifest.get("graph") != graph)):
        raise ValueError("invalid backup manifest")
    files = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("invalid backup manifest entry")
        name, size, digest = entry.get("path"), entry.get("size"), entry.get("sha256")
        if (not isinstance(name, str) or not old.SAFE_NAME.fullmatch(name) or name in files
                or type(size) is not int or size < 0
                or not isinstance(digest, str) or not old.SHA256.fullmatch(digest)):
            raise ValueError("invalid backup manifest entry")
        files[name] = (size, digest)
    if "CURRENT" not in files and set(files) != {MAPPING}:
        raise ValueError("backup manifest is missing CURRENT")
    return files


def backup_ids(client, bucket, prefix):
    return sorted(key[:-5] for key in sizes(client, bucket, prefix + BACKUPS) if key.endswith(".json"))


# --- upload ---------------------------------------------------------------

def transfer_config():
    # One thread per file (files run side by side) and 64 MiB parts keep memory bounded.
    from boto3.s3.transfer import TransferConfig

    return TransferConfig(use_threads=False, multipart_chunksize=64 << 20)


def upload(client, source, uri, receipt=None, lock=None):
    """Upload what the bucket lacks, then write the manifest. Return a summary dict."""
    started = time.monotonic()
    source = Path(source)
    bucket, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    paths = list(local._files(source))
    names = [path.name for path in paths]
    if (source.is_symlink() or any(path.parent != source for path in paths)
            or not ("CURRENT" in names or names == [MAPPING])):
        raise ValueError(f"{source} is not a flat checkpoint directory")
    with nullcontext(lock) if lock else Lock(client, bucket, prefix) as lock:
        have = {key: size for key, (size, _) in sizes(client, bucket, prefix + OBJECTS).items()}
        sent, claimed, mutex = [0, 0], set(), threading.Lock()
        config = transfer_config()

        def one(path):
            digest = local._sha256(path)
            size = path.stat().st_size
            with mutex:  # two files with the same content are sent once
                fresh = have.get(digest) != size and digest not in claimed
                claimed.add(digest)
            if fresh:
                client.upload_file(str(path), bucket, prefix + OBJECTS + digest,
                                   ExtraArgs={"ChecksumAlgorithm": "SHA256"}, Config=config)
                with mutex:
                    sent[0] += 1
                    sent[1] += size
            return {"path": path.name, "size": size, "sha256": digest}

        entries = list(pmap(one, sorted(paths)))
        manifest = {"format": FORMAT, "graph": graph, "receipt": receipt or {"name": source.name},
                    "created": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": entries}
        parse_manifest(json.dumps(manifest))
        backup = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"
        lock.check()
        client.put_object(Bucket=bucket, Key=f"{prefix}{BACKUPS}{backup}.json", IfNoneMatch="*",
                          Body=json.dumps(manifest, sort_keys=True).encode())
    return {"graph": graph, "backup": backup, "files": len(entries),
            "bytes": sum(entry["size"] for entry in entries), "uploaded_files": sent[0],
            "uploaded_bytes": sent[1], "seconds": round(time.monotonic() - started, 2)}


# --- restore --------------------------------------------------------------

def restore(client, uri, destination, backup=None):
    bucket, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    destination = Path(destination)
    partial = destination.with_name(destination.name + ".partial")
    if destination.exists() or destination.is_symlink() or partial.exists() or partial.is_symlink():
        raise FileExistsError(f"{destination} or {partial} already exists")
    ids = backup_ids(client, bucket, prefix)
    backup = backup or (ids[-1] if ids else None)
    if backup not in ids:
        raise ValueError(f"no such backup: {backup}")
    files = parse_manifest(read(client, bucket, f"{prefix}{BACKUPS}{backup}.json"), graph)
    if shutil.disk_usage(destination.parent).free < sum(size for size, _ in files.values()):
        raise ValueError("insufficient free space to restore the backup")
    partial.mkdir(mode=0o700)
    try:
        def fetch(item):
            name, (size, digest) = item
            old.download_file(client, bucket, prefix + OBJECTS + digest, partial / name, size, digest)

        for _ in pmap(fetch, files.items()):
            pass
        local._fsync(partial)
        old.publish_directory(partial, destination)
    except BaseException:
        shutil.rmtree(partial, ignore_errors=True)
        raise
    local._fsync(destination.parent)
    return {"graph": graph, "backup": backup, "files": len(files)}


# --- prune ----------------------------------------------------------------

def delete_batches(client, bucket, keys, lock):
    keys = list(keys)
    for start in range(0, len(keys), 1000):
        lock.check()
        result = client.delete_objects(Bucket=bucket, Delete={
            "Objects": [{"Key": key} for key in keys[start:start + 1000]], "Quiet": True})
        if result.get("Errors"):
            raise RuntimeError(f"delete failed: {result['Errors'][0]}")


def prune(client, uri, keep, dry_run=False, lock=None):
    if keep < 1:
        raise ValueError("keep must be at least 1")
    bucket, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    with nullcontext(lock) if lock or dry_run else Lock(client, bucket, prefix) as lock:
        ids = backup_ids(client, bucket, prefix)
        old_ids, kept = ids[:-keep], ids[-keep:]
        if not kept:
            raise ValueError("no backups found: refusing to delete objects")
        # Every remaining manifest must parse, or nothing is deleted.
        needed = {digest for backup in kept for _, digest in parse_manifest(
            read(client, bucket, f"{prefix}{BACKUPS}{backup}.json"), graph).values()}
        stale = [key for key in sizes(client, bucket, prefix + OBJECTS) if key not in needed]
        report = {"graph": graph, "kept": kept, "deleted_backups": old_ids, "deleted_objects": len(stale)}
        if not dry_run:
            delete_batches(client, bucket, [f"{prefix}{BACKUPS}{i}.json" for i in old_ids], lock)
            delete_batches(client, bucket, [prefix + OBJECTS + key for key in stale], lock)
        return report


# --- status ---------------------------------------------------------------

def status(client, uri, max_age=None, graphs=()):
    bucket, prefix = location(uri)
    found = {part["Prefix"][len(prefix):-1] for page in list_keys(client, bucket, prefix, Delimiter="/")
             for part in page.get("CommonPrefixes", [])} | set(graphs)
    now, rows, failed = datetime.now(timezone.utc), [], False
    for graph in sorted(found):
        gprefix = f"{prefix}{graph}/"
        listing = {key: info for key, info in sizes(client, bucket, gprefix + BACKUPS).items()
                   if key.endswith(".json")}
        row = {"graph": graph, "backups": len(listing), "backup": None}
        for key in sorted(listing, reverse=True):  # newest manifest that parses
            try:
                files = parse_manifest(read(client, bucket, gprefix + BACKUPS + key), graph)
            except Exception:  # noqa: BLE001
                row["skipped_unreadable"] = key[:-5]
                continue
            age = (now - listing[key][1]).total_seconds() / 3600
            row.update(backup=key[:-5], age_hours=round(age, 2), bytes=sum(s for s, _ in files.values()))
            break
        ended = [when for _, when in sizes(client, bucket, gprefix + RETIRED).values()]
        if ended and listing and graph not in graphs and max(ended) >= max(w for _, w in listing.values()):
            rows.append({**row, "retired": True})
            continue
        if row["backup"] is None or (max_age is not None and row["age_hours"] > max_age):
            failed = True
            row["problem"] = "no good backup" if row["backup"] is None else f"older than {max_age} hours"
        rows.append(row)
    if not rows:
        failed = True
    return rows, failed


def retire(client, uri):
    """Say that a graph was dropped on purpose: `status` stops asking for new backups of it."""
    bucket, prefix = location(uri, graph=True)
    ids = backup_ids(client, bucket, prefix)
    if not ids:
        raise ValueError("no backups found: nothing to retire")
    client.put_object(Bucket=bucket, Key=prefix + RETIRED, Body=b"{}")
    return {"graph": prefix.rstrip("/").rsplit("/", 1)[-1], "retired": True, "backups": len(ids)}


# --- backup (online) --------------------------------------------------------

def bolt_auth():
    user, password = os.environ.get("BRAINWIRE_BOLT_USER"), os.environ.get("BRAINWIRE_BOLT_PASSWORD")
    if user or password:
        return user, password
    from examples.python.connection import auth_from_env
    return auth_from_env()


def backup_mapping(client, graph, target, keep, lock):
    """A virtual graph has no store: its definition, which the default graph gives, is the backup."""
    try:
        with graph.driver.session() as session:
            found = session.run("CALL dbms.vgraph.show($name) YIELD mapping", name=graph.database).single(strict=True)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("cannot read the definition of a virtual graph (needs Brainwire 0.46 and an "
                           f"instance admin): {exc}") from exc
    with tempfile.TemporaryDirectory(prefix="brainwire-mapping-") as directory:
        (Path(directory) / MAPPING).write_text(found["mapping"])
        row = upload(client, directory, target, {"virtual": True}, lock)
    if keep is not None:
        prune(client, target, keep, lock=lock)
    return {**row, "virtual": True}


def backup_one(client, graph, target, root, keep, lock):
    # Named after the target, and made under its lock: one found here is of a run that died, and
    # it keeps the disk space of files the graph has since replaced.
    prefix = f"s3b-{hashlib.sha256(target.encode()).hexdigest()[:16]}-"
    for left in root.glob(prefix + "*"):
        shutil.rmtree(left)
    checkpoint = root / (prefix + secrets.token_hex(4))
    try:
        receipt = graph.checkpoint(checkpoint.name)
    except Exception as exc:  # noqa: BLE001
        if "only catalog procedures run on a virtual graph" in str(exc):
            return backup_mapping(client, graph, target, keep, lock)
        raise
    try:
        row = upload(client, checkpoint, target, receipt, lock)
        if keep is not None:
            prune(client, target, keep, lock=lock)
    finally:
        shutil.rmtree(checkpoint)
    return row


def backup_all(client, uri, destination, checkpoint_root, graphs=(), keep=None, tls_ca=None):
    """Back up every graph (or GRAPHS); one JSON-able row each. Failures do not stop the rest."""
    from brainwire.client import GraphClient
    from examples.python.connection import bolt_connection_options
    from neo4j import GraphDatabase

    bucket, prefix = location(destination)
    endpoint, options = bolt_connection_options(uri, tls_ca)
    rows = []
    with GraphDatabase.driver(endpoint, auth=bolt_auth(), **options) as driver:
        if not graphs:
            with driver.session() as session:
                graphs = [row["name"] for row in session.run("SHOW DATABASES")]
        for graph in graphs:
            target = f"s3://{bucket}/{prefix}{graph}"
            try:
                location(target, graph=True)
                with Lock(client, bucket, f"{prefix}{graph}/") as lock:
                    row = backup_one(client, GraphClient(driver, graph), target, Path(checkpoint_root), keep, lock)
            except Exception as exc:  # noqa: BLE001
                row = {"error": f"{type(exc).__name__}: {exc}"}
            rows.append({"graph": graph, **row})
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--endpoint", help="custom S3 endpoint, such as an HTTPS MinIO address")
    parser.add_argument("--ca-bundle", help="PEM CA bundle for verification")
    commands = parser.add_subparsers(dest="command", required=True)
    cmd = commands.add_parser("backup", help="checkpoint and upload every graph")
    cmd.add_argument("destination")
    cmd.add_argument("--uri", required=True, help="bolt:// address of the server")
    cmd.add_argument("--tls-ca", help="PEM CA file for bolt:// TLS")
    cmd.add_argument("--checkpoint-root", required=True, help="the server's checkpoint_dir, as seen here")
    cmd.add_argument("--graph", action="append", default=[], help="only this graph (repeatable)")
    cmd.add_argument("--keep", type=int, help="then keep only the newest N backups of each graph")
    cmd = commands.add_parser("upload", help="upload a checkpoint directory that already exists")
    cmd.add_argument("source")
    cmd.add_argument("graph_uri")
    cmd = commands.add_parser("status", help="newest good backup of each graph")
    cmd.add_argument("destination")
    cmd.add_argument("--max-age", type=float, help="hours; older counts as a failure")
    cmd.add_argument("--graph", action="append", default=[], help="graph that must have a backup")
    cmd = commands.add_parser("retire", help="the graph was dropped: keep its backups, end its alert")
    cmd.add_argument("graph_uri")
    cmd = commands.add_parser("restore", help="verify and download into a new directory")
    cmd.add_argument("graph_uri")
    cmd.add_argument("destination")
    cmd.add_argument("--backup", help="backup id (default: the newest)")
    cmd = commands.add_parser("prune", help="delete old backups and the objects only they used")
    cmd.add_argument("graph_uri")
    cmd.add_argument("--keep", type=int, required=True)
    cmd.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError:
        parser.exit(1, "S3 backups require boto3 (python -m pip install 'boto3>=1.36,<2')\n")
    try:
        options = old.client_options(args.endpoint, args.ca_bundle)
        with closing(boto3.client("s3", config=old.client_config(args.endpoint), **options)) as client:
            if args.command == "backup":
                rows = backup_all(client, args.uri, args.destination, args.checkpoint_root,
                                  args.graph, args.keep, args.tls_ca)
                failed = any("error" in row for row in rows)
            elif args.command == "status":
                rows, failed = status(client, args.destination, args.max_age, args.graph)
            else:
                failed = False
                rows = [{"upload": lambda: upload(client, args.source, args.graph_uri),
                         "retire": lambda: retire(client, args.graph_uri),
                         "restore": lambda: restore(client, args.graph_uri, args.destination, args.backup),
                         "prune": lambda: prune(client, args.graph_uri, args.keep, args.dry_run)}[args.command]()]
    except (ValueError, RuntimeError, OSError, BotoCoreError, ClientError) as exc:
        parser.exit(1, f"{exc}\n")
    for row in rows:
        print(json.dumps(row))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
