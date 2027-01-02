"""Incremental Brainwire backups in S3, Google Cloud Storage or Azure Blob Storage.

    s3_backup.py backup --uri bolt://host:7687 --checkpoint-root DIR s3://bucket/prefix [--keep N]
    s3_backup.py upload CHECKPOINT_DIR s3://bucket/prefix/GRAPH
    s3_backup.py status s3://bucket/prefix [--max-age HOURS]
    s3_backup.py retire s3://bucket/prefix/GRAPH
    s3_backup.py restore s3://bucket/prefix/GRAPH LOCAL_DIR [--backup ID]
    s3_backup.py prune s3://bucket/prefix/GRAPH --keep N [--dry-run]

The URL picks the store: s3://bucket/prefix, gs://bucket/prefix or az://container/prefix.
Layout under s3://bucket/prefix/GRAPH/: objects/<sha256> (each distinct file once),
backups/<time>-<id>.json (a manifest, written last: a backup exists only if its
manifest does) and lock (one writer at a time). SST files never change, so a later
backup sends only the files the bucket does not have yet.
"""
import argparse
import concurrent.futures as futures
from contextlib import closing, nullcontext
from datetime import datetime, timedelta, timezone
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

from examples.python import backup_stores
from examples.python import checkpoint_backup as local
from examples.python import s3_checkpoint as old
from examples.python.backup_stores import Missing, scrub

FORMAT = "brainwire-s3-backup/1"
MAX_MANIFEST = 256 << 20
STALE_LOCK = timedelta(hours=1)  # a live run renews its lock every RENEW seconds
RENEW = 30  # whatever --lock-timeout is here: another machine may use the shortest one
WORKERS = 8
OBJECTS, BACKUPS, LOCK, RETIRED = "objects/", "backups/", "lock", "retired"
MAPPING = "mapping.json"  # the only file in a backup of a virtual graph


def location(uri, graph=False):
    parsed = urlsplit(uri)
    parts = [part for part in parsed.path.split("/") if part] if parsed.path not in ("", "/") else []
    if (parsed.scheme not in backup_stores.SCHEMES or not parsed.netloc or parsed.query or parsed.fragment
            or parsed.path.endswith("//") or not all(old.SAFE_NAME.fullmatch(part) for part in parts)
            or (graph and not parts)):
        raise ValueError("expected s3://bucket/prefix, gs://bucket/prefix or az://container/prefix"
                         + ("/GRAPH" if graph else "") + " with ASCII names")
    return parsed.netloc, "".join(part + "/" for part in parts)


def sizes(store, prefix):
    return {key[len(prefix):]: found for key, found in store.list(prefix).items()}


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


def read(store, key, limit=MAX_MANIFEST):
    found = store.get(key, limit)
    if found is None:
        raise Missing(f"object not found: {key}")
    if len(found[0]) > limit:
        raise ValueError(f"{key} is too large")
    return found[0]


# --- lock -----------------------------------------------------------------

class Lock:
    """One writer per graph. A run that dies stops renewing, and an hour later the next takes over."""

    def __init__(self, store, prefix):
        self.store, self.key = store, prefix + LOCK
        self.owner, self.done = secrets.token_hex(16).encode(), threading.Event()

    def __enter__(self):
        # Refused and yet ours: the library sent the write again after losing the first answer.
        if not self.store.create(self.key, self.owner) and self._token() is None:
            self._take_over()
        self.thread = threading.Thread(target=self._renew, daemon=True)
        self.thread.start()
        return self

    def _take_over(self):
        found = self.store.age(self.key)
        if found is None:
            raise RuntimeError("the lock changed while it was being checked: run again")
        token, age = found
        if age < STALE_LOCK:
            raise RuntimeError("another backup or prune holds the lock on this graph")
        if not self.store.replace(self.key, self.owner, token):
            raise RuntimeError("another backup or prune took the stale lock first")

    def _token(self):
        """The lock's token while it is ours, else None."""
        found = self.store.get(self.key, 256)
        return found[1] if found and found[0] == self.owner else None

    def _renew(self):
        while not self.done.wait(RENEW):
            try:
                token = self._token()
                if token is None:
                    return  # taken: check() stops the run before it writes
                self.store.replace(self.key, self.owner, token)
            except Exception:  # noqa: BLE001
                continue  # a passing fault: five more tries before the shortest timeout

    def check(self):
        if self._token() is None:
            raise RuntimeError("lost the lock on this graph: stopping without writing")

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()
        if self._token() is not None:
            self.store.delete([self.key])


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


def backup_ids(store, prefix):
    return sorted(key[:-5] for key in sizes(store, prefix + BACKUPS) if key.endswith(".json"))


# --- upload ---------------------------------------------------------------

def upload(store, source, uri, receipt=None, lock=None):
    """Upload what the bucket lacks, then write the manifest. Return a summary dict."""
    started = time.monotonic()
    source = Path(source)
    _, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    paths = list(local._files(source))
    names = [path.name for path in paths]
    if (source.is_symlink() or any(path.parent != source for path in paths)
            or not ("CURRENT" in names or names == [MAPPING])):
        raise ValueError(f"{source} is not a flat checkpoint directory")
    with nullcontext(lock) if lock else Lock(store, prefix) as lock:
        have = {key: size for key, (size, _) in sizes(store, prefix + OBJECTS).items()}
        sent, claimed, mutex = [0, 0], set(), threading.Lock()

        def one(path):
            digest = local._sha256(path)
            size = path.stat().st_size
            with mutex:  # two files with the same content are sent once
                fresh = have.get(digest) != size and digest not in claimed
                claimed.add(digest)
            if fresh:
                store.upload(path, prefix + OBJECTS + digest)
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
        key, body = f"{prefix}{BACKUPS}{backup}.json", json.dumps(manifest, sort_keys=True).encode()
        if not store.create(key, body) and read(store, key) != body:  # as in Lock.__enter__
            raise RuntimeError("a backup with this id already exists: run again")
    return {"graph": graph, "backup": backup, "files": len(entries),
            "bytes": sum(entry["size"] for entry in entries), "uploaded_files": sent[0],
            "uploaded_bytes": sent[1], "seconds": round(time.monotonic() - started, 2)}


# --- restore --------------------------------------------------------------

def download(store, key, path, size, digest):
    """Download one object and check its size and SHA-256, the same on every store."""
    length, body = store.open(key)
    with closing(body):
        if length != size:
            raise ValueError(f"checkpoint file size mismatch: {path.name}")
        sha = hashlib.sha256()
        remaining = size
        with open(path, "xb", opener=local._open_private) as output:
            while remaining:
                data = body.read(min(old.CHUNK, remaining))
                if not data or len(data) > remaining:
                    break
                sha.update(data)
                output.write(data)
                remaining -= len(data)
            if remaining or body.read(1) or sha.hexdigest() != digest:
                raise ValueError(f"checkpoint file checksum mismatch: {path.name}")
    local._fsync(path)


def restore(store, uri, destination, backup=None):
    _, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    destination = Path(destination)
    partial = destination.with_name(destination.name + ".partial")
    if destination.exists() or destination.is_symlink() or partial.exists() or partial.is_symlink():
        raise FileExistsError(f"{destination} or {partial} already exists")
    ids = backup_ids(store, prefix)
    backup = backup or (ids[-1] if ids else None)
    if backup not in ids:
        raise ValueError(f"no such backup: {backup}")
    files = parse_manifest(read(store, f"{prefix}{BACKUPS}{backup}.json"), graph)
    if shutil.disk_usage(destination.parent).free < sum(size for size, _ in files.values()):
        raise ValueError("insufficient free space to restore the backup")
    partial.mkdir(mode=0o700)
    try:
        def fetch(item):
            name, (size, digest) = item
            download(store, prefix + OBJECTS + digest, partial / name, size, digest)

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

def delete_batches(store, keys, lock):
    keys = list(keys)
    for start in range(0, len(keys), 1000):
        lock.check()
        store.delete(keys[start:start + 1000])


def prune(store, uri, keep, dry_run=False, lock=None):
    if keep < 1:
        raise ValueError("keep must be at least 1")
    _, prefix = location(uri, graph=True)
    graph = prefix.rstrip("/").rsplit("/", 1)[-1]
    with nullcontext(lock) if lock or dry_run else Lock(store, prefix) as lock:
        ids = backup_ids(store, prefix)
        old_ids, kept = ids[:-keep], ids[-keep:]
        if not kept:
            raise ValueError("no backups found: refusing to delete objects")
        # Every remaining manifest must parse, or nothing is deleted.
        needed = {digest for backup in kept for _, digest in parse_manifest(
            read(store, f"{prefix}{BACKUPS}{backup}.json"), graph).values()}
        stale = [key for key in sizes(store, prefix + OBJECTS) if key not in needed]
        report = {"graph": graph, "kept": kept, "deleted_backups": old_ids, "deleted_objects": len(stale)}
        if not dry_run:
            delete_batches(store, [f"{prefix}{BACKUPS}{i}.json" for i in old_ids], lock)
            delete_batches(store, [prefix + OBJECTS + key for key in stale], lock)
        return report


# --- status ---------------------------------------------------------------

def status(store, uri, max_age=None, graphs=()):
    _, prefix = location(uri)
    found = {part[len(prefix):-1] for part in store.dirs(prefix)} | set(graphs)
    now, rows, failed = datetime.now(timezone.utc), [], False
    for graph in sorted(found):
        gprefix = f"{prefix}{graph}/"
        listing = {key: info for key, info in sizes(store, gprefix + BACKUPS).items()
                   if key.endswith(".json")}
        row = {"graph": graph, "backups": len(listing), "backup": None}
        for key in sorted(listing, reverse=True):  # newest manifest that parses
            try:
                files = parse_manifest(read(store, gprefix + BACKUPS + key), graph)
            except Exception:  # noqa: BLE001
                row["skipped_unreadable"] = key[:-5]
                continue
            age = (now - listing[key][1]).total_seconds() / 3600
            row.update(backup=key[:-5], age_hours=round(age, 2), bytes=sum(s for s, _ in files.values()))
            break
        ended = [when for _, when in sizes(store, gprefix + RETIRED).values()]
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


def retire(store, uri):
    """Say that a graph was dropped on purpose: `status` stops asking for new backups of it."""
    _, prefix = location(uri, graph=True)
    ids = backup_ids(store, prefix)
    if not ids:
        raise ValueError("no backups found: nothing to retire")
    store.put(prefix + RETIRED, b"{}")
    return {"graph": prefix.rstrip("/").rsplit("/", 1)[-1], "retired": True, "backups": len(ids)}


# --- backup (online) --------------------------------------------------------

def bolt_auth():
    user, password = os.environ.get("BRAINWIRE_BOLT_USER"), os.environ.get("BRAINWIRE_BOLT_PASSWORD")
    if user or password:
        return user, password
    from examples.python.connection import auth_from_env
    return auth_from_env()


def backup_mapping(store, graph, target, keep, lock):
    """A virtual graph has no store: its definition, which the default graph gives, is the backup."""
    try:
        with graph.driver.session() as session:
            found = session.run("CALL dbms.vgraph.show($name) YIELD mapping", name=graph.database).single(strict=True)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("cannot read the definition of a virtual graph (needs Brainwire 0.46 and an "
                           f"instance admin): {exc}") from exc
    with tempfile.TemporaryDirectory(prefix="brainwire-mapping-") as directory:
        (Path(directory) / MAPPING).write_text(found["mapping"])
        row = upload(store, directory, target, {"virtual": True}, lock)
    if keep is not None:
        prune(store, target, keep, lock=lock)
    return {**row, "virtual": True}


def backup_one(store, graph, target, root, keep, lock):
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
            return backup_mapping(store, graph, target, keep, lock)
        raise
    try:
        row = upload(store, checkpoint, target, receipt, lock)
        if keep is not None:
            prune(store, target, keep, lock=lock)
    finally:
        shutil.rmtree(checkpoint)
    return row


def backup_all(store, uri, destination, checkpoint_root, graphs=(), keep=None, tls_ca=None):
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
            target = f"{store.scheme}://{bucket}/{prefix}{graph}"
            try:
                location(target, graph=True)
                with Lock(store, f"{prefix}{graph}/") as lock:
                    row = backup_one(store, GraphClient(driver, graph), target, Path(checkpoint_root), keep, lock)
            except Exception as exc:  # noqa: BLE001
                row = {"error": scrub(f"{type(exc).__name__}: {exc}")}
            rows.append({"graph": graph, **row})
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--endpoint", help="custom endpoint: an HTTPS MinIO address for s3://, the "
                        "account URL for az:// (default: AZURE_STORAGE_ACCOUNT), an emulator for gs://")
    parser.add_argument("--ca-bundle", help="PEM CA bundle for verification (s3:// and az://)")
    parser.add_argument("--lock-timeout", type=float, default=60, metavar="MINUTES",
                        help="a lock not renewed for this long is taken over (default 60, at least 3)")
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
    if args.lock_timeout < 3:
        parser.error("--lock-timeout must be at least 3 minutes")
    global STALE_LOCK
    STALE_LOCK = timedelta(minutes=args.lock_timeout)
    url = args.destination if args.command in ("backup", "status") else args.graph_uri
    known, store = (ValueError, RuntimeError, OSError), None
    try:
        store = backup_stores.open_store(url, args.endpoint, args.ca_bundle)
        with closing(store):
            if args.command == "backup":
                rows = backup_all(store, args.uri, args.destination, args.checkpoint_root,
                                  args.graph, args.keep, args.tls_ca)
                failed = any("error" in row for row in rows)
            elif args.command == "status":
                rows, failed = status(store, args.destination, args.max_age, args.graph)
            else:
                failed = False
                rows = [{"upload": lambda: upload(store, args.source, args.graph_uri),
                         "retire": lambda: retire(store, args.graph_uri),
                         "restore": lambda: restore(store, args.graph_uri, args.destination, args.backup),
                         "prune": lambda: prune(store, args.graph_uri, args.keep, args.dry_run)}[args.command]()]
    except Exception as exc:  # noqa: BLE001
        if not isinstance(exc, known + (store.errors if store else ())):
            raise
        # A vendor message can carry a signed URL or part of a credential: print neither.
        parser.exit(1, scrub(str(exc) if isinstance(exc, known) else f"{type(exc).__name__}: {exc}") + "\n")
    for row in rows:
        print(json.dumps(row))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
