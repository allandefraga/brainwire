#!/usr/bin/env python3
"""One run = one engine (Brainwire or Neo4j Community), one data set, a fresh container and volume, one JSON receipt.

    run.py run --engine brainwire --brainwire-image IMG --scale S --out receipt.json
    run.py compare a.json b.json          # exits 1 on any difference between the two engines' answers

Workloads: L1 bulk load, R1 reads (cold, warm), R2 concurrent mix, P1 permissions, L2 online batches, W1 writes,
X1 reads during writes, D1 SIGKILL under write load. See README.md for what each one does and does not show.
Only Docker resources named bwneo-<run id>-* are created, and only those are removed.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import platform
import random
import re
import statistics
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
import dataset  # noqa: E402
import snb  # noqa: E402

D = dataset  # the data set module in use: `dataset` (synthetic) or `snb`; `use_dataset` switches it

# Reuse (import, do not copy) the archived harness: docker wrapper, image pinning, ownership-checked cleanup.
_spec = importlib.util.spec_from_file_location("bw_archive_run", ROOT / "benchmarks/archive/comparison/run.py")
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
A.LABEL = "bwneo.run"

from neo4j import GraphDatabase, Query  # noqa: E402
from neo4j.exceptions import TransientError  # noqa: E402

NEO4J_IMAGE = "neo4j:5-community"
DATA_DIR = HERE / "data"  # generated, not committed
SCALES = {"tiny": 10_000, "S": 1_000_000, "M": 10_000_000}
DB = {"brainwire": "benchmark", "neo4j": "neo4j"}
PRINCIPAL_SETS = (1, 50, 500)

# ---------------------------------------------------------------- queries
Q = {
    "point": "MATCH (n:Person {entity_id:$k}) RETURN n.entity_id AS id, n.name AS name, n.created AS created, n.score AS score, n.tags AS tags",
    "hop1": "MATCH (a:Person {entity_id:$k})-[:KNOWS]->(b:Person) RETURN b.entity_id AS id ORDER BY id LIMIT 50",
    "hop2": "MATCH (a:Person {entity_id:$k})-[:KNOWS]->(:Person)-[:AUTHORED]->(d:Doc) RETURN DISTINCT d.entity_id AS id ORDER BY id LIMIT 20",
    "hop3": "MATCH (a:Person {entity_id:$k})-[:KNOWS]->(:Person)-[:AUTHORED]->(:Doc)-[:TAGGED]->(t:Tag) RETURN t.entity_id AS id, count(*) AS c ORDER BY c DESC, id LIMIT 10",
    "hub_in": "MATCH (a:Person {entity_id:$k})<-[:KNOWS]-(b:Person) RETURN count(b) AS n, min(b.entity_id) AS first",
    "path": "MATCH (a:Person {entity_id:$a}), (b:Person {entity_id:$b}) RETURN length(shortestPath((a)-[:KNOWS*..6]->(b))) AS hops",
    "topk": "MATCH (d:Doc) WHERE d.score >= $lo RETURN d.entity_id AS id, d.score AS s ORDER BY s DESC, id LIMIT 10",
    "group": "MATCH (d:Doc) RETURN d.score % 10 AS b, count(*) AS c, sum(d.score) AS s ORDER BY b",
    "scan": "MATCH (d:Doc) WHERE d.name CONTAINS $w RETURN count(d) AS n",
    "count_nodes": "MATCH (n:Doc) RETURN count(n) AS n",
    "count_rels": "MATCH (:Person)-[r:KNOWS]->(:Person) RETURN count(r) AS n",
}
HEAVY = {"group", "scan", "count_nodes", "count_rels"}
MIX = (("point", 45), ("hop1", 20), ("hop2", 15), ("hop3", 10), ("topk", 10))
WARM = ["MATCH (n:%s) RETURN count(n.name) AS a, sum(n.score) AS b, count(n.readers) AS c" % l for l in dataset.LABELS] + \
       ["MATCH (:%s)-[r:%s]->(:%s) RETURN count(r) AS n" % (s, t, d) for t, (s, d, _) in dataset.RELS.items()]


def use_dataset(name: str):
    """Point the workloads at the synthetic graph or at the SNB-derived one."""
    global D, Q, MIX, WARM
    D = snb if name == "snb" else dataset
    if name == "snb":
        Q, MIX, WARM = snb.Q, snb.MIX, snb.WARM


def p1_queries(vis):
    """The read queries with an optional per-node predicate vis(var); every node variable in the pattern is checked."""
    v = vis
    return {
        "point": f"MATCH (n:Person {{entity_id:$k}}) WHERE {v('n')} RETURN n.entity_id AS id, n.name AS name, n.score AS score",
        "hop1": f"MATCH (a:Person {{entity_id:$k}})-[:KNOWS]->(b:Person) WHERE {v('a')} AND {v('b')} RETURN b.entity_id AS id ORDER BY id LIMIT 50",
        "hop2": f"MATCH (a:Person {{entity_id:$k}})-[:KNOWS]->(b:Person)-[:AUTHORED]->(d:Doc) WHERE {v('a')} AND {v('b')} AND {v('d')} RETURN DISTINCT d.entity_id AS id ORDER BY id LIMIT 20",
        "hop3": f"MATCH (a:Person {{entity_id:$k}})-[:KNOWS]->(b:Person)-[:AUTHORED]->(d:Doc)-[:TAGGED]->(t:Tag) WHERE {v('a')} AND {v('b')} AND {v('d')} AND {v('t')} RETURN t.entity_id AS id, count(*) AS c ORDER BY c DESC, id LIMIT 10",
        "hub_in": f"MATCH (a:Person {{entity_id:$k}})<-[:KNOWS]-(b:Person) WHERE {v('a')} AND {v('b')} RETURN count(b) AS n, min(b.entity_id) AS first",
        "topk": f"MATCH (d:Doc) WHERE d.score >= $lo AND {v('d')} RETURN d.entity_id AS id, d.score AS s ORDER BY s DESC, id LIMIT 10",
        "group": f"MATCH (d:Doc) WHERE {v('d')} RETURN d.score % 10 AS b, count(*) AS c, sum(d.score) AS s ORDER BY b",
        "count_nodes": f"MATCH (n:Doc) WHERE {v('n')} RETURN count(n) AS n",
    }


def principals(k: int) -> list:
    return ["public"] + [f"u{i:04d}" for i in range(k - 1)]


def visible_starts(man: dict, seed: int, k: int, want: int) -> list:
    """Person ids this caller can read (from the generator, not from either engine), so permission runs start somewhere visible."""
    mine, found = set(principals(k)), []
    for row in dataset.node_rows("Person", min(man["label_counts"]["Person"], 200_000), seed):
        if mine.intersection(row[5]):
            found.append(row[0])
            if len(found) == 2000:
                break
    return random.Random(f"{seed}:vis:{k}").sample(found, min(want, len(found)))


# Hand-written Neo4j predicates (Community has no fine-grained security). Each form is tried; the fastest is kept.
NEO4J_FORMS = {
    "any_readers_in_p": lambda v, k: f"any(r IN {v}.readers WHERE r IN $p)",
    "any_p_in_readers": lambda v, k: f"any(r IN $p WHERE r IN {v}.readers)",
    "or_chain": lambda v, k: "(" + " OR ".join(f"$p{i} IN {v}.readers" for i in range(k)) + ")",
}


def make_params(man: dict, seed: int, reads: int, heavy_reps: int) -> dict:
    c, r = man["label_counts"], random.Random(f"{seed}:params")
    P = lambda: dataset.key("Person", r.randrange(c["Person"]))
    out = {"point": [{"k": P()} for _ in range(reads)], "hop1": [{"k": P()} for _ in range(reads)],
           "hop2": [{"k": P()} for _ in range(reads)], "hop3": [{"k": P()} for _ in range(reads)],
           "hub_in": [{"k": dataset.key("Person", i % 20)} for i in range(reads)],
           "path": [{"a": P(), "b": P()} for _ in range(reads)],
           "topk": [{"lo": 990_000 + r.randrange(9_000)} for _ in range(reads)],
           "group": [{}] * heavy_reps, "count_nodes": [{}] * heavy_reps, "count_rels": [{}] * heavy_reps,
           "scan": [{"w": dataset.WORDS[r.randrange(len(dataset.WORDS))]} for _ in range(heavy_reps)]}
    return out


# ---------------------------------------------------------------- answers
def canon(v):
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (list, tuple)):
        return [canon(x) for x in v]
    if isinstance(v, dict):
        return {k: canon(x) for k, x in sorted(v.items())}
    return v.iso_format() if hasattr(v, "iso_format") else str(v)


def digest(rows) -> str:
    body = json.dumps([[canon(x) for x in row] for row in rows], separators=(",", ":"), sort_keys=True)
    return hashlib.sha256(body.encode()).hexdigest()[:16]


class Conn:
    """One Bolt driver; `run` is autocommit, `read_tx` an explicit read transaction (optionally with metadata)."""

    def __init__(self, port: int, db: str):
        self.drv = GraphDatabase.driver(f"bolt://127.0.0.1:{port}", auth=None, connection_timeout=10,
                                        connection_acquisition_timeout=120, max_transaction_retry_time=0)
        self.db = db

    def session(self):
        return self.drv.session(database=self.db)

    def run(self, q, params=None, session=None, timeout=300):
        if session is not None:
            return [r.values() for r in session.run(Query(q, timeout=timeout), **(params or {}))]
        with self.session() as s:
            return [r.values() for r in s.run(Query(q, timeout=timeout), **(params or {}))]

    def read_tx(self, session, q, params=None, metadata=None, timeout=300):
        with session.begin_transaction(metadata=metadata, timeout=timeout) as tx:
            return [r.values() for r in tx.run(q, **(params or {}))]

    def close(self):
        self.drv.close()


def timed(fn):
    t = time.perf_counter()
    rows = fn()
    return (time.perf_counter() - t) * 1000, rows


def stats(ms: list) -> dict:
    return A.summary(ms) if ms else {}


def put(metrics: dict, prefix: str, s: dict, keys=("p50_ms", "p95_ms", "p99_ms")):
    for k in keys:
        if k in s:
            metrics[f"{prefix}.{k}"] = s[k]


# ---------------------------------------------------------------- environment
def power_state() -> dict:
    batt = subprocess.run(["pmset", "-g", "batt"], capture_output=True, text=True).stdout
    full = subprocess.run(["pmset", "-g"], capture_output=True, text=True).stdout
    therm = subprocess.run(["pmset", "-g", "therm"], capture_output=True, text=True).stdout
    low = re.search(r"lowpowermode\s+(\d)", full)
    return {"on_ac": "AC Power" in batt, "low_power_mode": bool(low and low.group(1) == "1"),
            "thermal": " ".join(therm.split())[:200]}


def pin_docker(context: str | None):
    context = context or A.docker("context", "show")
    host = json.loads(A.docker("context", "inspect", "--format", "{{json .Endpoints.docker.Host}}", "--", context))
    if not host.startswith("unix:///"):
        raise SystemExit("the Docker context must use a local Unix socket")
    os.environ.pop("DOCKER_CONTEXT", None)
    os.environ["DOCKER_HOST"] = host


def cgroup(container: str) -> dict:
    """Container memory: kernel peak (includes page cache) and anonymous bytes, cgroup v2."""
    try:
        out = A.docker("exec", container, "sh", "-c",
                       "cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.current; grep -E '^(anon|file) ' /sys/fs/cgroup/memory.stat",
                       timeout=20).split()
        return {"peak": int(out[0]), "current": int(out[1]), "anon": int(out[3]), "file": int(out[5])}
    except Exception:
        return {}


class MemPoller(threading.Thread):
    def __init__(self, container):
        super().__init__(daemon=True)
        self.container, self.stop, self.peak, self.anon = container, threading.Event(), 0, 0

    def run(self):
        while not self.stop.is_set():
            c = cgroup(self.container)
            self.peak, self.anon = max(self.peak, c.get("peak", 0)), max(self.anon, c.get("anon", 0))
            self.stop.wait(0.5)

    def finish(self) -> dict:
        self.stop.set()
        self.join()
        return {"peak_cgroup_mib": round(self.peak / 2**20), "peak_anon_mib": round(self.anon / 2**20)}


def dir_bytes(volume: str, image: str) -> tuple:
    """Total bytes of the volume and the two top levels (Neo4j keeps preallocated transaction logs next to the store)."""
    out = A.docker("run", "--rm", "--pull=never", "--entrypoint", "du", "-v", f"{volume}:/d:ro", image, "-b", "--max-depth=2", "/d")
    rows = {p: int(n) for n, p in (l.split(None, 1) for l in out.splitlines())}
    return rows["/d"], rows


# ---------------------------------------------------------------- engines
class Engine:
    def __init__(self, args, run_id, images):
        self.a, self.id, self.images = args, run_id, images
        self.kind = args.engine
        self.name = f"bwneo-{run_id}-{self.kind}"
        self.volume = f"{self.name}-data"
        self.image = images[self.kind]["id"]
        self.label = ["--label", f"{A.LABEL}={run_id}"]
        self.limits = ["--memory", f"{args.memory_mib}m", "--memory-swap", f"{args.memory_mib}m", "--cpus", str(args.cpus)]
        self.env = {}
        self.cid = None

    def one_shot(self, *cmd, mounts=(), name_suffix="job", detach_poll=False, entrypoint=None):
        name = f"{self.name}-{name_suffix}"
        ep = ["--entrypoint", entrypoint] if entrypoint else []
        mount = [x for m in mounts for x in ("-v", m)]
        if not detach_poll:
            return A.docker("run", "--rm", "--pull=never", "--name", name, *self.label, *self.limits, *mount, *ep,
                            self.image, *cmd, timeout=7200)
        A.docker("run", "-d", "--pull=never", "--name", name, *self.label, *self.limits, *mount, *ep, self.image, *cmd)
        poll = MemPoller(name)
        poll.start()
        while A.docker("inspect", "--format", "{{.State.Running}}", name) == "true":
            time.sleep(1)
        mem = poll.finish()
        code = int(A.docker("inspect", "--format", "{{.State.ExitCode}}", name))
        logs = A.container_logs(name, 60)
        A.docker("rm", "-f", name)
        if code:
            raise RuntimeError(f"{name_suffix} exited {code}\n{logs}")
        return logs, mem

    def start(self):
        if self.kind == "brainwire":
            opts = ["-e", "BRAINWIRE_SERVER_DATA_DIR=/data", "-e", "BRAINWIRE_SERVER_DEFAULT_DATABASE=benchmark",
                    "-e", "BRAINWIRE_SERVER_LISTEN=0.0.0.0:7687", "--entrypoint", "brainwire"]
            cmd = ["serve", "--allow-unauthenticated-remote"]  # memory: defaults, detected from the container limit
        else:
            opts = ["-e", "NEO4J_AUTH=none"] + [x for k, v in self.env.items() for x in ("-e", f"{k}={v}")]
            cmd = []
        self.cid = A.docker("run", "--pull=never", "-d", "--name", self.name, *self.label, *self.limits,
                            "-v", f"{self.volume}:/data", "-p", "127.0.0.1::7687", *opts, self.image, *cmd)
        return self.connect()

    def connect(self, timeout=600):
        t0, last = time.monotonic(), None
        while time.monotonic() - t0 < timeout:
            try:
                port = A.port(self.cid, "7687/tcp")
                c = Conn(port, DB[self.kind])
                if c.run("RETURN 1 AS x") == [[1]]:
                    self.port = port
                    return c
                c.close()
            except Exception as e:  # startup races
                last = e
            time.sleep(0.1)
        raise RuntimeError(f"{self.kind} not ready: {last}")

    def restart(self, kill=False):
        if kill:
            A.docker("kill", "--signal=KILL", self.cid)
        else:
            A.docker("stop", "-t", "120", self.cid, timeout=180)
        t = time.perf_counter()
        A.docker("start", self.cid)
        conn = self.connect()
        return conn, time.perf_counter() - t


# ---------------------------------------------------------------- L1
def l1_neo4j(eng: Engine, man: dict, data_dir: Path) -> dict:
    args = ["neo4j-admin", "database", "import", "full", "neo4j"]
    for label in D.LABELS:
        files = ",".join(f"/import/{n}" for n in [f"header-{label}.csv"] + man["files"][label])
        args.append(f"--nodes={label}={files}")
    for rel in D.RELS:
        files = ",".join(f"/import/{n}" for n in [f"header-rel-{rel}.csv"] + man["files"]["rel:" + rel])
        args.append(f"--relationships={D.rel_type(rel)}={files}")
    t = time.perf_counter()
    logs, mem = eng.one_shot(*args, mounts=[f"{eng.volume}:/data", f"{data_dir}:/import:ro"], name_suffix="import", detach_poll=True)
    seconds = time.perf_counter() - t
    done = re.search(r"IMPORT DONE in ([^\n]+)", logs)
    return {"path": "neo4j-admin database import full (offline, from CSV)", "load_seconds": seconds,
            "tool_reported": done.group(1) if done else None, **mem}


def neo4j_memory(eng: Engine) -> dict:
    out = eng.one_shot("neo4j-admin", "server", "memory-recommendation", f"--memory={eng.a.memory_mib}m",
                       mounts=[f"{eng.volume}:/data"], name_suffix="memrec")
    rec = dict(re.findall(r"^(server\.[\w.]+)=(\S+)$", out, re.M))
    eng.env = {"NEO4J_" + k.replace("_", "__").replace(".", "_"): v for k, v in rec.items()
               if k.startswith("server.memory") or k.startswith("server.jvm")}
    eng.env["NEO4J_server_jvm_additional"] = rec.get("server.jvm.additional", "-XX:+ExitOnOutOfMemoryError")
    return {"recommended": rec, "applied_env": eng.env}


def neo4j_indexes(conn: Conn) -> float:
    t = time.perf_counter()
    for label in D.LABELS:
        conn.run(f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.entity_id IS UNIQUE")
    for label, props in D.INDEXED.items():
        for p in props:
            conn.run(f"CREATE INDEX {label.lower()}_{p} IF NOT EXISTS FOR (n:{label}) ON (n.{p})")
    conn.run("CALL db.awaitIndexes(7200)")
    bad = conn.run("SHOW INDEXES YIELD name, state WHERE state <> 'ONLINE' RETURN name")
    if bad:
        raise RuntimeError(f"indexes not online: {bad}")
    return time.perf_counter() - t


def l1_brainwire(eng: Engine, man: dict, data_dir: Path) -> tuple:
    onto = data_dir / "ontology.json"
    onto.write_text(json.dumps(D.ontology(e2=True) if man.get("acl") == "shares" else D.ontology()))
    A.docker("run", "--rm", "--pull=never", "--name", f"{eng.name}-init", *eng.label, *eng.limits, "-v", f"{eng.volume}:/data",
             "-v", f"{onto}:/o/ontology.json:ro", "-e", "BRAINWIRE_SERVER_DATA_DIR=/data", "--entrypoint", "brainwire",
             eng.image, "db", "create", "benchmark", "--ontology", "/o/ontology.json")
    conn = eng.start()
    poll = MemPoller(eng.name)
    poll.start()
    t = time.perf_counter()
    labels, rels = list(D.LABELS), list(D.RELS)
    sid = conn.run("CALL db.bulk.begin($l,$r) YIELD session", {"l": labels, "r": list(dict.fromkeys(D.rel_type(r) for r in rels))})[0][0]
    batch, workers = eng.a.bulk_batch, eng.a.bulk_workers
    with ProcessPoolExecutor(workers) as pool:
        def send(kind, name, ends, files):
            return [pool.submit(dataset.bulk_send, eng.port, "benchmark", sid, kind, name, ends, str(data_dir / f), batch, D.__name__) for f in files]

        def total(futs):
            res = [f.result() for f in futs]
            return sum(r[0] for r in res), sum(r[1] for r in res)
        # Every node before the first relationship; within each, no type waits for another.
        sent_nodes = {label: send("nodes", label, (), man["files"][label]) for label in labels}
        for label in labels:
            got, _ = total(sent_nodes[label])
            if got != man["label_counts"][label]:
                raise RuntimeError(f"bulk nodes {label}: accepted {got}, expected {man['label_counts'][label]}")
        sent_rels = {rel: send("edges", rel, (s, d), man["files"]["rel:" + rel]) for rel, (s, d, _) in D.RELS.items()}
        for rel in D.RELS:
            got, missing = total(sent_rels[rel])
            if got != man["rel_counts"][rel] or missing:
                raise RuntimeError(f"bulk edges {rel}: accepted {got}, missing {missing}, expected {man['rel_counts'][rel]}")
    sent = time.perf_counter() - t
    pub = conn.run("CALL db.bulk.publish($s) YIELD nodes, edges, millis", {"s": sid})[0]
    seconds = time.perf_counter() - t
    mem = poll.finish()
    return conn, {"path": "online bulk load, db.bulk.* sessions over Bolt, from a running server", "load_seconds": seconds, "send_seconds": sent,
                  "publish_reported": {"nodes": pub[0], "edges": pub[1], "millis": pub[2]},
                  "bulk_workers": workers, "bulk_batch": batch, "indexes": "declared in the ontology before the load", **mem}


def l1_brainwire_direct(eng: Engine, data_dir: Path) -> dict | None:
    """The offline path: CSV -> one DuckDB file -> `vgraph materialize`. None when the image has no `virtual-duckdb` feature.
    The CSV step runs on the host with as many threads as the container has CPUs; its time is part of the total.
    Materialize keys every relationship, so this copy holds one more property per relationship (`edge_key`) than Neo4j's."""
    if not hasattr(D, "duckdb_tables"):
        return None  # only the synthetic data set has this path
    probe = subprocess.run(["docker", "run", "--rm", "--pull=never", "--entrypoint", "brainwire", eng.image, "vgraph", "list"],
                           capture_output=True, text=True)
    if "without virtual graph support" in probe.stdout + probe.stderr:
        return None
    import tempfile

    import duckdb
    with tempfile.TemporaryDirectory(dir=data_dir.parent) as tmp:
        work = Path(tmp)
        work.chmod(0o755)
        t = time.perf_counter()
        with duckdb.connect(str(work / "graph.duckdb"), config={"threads": eng.a.cpus}) as db:
            db.execute("SET preserve_insertion_order = false")
            for q in dataset.duckdb_tables(data_dir):
                db.execute(q)
        convert = time.perf_counter() - t
        (work / "graph.duckdb").chmod(0o644)
        (work / "mapping.json").write_text(json.dumps(dataset.mapping("/in/graph.duckdb")))
        (work / "ontology.json").write_text(json.dumps(dataset.ontology(keyed_edges=True)))
        t = time.perf_counter()
        _, mem = eng.one_shot("-ec", "export BRAINWIRE_SERVER_DATA_DIR=/data; brainwire db create benchmark --ontology /in/ontology.json; "
                              "brainwire vgraph create csv --mapping /in/mapping.json; brainwire vgraph materialize csv --into benchmark; "
                              "brainwire vgraph drop csv",
                              mounts=[f"{eng.volume}:/data", f"{work}:/in:ro"], name_suffix="import", detach_poll=True, entrypoint="sh")
        load = time.perf_counter() - t
    return {"path": "brainwire vgraph materialize (offline, from a DuckDB file made from the CSV)", "convert_seconds": convert,
            "load_seconds": convert + load, "indexes": "declared in the ontology before the load", **mem}


# ---------------------------------------------------------------- workloads
def verify_counts(conn: Conn, man: dict) -> dict:
    got = {l: conn.run(f"MATCH (n:{l}) RETURN count(n)")[0][0] for l in D.LABELS}
    got.update({n: conn.run(f"MATCH (:{s})-[r:{D.rel_type(n)}]->(:{d}) RETURN count(r)")[0][0] for n, (s, d, _) in D.RELS.items()})
    want = {**man["label_counts"], **man["rel_counts"]}
    if got != want:
        raise RuntimeError(f"loaded counts differ from the manifest: {got} vs {want}")
    return got


def run_queries(conn: Conn, names, params, passes, expected, digests, tag, metrics, errors):
    """Run each query's parameter list `passes` times; keep p50/p95/p99 per query; compare repeat answers."""
    samples = {n: [] for n in names}
    for p in range(passes):
        for n in names:
            for i, prm in enumerate(params[n]):
                ms, rows = timed(lambda: conn.run(Q[n], prm))
                samples[n].append(ms)
                d = digest(rows)
                k = f"R1.{n}.{i}"
                if expected.setdefault(k, d) != d:
                    errors.append(f"{k}: answer changed between passes")
                digests[k] = d
    for n in names:
        put(metrics, f"R1.{tag}.{n}", stats(samples[n]))
    return samples


def r1(conn, params, passes, metrics, digests, errors):
    names = list(Q)
    expected: dict = {}
    run_queries(conn, names, params, 1, expected, digests, "cold", metrics, errors)
    for q in WARM:
        conn.run(q)
    run_queries(conn, names, params, passes, expected, digests, "warm", metrics, errors)
    return expected


def mix_worker(conn, tid, seed, params, expected, deadline, out):
    r = random.Random(f"{seed}:mix:{tid}")
    names, weights = zip(*MIX)
    lat, bad, err = [], 0, 0
    with conn.session() as s:
        while time.monotonic() < deadline:
            n = r.choices(names, weights)[0]
            i = r.randrange(len(params[n]))
            try:
                ms, rows = timed(lambda: conn.run(Q[n], params[n][i], session=s))
            except Exception:
                err += 1
                continue
            lat.append(ms)
            bad += digest(rows) != expected[f"R1.{n}.{i}"]
    out.append((lat, bad, err))


def concurrent_mix(conn, clients, seconds, seed, params, expected):
    out, deadline = [], time.monotonic() + seconds
    t = time.perf_counter()
    th = [threading.Thread(target=mix_worker, args=(conn, i, seed, params, expected, deadline, out)) for i in range(clients)]
    [x.start() for x in th]
    [x.join() for x in th]
    wall = time.perf_counter() - t
    lat = [x for o in out for x in o[0]]
    return {"ops": len(lat), "ops_per_s": round(len(lat) / wall, 1), "mismatches": sum(o[1] for o in out),
            "errors": sum(o[2] for o in out), **stats(lat)}


def p1(eng, conn, man, seed, params, p_reads, heavy_reps, metrics, digests, errors):
    """Permissions. Brainwire: engine-enforced, caller principals sent as transaction metadata (the server has
    no auth policy, so it accepts any claim: this measures the cost of the check, not the identity layer).
    Neo4j Community: a predicate in every query, several forms, fastest kept."""
    raw: dict = {}
    names = list(p1_queries(lambda v: "true"))
    plain = p1_queries(lambda v: "true")

    def measure(qs, prm, meta, extra):
        out = {}
        with conn.session() as s:
            for n in names:
                lat, dig = [], []
                for pr in prm[n]:
                    ms, rows = timed(lambda: conn.read_tx(s, qs[n], {**pr, **extra}, metadata=meta))
                    lat.append(ms)
                    dig.append(digest(rows))
                out[n] = (lat, dig)
        return out

    for k in PRINCIPAL_SETS:
        pl = principals(k)
        starts = visible_starts(man, seed, k, p_reads)
        prm = {n: params[n][:(heavy_reps if n in HEAVY else p_reads)] for n in names}
        prm["count_nodes"] = [{}] * heavy_reps
        prm.update({n: [{"k": starts[i % len(starts)]} for i in range(p_reads)] for n in ("point", "hop1", "hop2", "hop3", "hub_in")})
        base = measure(plain, prm, None, {})  # same queries and starts, no permission: the cost of the check is the ratio
        if eng.kind == "brainwire":
            res = {"engine_enforced": measure(plain, prm, {"brainwire_visibility": {"principals": pl}}, {})}
        else:
            res = {}
            for form, f in NEO4J_FORMS.items():
                if form == "or_chain" and k > 50:
                    continue
                extra = {"p": pl} if form != "or_chain" else {f"p{i}": x for i, x in enumerate(pl)}
                res[form] = measure(p1_queries(lambda v, f=f, k=k: f(v, k)), prm, None, extra)
        for n in names:
            forms = {f: stats(r[n][0]).get("p50_ms") for f, r in res.items()}
            best = min(res, key=lambda f: forms[f])
            raw[f"k{k}.{n}"] = {"p50_ms_by_form": forms, "kept": best, "unrestricted_p50_ms": stats(base[n][0])["p50_ms"]}
            lat, dig = res[best][n]
            put(metrics, f"P1.k{k}.{n}", stats(lat), ("p50_ms", "p99_ms"))
            metrics[f"P1.k{k}.{n}.overhead_x"] = round(statistics.median(lat) / max(statistics.median(base[n][0]), 1e-9), 3)
            for f, r in res.items():
                if r[n][1] != dig:
                    errors.append(f"P1 k{k} {n}: forms {f} and {best} give different answers")
            digests.update({f"P1.k{k}.{n}.{i}": d for i, d in enumerate(dig)})
            digests.update({f"P1.k{k}.unrestricted.{n}.{i}": d for i, d in enumerate(base[n][1])})
    return raw


def retrying(fn, counter):
    while True:
        try:
            return fn()
        except TransientError:
            counter[0] += 1


def w1(conn, ops, threads, metrics, digests, errors):
    def create(i):
        return conn.run("CREATE (n:Doc {entity_id:$id, name:$name, created:date($c), score:$s, tags:['t00']})",
                        {"id": f"W{i:08d}", "name": f"w {i}", "c": "2026-01-01", "s": i}, session=sess())

    local = threading.local()

    def sess():
        if not hasattr(local, "s"):
            local.s = conn.session()
        return local.s

    def phase(name, fn, n):
        lat, retries, lock = [], [0], threading.Lock()

        def work(t):
            mine = []
            for i in range(t, n, threads):
                ms, _ = timed(lambda: retrying(lambda: fn(i), retries))
                mine.append(ms)
            with lock:
                lat.extend(mine)
        t0 = time.perf_counter()
        th = [threading.Thread(target=work, args=(t,)) for t in range(threads)]
        [x.start() for x in th]
        [x.join() for x in th]
        wall = time.perf_counter() - t0
        metrics[f"W1.{name}.tx_per_s"] = round(n / wall, 1)
        metrics[f"W1.{name}.p99_ms"] = stats(lat)["p99_ms"]
        metrics[f"W1.{name}.retries"] = retries[0]

    # single client, single row, autocommit: the commit-latency probe used as durability evidence
    seq = []
    for i in range(300):
        ms, _ = timed(lambda: conn.run("CREATE (n:Doc {entity_id:$id, name:'s', created:date('2026-01-01'), score:0})", {"id": f"S{i:08d}"}))
        seq.append(ms)
    put(metrics, "W1.commit_1client", stats(seq), ("p50_ms", "p99_ms"))
    phase("create", create, ops)
    phase("update", lambda i: conn.run("MATCH (n:Doc {entity_id:$id}) SET n.score = $s", {"id": f"W{i:08d}", "s": i * 2 + 1}, session=sess()), ops)
    conn.run("CREATE (:Place {entity_id:'ctr0', name:'counter', score:0})")
    phase("counter", lambda i: conn.run("MATCH (c:Place {entity_id:'ctr0'}) SET c.score = c.score + 1", session=sess()), ops)
    final = conn.run("MATCH (c:Place {entity_id:'ctr0'}) RETURN c.score")[0][0]
    metrics["W1.counter.lost_updates"] = ops - final
    if final != ops:
        errors.append(f"W1 counter: {ops} acknowledged increments, final value {final}")
    phase("delete", lambda i: conn.run("MATCH (n:Doc {entity_id:$id}) DETACH DELETE n", {"id": f"W{2 * i:08d}"}, session=sess()), ops // 2)  # every second node
    digests["W1.final"] = digest(conn.run("MATCH (n:Doc) RETURN count(n), sum(n.score)"))


def x1(conn, seed, params, expected, seconds, metrics, errors):
    stop = time.monotonic() + seconds
    names = {"point": 5, "hop1": 3, "hop2": 2}
    lat, bad, werr, wcount, lock = [], [0], [0], [0], threading.Lock()

    def reader(tid):
        r = random.Random(f"{seed}:x1:{tid}")
        mine = []
        with conn.session() as s:
            while time.monotonic() < stop:
                n = r.choices(list(names), list(names.values()))[0]
                i = r.randrange(len(params[n]))
                ms, rows = timed(lambda: conn.run(Q[n], params[n][i], session=s))
                mine.append(ms)
                if digest(rows) != expected[f"R1.{n}.{i}"]:
                    bad[0] += 1
        with lock:
            lat.extend(mine)

    def writer(tid):
        n = 0
        with conn.session() as s:
            while time.monotonic() < stop:
                i = tid * 10_000_000 + n
                try:
                    conn.run("CREATE (n:Doc {entity_id:$id, name:'x', created:date('2026-01-01'), score:$s})", {"id": f"X{i:09d}", "s": i % 1000}, session=s)
                    conn.run("MATCH (n:Doc {entity_id:$id}) SET n.score = $s", {"id": f"X{i:09d}", "s": 7}, session=s)
                    n += 2
                except Exception:
                    werr[0] += 1
        with lock:
            wcount[0] += n
    th = [threading.Thread(target=reader, args=(i,)) for i in range(4)] + [threading.Thread(target=writer, args=(i,)) for i in range(2)]
    t0 = time.perf_counter()
    [x.start() for x in th]
    [x.join() for x in th]
    wall = time.perf_counter() - t0
    put(metrics, "X1.read", stats(lat), ("p50_ms", "p99_ms"))
    metrics["X1.write_tx_per_s"] = round(wcount[0] / wall, 1)
    metrics["X1.read_mismatches"] = bad[0]
    metrics["X1.write_errors"] = werr[0]
    if bad[0]:
        errors.append(f"X1: {bad[0]} read answers differ from the quiet-database answers")


def l2(conn, n, seed, batch, metrics, digests):
    rows = [dict(zip(("entity_id", "name", "created", "score", "tags", "readers"), r)) for r in dataset.node_rows("Person", n, seed + 7, start=50_000_000)]
    for r in rows:
        r.pop("readers")
        r["entity_id"] = "X" + r["entity_id"][1:]
    node_q = "UNWIND $rows AS r CREATE (n:Person {entity_id:r.entity_id, name:r.name, created:date(r.created), score:r.score, tags:r.tags})"
    edge_q = "UNWIND $rows AS r MATCH (a:Person {entity_id:r.s}) MATCH (b:Person {entity_id:r.d}) CREATE (a)-[:KNOWS]->(b)"
    edges = [{"s": rows[i]["entity_id"], "d": rows[(i + k) % n]["entity_id"]} for i in range(n) for k in (1, 7, 101, 1009)]
    for name, q, data in (("nodes", node_q, rows), ("edges", edge_q, edges)):
        t = time.perf_counter()
        with conn.session() as s:
            for i in range(0, len(data), batch):
                conn.run(q, {"rows": data[i:i + batch]}, session=s)
        metrics[f"L2.{name}_per_s"] = round(len(data) / (time.perf_counter() - t), 1)
    digests["L2.counts"] = conn.run("MATCH (n:Person) WHERE n.entity_id STARTS WITH 'X' RETURN count(n)") + \
        conn.run("MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE a.entity_id STARTS WITH 'X' RETURN count(r)")


def d1(eng, conn, seconds, metrics, digests, errors):
    acked, lock, stop = [], threading.Lock(), time.monotonic() + seconds

    def writer(tid):
        mine, n = [], 0
        s = conn.session()
        while time.monotonic() < stop:
            kid = f"K{tid}{n:08d}"
            n += 1
            try:
                conn.run("CREATE (n:Doc {entity_id:$id, name:'k', created:date('2026-01-01'), score:1})", {"id": kid}, session=s)
                mine.append(kid)
            except Exception:
                pass
        with lock:
            acked.extend(mine)

    th = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
    [x.start() for x in th]
    time.sleep(seconds * 0.8)
    A.docker("kill", "--signal=KILL", eng.cid)
    [x.join() for x in th]
    conn.close()
    t = time.perf_counter()
    A.docker("start", eng.cid)
    conn = eng.connect()
    ready = time.perf_counter() - t
    found = 0
    for i in range(0, len(acked), 5000):
        found += conn.run("MATCH (n:Doc) WHERE n.entity_id IN $ids RETURN count(n)", {"ids": acked[i:i + 5000]})[0][0]
    metrics["D1.ready_seconds"] = round(ready, 2)
    metrics["D1.acknowledged_writes"] = len(acked)
    metrics["D1.lost_acknowledged_writes"] = len(acked) - found
    if len(acked) != found:
        errors.append(f"D1: {len(acked) - found} acknowledged writes missing after SIGKILL")
    return conn


def durability_evidence(eng: Engine, metrics: dict) -> dict:
    """What is known about whether an acknowledged commit is on disk. Not a power-loss test."""
    ev = {"scope": "process SIGKILL and container restart; a power cut is not tested",
          "commit_1client_p50_ms": metrics.get("W1.commit_1client.p50_ms")}
    probe = A.docker("run", "--rm", "--pull=never", "--entrypoint", "sh", "-v", f"{eng.volume}:/d", eng.images["neo4j"]["id"], "-c",
                     "cd /d && s=$(date +%s%N); dd if=/dev/zero of=probe.bin bs=4k count=500 oflag=dsync 2>/dev/null; "
                     "e=$(date +%s%N); rm -f probe.bin; echo $(( (e-s)/500000 ))", timeout=120)
    ev["dd_oflag_dsync_us_per_4k_write_on_this_volume"] = int(probe)
    if eng.kind == "brainwire":
        ev["config_show"] = A.docker("exec", eng.cid, "brainwire", "config", "show", timeout=30)[:4000]
        ev["documented"] = "docs/durability.md: commit writes the WAL with sync=true before acknowledging"
    else:
        ev["settings"] = A.docker("exec", eng.cid, "sh", "-c", "grep -h -E 'tx_log|checkpoint|fsync|sync' /var/lib/neo4j/conf/neo4j.conf || true", timeout=30)
        ev["documented"] = "Neo4j forces the transaction log to disk on commit by default; Community has no setting to relax it that this kit sets"
    return ev


# ---------------------------------------------------------------- run / compare
def do_run(args) -> int:
    state = power_state()
    if not (state["on_ac"] and not state["low_power_mode"]) and not args.allow_battery:
        print(f"refusing to run: on_ac={state['on_ac']} low_power_mode={state['low_power_mode']}. "
              "Plug in and turn Low Power Mode off, or pass --allow-battery (results are then not comparable).", file=sys.stderr)
        return 2
    pin_docker(args.context)
    free = int(subprocess.run(["/bin/df", "-g", "/"], capture_output=True, text=True).stdout.splitlines()[1].split()[3])
    if free < args.min_free_gb:
        print(f"refusing to run: {free} GB free, need {args.min_free_gb}", file=sys.stderr)
        return 2
    use_dataset(args.dataset)
    if args.dataset == "snb":
        data_dir = Path(args.data_dir) / f"snb-sf{args.scale}"
        if not (data_dir / "manifest.json").exists():
            print(f"no SNB data set in {data_dir}: convert the LDBC files first with `python snb.py DATA_DIR PARAMS_DIR {data_dir}`", file=sys.stderr)
            return 2
    else:
        nodes = SCALES.get(args.scale) or int(args.scale)
        data_dir = Path(args.data_dir) / f"n{nodes}-seed{args.seed}"
        if not (data_dir / "manifest.json").exists():
            print(f"generating data set in {data_dir}", flush=True)
            dataset.write_dataset(data_dir, nodes, args.seed)
    man = json.loads((data_dir / "manifest.json").read_text())
    images = {"brainwire": A.resolve_image(args.brainwire_image), "neo4j": A.resolve_image(args.neo4j_image)}
    run_id = uuid.uuid4().hex[:10]
    eng = Engine(args, run_id, images)
    if args.quick:
        for k, v in dict(reads=40, heavy_reps=2, passes=2, r2_seconds=6, p_reads=20, l2_nodes=20_000, w_ops=1000, x_seconds=10, d_seconds=8).items():
            if getattr(args, k) is None:
                setattr(args, k, v)
    for k, v in dict(reads=200, heavy_reps=5, passes=3, r2_seconds=30, p_reads=60, l2_nodes=100_000, w_ops=5000, x_seconds=600, d_seconds=20).items():
        if getattr(args, k) is None:
            setattr(args, k, v)
    docker_info = json.loads(A.docker("info", "--format", "{{json .}}"))
    report = {"schema_version": 1, "run_id": run_id, "engine": args.engine, "started_at_utc": datetime.now(timezone.utc).isoformat(),
              "machine_state_at_start": state, "status": "running", "args": {k: str(v) for k, v in vars(args).items()},
              "runner_sha256": {f: hashlib.sha256((HERE / f).read_bytes()).hexdigest() for f in ("run.py", "dataset.py", "snb.py")},
              "host": {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version()},
              "docker": {k: docker_info[k] for k in ("ServerVersion", "OperatingSystem", "Architecture", "NCPU", "MemTotal")},
              "image": images[args.engine], "client_driver": __import__("importlib.metadata").metadata.version("neo4j"),
              "dataset": {k: man[k] for k in ("nodes", "seed", "label_counts", "rel_counts", "degree", "generator_sha256")} | {"shard_sha256": hashlib.sha256(json.dumps(man["sha256"], sort_keys=True).encode()).hexdigest()},
              "limits": {"cpus": args.cpus, "memory_mib": args.memory_mib}, "metrics": {}, "digests": {}, "errors": [], "raw": {}}
    m, dg, errors = report["metrics"], report["digests"], report["errors"]
    conn = None
    try:
        A.docker("volume", "create", *eng.label, eng.volume)
        A.inspect_owned("volume", eng.volume, run_id)
        # ---- L1
        if args.engine == "neo4j":
            l1 = l1_neo4j(eng, man, data_dir)
            report["raw"]["memory_tuning"] = neo4j_memory(eng)
            conn = eng.start()
            l1["index_seconds"] = neo4j_indexes(conn)
        else:
            direct_eng = Engine(args, run_id, images)
            direct_eng.name, direct_eng.volume = eng.name + "-direct", eng.name + "-direct-data"
            A.docker("volume", "create", *eng.label, direct_eng.volume)
            try:
                direct = l1_brainwire_direct(direct_eng, data_dir)
                if direct:
                    c = direct_eng.start()
                    verify_counts(c, man)
                    c.close()
                    direct["disk_bytes"], direct["disk_breakdown_bytes"] = dir_bytes(direct_eng.volume, images["neo4j"]["id"])
                else:
                    print("no offline load for Brainwire here (this image has no virtual-duckdb feature, or the data set is SNB): L1 is the online load, not comparable with an offline import", flush=True)
            finally:
                A.cleanup_owned((direct_eng.name, direct_eng.name + "-import"), direct_eng.volume, run_id)
            conn, l1 = l1_brainwire(eng, man, data_dir)
            deadline = time.monotonic() + 3600
            while conn.run("CALL db.indexes() YIELD state WHERE state <> 'scalar_equality_ready' RETURN count(*)")[0][0] and time.monotonic() < deadline:
                time.sleep(1)
            l1["index_seconds"] = 0.0
        l1["total_seconds"] = l1["load_seconds"] + l1["index_seconds"]
        l1["disk_bytes"], l1["disk_breakdown_bytes"] = dir_bytes(eng.volume, images["neo4j"]["id"])
        if args.engine == "brainwire" and direct:
            # The direct load is the counterpart of Neo4j's offline import. The rest of the run reads the graph loaded online.
            report["raw"]["L1_online"] = l1
            m.update({"L1.online_total_seconds": round(l1["total_seconds"], 2), "L1.online_peak_anon_mib": l1["peak_anon_mib"],
                      "L1.online_store_mib": round(l1["disk_breakdown_bytes"]["/d/benchmark"] / 2**20)})
            l1 = {**direct, "index_seconds": 0.0, "total_seconds": direct["load_seconds"]}
        report["raw"]["L1"] = l1
        # An online load is never put beside an offline import: it gets names of its own.
        way = "L1.online_" if args.engine == "brainwire" and not direct else "L1."
        m.update({f"{way}total_seconds": round(l1["total_seconds"], 2), f"{way}load_seconds": round(l1["load_seconds"], 2),
                  f"{way}peak_cgroup_mib": l1["peak_cgroup_mib"], f"{way}peak_anon_mib": l1["peak_anon_mib"],
                  "L1.disk_mib": round(l1["disk_bytes"] / 2**20),
                  "L1.store_mib": round(l1["disk_breakdown_bytes"]["/d/databases" if args.engine == "neo4j" else "/d/benchmark"] / 2**20)})
        dg["L1.counts"] = verify_counts(conn, man)
        print(f"[{args.engine}] L1 {l1['total_seconds']:.1f}s, disk {l1['disk_bytes'] >> 20} MiB", flush=True)
        # ---- R1 (cold = first run after a restart; page cache of the VM is not dropped unless --drop-caches)
        conn.close()
        conn, _ = eng.restart()
        params = snb.load_params(data_dir, args.reads) if args.dataset == "snb" else make_params(man, args.seed, args.reads, args.heavy_reps)
        report["raw"]["R1_params_sha256"] = hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()
        expected = r1(conn, params, args.passes, m, dg, errors)
        mem = cgroup(eng.cid)
        m["R1.resident_mib_after_warm"] = round(mem.get("current", 0) / 2**20)
        m["R1.anon_mib_after_warm"] = round(mem.get("anon", 0) / 2**20)
        print(f"[{args.engine}] R1 done", flush=True)
        # ---- R2
        for c in (1, 8, 32):
            r = concurrent_mix(conn, c, args.r2_seconds, args.seed, params, expected)
            report["raw"][f"R2.c{c}"] = r
            m.update({f"R2.c{c}.ops_per_s": r["ops_per_s"], f"R2.c{c}.p99_ms": r["p99_ms"]})
            if r["mismatches"] or r["errors"]:
                errors.append(f"R2 c{c}: {r['mismatches']} mismatches, {r['errors']} errors")
        print(f"[{args.engine}] R2 done", flush=True)
        if args.dataset == "synthetic":  # P1, L2, W1, X1 and D1 stay on the synthetic graph
            # ---- P1
            report["raw"]["P1"] = p1(eng, conn, man, args.seed, params, args.p_reads, args.heavy_reps, m, dg, errors)
            print(f"[{args.engine}] P1 done", flush=True)
            # ---- L2, W1, X1, D1 (these change the database; read answers above were taken before)
            l2(conn, args.l2_nodes, args.seed, 500, m, dg)
            w1(conn, args.w_ops, 4, m, dg, errors)
            x1(conn, args.seed, params, expected, args.x_seconds, m, errors)
            m["peak_cgroup_mib_whole_run_before_kill"] = round(cgroup(eng.cid).get("peak", 0) / 2**20)
            report["raw"]["durability"] = durability_evidence(eng, m)
            conn = d1(eng, conn, args.d_seconds, m, dg, errors)
        report["status"] = "failed" if errors else "passed"
    except BaseException as e:
        report["status"] = "failed"
        report["failure"] = {"type": type(e).__name__, "message": str(e)[:4000]}
        raise
    finally:
        report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        report["machine_state_at_end"] = power_state()
        Path(args.out).write_text(json.dumps(report, indent=1, sort_keys=True, default=str) + "\n")
        if conn:
            conn.close()
        errs = A.cleanup_owned((eng.name, eng.name + "-import", eng.name + "-init", eng.name + "-memrec"), eng.volume, run_id)
        if errs:
            print(f"cleanup problems: {errs}", file=sys.stderr)
    print(args.out, report["status"], errors, flush=True)
    return 1 if errors else 0


def compare(paths) -> int:
    a, b = (json.loads(Path(p).read_text()) for p in paths)
    bad = []
    if a["dataset"] != b["dataset"]:
        bad.append("different data sets")
    if a["raw"].get("R1_params_sha256") != b["raw"].get("R1_params_sha256"):
        bad.append("different query parameters")
    for k in sorted(set(a["digests"]) | set(b["digests"])):
        if a["digests"].get(k) != b["digests"].get(k):
            bad.append(f"{k}: {a['engine']}={a['digests'].get(k)} {b['engine']}={b['digests'].get(k)}")
    for r in (a, b):
        bad += [f"{r['engine']} run error: {e}" for e in r["errors"]]
    print(f"compared {len(a['digests'])} answers: {'DIFFERENCES' if bad else 'identical'}")
    for line in bad[:50]:
        print("  MISMATCH", line)
    return 1 if bad else 0


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--engine", choices=("brainwire", "neo4j"), required=True)
    r.add_argument("--dataset", choices=("synthetic", "snb"), default="synthetic", help="snb: derived from LDBC SNB Interactive v1, see snb.py")
    r.add_argument("--brainwire-image", required=True)
    r.add_argument("--neo4j-image", default=NEO4J_IMAGE)
    r.add_argument("--scale", default="tiny", help="tiny (10k nodes), S (1M), M (10M) or a node count; for snb the scale factor (0.1, 1, 3)")
    r.add_argument("--seed", type=int, default=1)
    r.add_argument("--data-dir", default=str(DATA_DIR))
    r.add_argument("--out", required=True)
    r.add_argument("--context", help="local Docker context (default: the active one)")
    r.add_argument("--memory-mib", type=int, default=4096)
    r.add_argument("--cpus", type=int, default=4)
    r.add_argument("--quick", action="store_true", help="short durations for a pilot")
    for name in ("reads", "heavy_reps", "passes", "r2_seconds", "p_reads", "l2_nodes", "w_ops", "x_seconds", "d_seconds"):
        r.add_argument("--" + name.replace("_", "-"), type=int, dest=name)
    r.add_argument("--bulk-workers", type=int, default=4)
    r.add_argument("--bulk-batch", type=int, default=5000)
    r.add_argument("--allow-battery", action="store_true", help="run on battery or in Low Power Mode (not comparable)")
    r.add_argument("--min-free-gb", type=int, default=40)
    e = sub.add_parser("e2", help="E2, what a permission costs (see e2.py)")
    e.add_argument("--engine", choices=("brainwire", "neo4j"), required=True)
    e.add_argument("--brainwire-image", required=True)
    e.add_argument("--neo4j-image", default=NEO4J_IMAGE)
    e.add_argument("--scale", default="tiny", help="tiny (10k nodes), S (1M), M (10M) or a node count")
    e.add_argument("--seed", type=int, default=1)
    e.add_argument("--data-dir", default=str(DATA_DIR))
    e.add_argument("--out", required=True)
    e.add_argument("--context")
    e.add_argument("--memory-mib", type=int, default=4096)
    e.add_argument("--cpus", type=int, default=4)
    e.add_argument("--quick", action="store_true", help="fewer parameters and repetitions for a pilot")
    e.add_argument("--reads", type=int, help="parameters per query (default 20)")
    e.add_argument("--passes", type=int, help="repetitions of every parameter after the warm-up (default 5)")
    e.add_argument("--heavy-reps", type=int, help="repetitions of queries without parameters (default 5)")
    e.add_argument("--bulk-workers", type=int, default=4)
    e.add_argument("--bulk-batch", type=int, default=5000)
    e.add_argument("--allow-battery", action="store_true")
    e.add_argument("--min-free-gb", type=int, default=40)
    c = sub.add_parser("compare")
    c.add_argument("receipts", nargs=2)
    a = p.parse_args()
    if a.cmd == "e2":
        import e2
        sys.exit(e2.do_e2(sys.modules[__name__], a))
    sys.exit(do_run(a) if a.cmd == "run" else compare(a.receipts))


if __name__ == "__main__":
    main()
