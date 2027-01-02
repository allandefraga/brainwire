#!/usr/bin/env python3
"""Compare vector search in Brainwire, FalkorDB and Qdrant on the same synthetic vectors.

The servers must already be running (see --help for the addresses). Data is clustered, like
text embeddings: unit vectors around topics of uneven size. The truth for recall comes from
numpy. With --steps the load stops at each size to measure it: run one system at a time, alone.
Searches of several systems are interleaved. Prints one JSON line per size, with the load
average of the machine beside the latencies.

    uv run --no-project --with numpy --with neo4j --with falkordb --with qdrant-client \\
        python scripts/bench_vectors.py --steps 100000,1000000 --systems brainwire
"""
import argparse
import json
import os
import statistics
import subprocess
import tempfile
import time

import numpy as np

LABEL, K = "Doc", 10


def dataset(n, dim, queries, seed=7, topics=1000):
    """Clustered unit vectors in chunks, and queries from the same distribution."""
    rng = np.random.default_rng(seed)
    offset = 0.4 * rng.standard_normal(dim).astype(np.float32)
    centers = rng.standard_normal((topics, dim)).astype(np.float32) + offset
    weight = 1.0 / np.arange(1, topics + 1) ** 0.7
    weight /= weight.sum()

    def draw(count):
        which = rng.choice(topics, count, p=weight)
        v = centers[which] + 0.6 * rng.standard_normal((count, dim)).astype(np.float32)
        return v / np.linalg.norm(v, axis=1, keepdims=True)

    # In a file, not in memory: a million vectors are 3 GB, taken from the servers under test.
    data = np.memmap(tempfile.TemporaryFile(), np.float32, "w+", shape=(n, dim))
    for at in range(0, n, 50_000):
        data[at:at + 50_000] = draw(min(50_000, n - at))
    return data, draw(queries)


def truth(data, queries, chunk=50_000):
    best = [[] for _ in queries]
    for at in range(0, len(data), chunk):
        near = queries @ data[at:at + chunk].T
        for i, top in enumerate(np.argpartition(-near, K, axis=1)[:, :K]):
            best[i] = sorted(best[i] + [(near[i, t], at + int(t)) for t in top])[-K:]
    return [{node for _, node in b} for b in best]


class Brainwire:
    name = "brainwire"

    def __init__(self, args):
        from neo4j import GraphDatabase
        self.driver = GraphDatabase.driver(args.brainwire, auth=None, max_transaction_retry_time=0)
        self.session = self.driver.session(database=args.brainwire_db)

    def create(self, dim):
        self.session.run(f"CREATE VECTOR INDEX docs FOR (n:{LABEL}) ON (n.embedding) OPTIONS "
                         f"{{indexConfig: {{`vector.dimensions`: {dim}, "
                         "`vector.similarity_function`: 'cosine'}}").consume()

    def insert(self, at, vectors):
        rows = [{"id": str(at + i), "v": v} for i, v in enumerate(vectors.tolist())]
        self.session.run(f"UNWIND $rows AS r CREATE (:{LABEL} {{entity_id: r.id, embedding: r.v}})",
                         rows=rows).consume()

    def wait(self):
        while self.session.run("SHOW INDEXES YIELD name, state WHERE name = 'docs' RETURN state"
                               ).single()["state"] != "vector_ready":
            time.sleep(.5)

    def search(self, q):
        rows = self.session.run("CALL db.index.vector.queryNodes('docs', $k, $q) YIELD node "
                                "RETURN node.entity_id AS id", k=K, q=q)
        return {int(r["id"]) for r in rows}


class FalkorDB:
    name = "falkordb"

    def __init__(self, args):
        from falkordb import FalkorDB as Client
        host, port = args.falkordb.split(":")
        self.graph = Client(host=host, port=int(port)).select_graph("bench")
        self.ef = f", efRuntime:{args.ef}" if args.ef else ""
        if args.ef and args.skip_load:  # part of the index in FalkorDB
            self.graph.query(f"DROP VECTOR INDEX FOR (n:{LABEL}) ON (n.embedding)")
            self.create_index(args.dimensions)
            self.wait()

    def create(self, dim):
        self.graph.query(f"CREATE INDEX FOR (n:{LABEL}) ON (n.id)")
        self.create_index(dim)

    def create_index(self, dim):
        self.graph.query(f"CREATE VECTOR INDEX FOR (n:{LABEL}) ON (n.embedding) "
                         f"OPTIONS {{dimension:{dim}, similarityFunction:'cosine'{self.ef}}}")

    def insert(self, at, vectors):
        rows = [{"id": at + i, "v": v} for i, v in enumerate(vectors.tolist())]
        self.graph.query(f"UNWIND $rows AS r CREATE (:{LABEL} {{id: r.id, embedding: vecf32(r.v)}})",
                         {"rows": rows})

    def wait(self):
        while any(row[-2] != "OPERATIONAL" for row in self.graph.query(
                "CALL db.indexes() YIELD label, properties, types, options, language, stopwords, "
                "entitytype, status, info RETURN label, status, info").result_set):
            time.sleep(.5)

    def search(self, q):
        rows = self.graph.query(f"CALL db.idx.vector.queryNodes('{LABEL}', 'embedding', {K}, "
                                "vecf32($q)) YIELD node RETURN node.id", {"q": q}).result_set
        return {r[0] for r in rows}


class Qdrant:
    name = "qdrant"

    def __init__(self, args):
        from qdrant_client import QdrantClient, models
        self.m = models
        host, port, grpc = args.qdrant.split(":")
        self.client = QdrantClient(host=host, port=int(port), grpc_port=int(grpc), prefer_grpc=True,
                                   timeout=600)
        self.params = models.SearchParams(hnsw_ef=args.ef, quantization=models.QuantizationSearchParams(
            rescore=True, oversampling=4)) if args.ef else None

    def create(self, dim):
        m = self.m
        self.client.create_collection(
            "bench", vectors_config=m.VectorParams(size=dim, distance=m.Distance.COSINE, on_disk=True),
            quantization_config=m.ScalarQuantization(scalar=m.ScalarQuantizationConfig(
                type=m.ScalarType.INT8, always_ram=True)))

    def insert(self, at, vectors):
        self.client.upsert("bench", wait=True, points=self.m.Batch(
            ids=list(range(at, at + len(vectors))), vectors=vectors.tolist()))

    def wait(self):
        time.sleep(3)  # the optimizer starts a moment after the last insert
        while True:
            info = self.client.get_collection("bench")
            if info.status == self.m.CollectionStatus.GREEN:
                return
            time.sleep(.5)

    def search(self, q):
        hits = self.client.query_points("bench", query=q, limit=K, with_payload=False,
                                        search_params=self.params).points
        return {h.id for h in hits}


def container(name):
    """Memory now and disk of a container, as Docker reports them."""
    try:
        memory = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", name],
                                capture_output=True, text=True, check=True).stdout.split("/")[0].strip()
        anon = subprocess.run(["docker", "exec", name, "sh", "-c",
                               "grep '^anon ' /sys/fs/cgroup/memory.stat"],
                              capture_output=True, text=True).stdout.split()
        path = {"bw-vec-qdrant": "/qdrant/storage", "bw-vec-falkor": "/var/lib/falkordb/data"}.get(name, "/data")
        disk = subprocess.run(["docker", "exec", name, "du", "-sk", path],
                              capture_output=True, text=True).stdout.split()
        return {"memory": memory, "anon_mib": round(int(anon[1]) / 2**20) if anon else None,
                "disk_mib": round(int(disk[0]) / 1024) if disk else None}
    except (OSError, subprocess.CalledProcessError, ValueError, IndexError):
        return {}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--steps", default="100000", help="sizes to measure, growing")
    p.add_argument("--dimensions", type=int, default=768)
    p.add_argument("--queries", type=int, default=200)
    p.add_argument("--batch", type=int, default=500)
    p.add_argument("--systems", default="brainwire,falkordb,qdrant")
    p.add_argument("--skip-load", action="store_true")
    p.add_argument("--loaded", type=int, default=0, help="vectors already there: resume a load")
    p.add_argument("--ef", type=int, help="candidates the two HNSW indexes keep per search")
    p.add_argument("--brainwire", default="bolt://127.0.0.1:17687")
    p.add_argument("--brainwire-db", default="bench")
    p.add_argument("--falkordb", default="127.0.0.1:16379")
    p.add_argument("--qdrant", default="127.0.0.1:16333:16334", help="host:http port:grpc port")
    args = p.parse_args()
    steps = [int(n) for n in args.steps.split(",")]
    data, queries = dataset(steps[-1], args.dimensions, args.queries)
    kinds = {c.name: c for c in (Brainwire, FalkorDB, Qdrant)}
    systems = [kinds[name](args) for name in args.systems.split(",")]
    if not args.skip_load and not args.loaded:
        for system in systems:
            system.create(args.dimensions)
    before = args.loaded
    for step in steps:
        report = {"vectors": step, "ef": args.ef, "systems": {s.name: {} for s in systems}}
        for system in systems if not args.skip_load else []:
            started = time.monotonic()
            for at in range(before, step, args.batch):
                system.insert(at, data[at:min(at + args.batch, step)])
            inserted = time.monotonic() - started
            system.wait()
            report["systems"][system.name] = {"added": step - before, "insert_s": round(inserted, 1),
                                              "ready_s": round(time.monotonic() - started, 1)}
        before = step
        measure(report, systems, queries, truth(data[:step], queries))
        print(json.dumps(report), flush=True)


def measure(report, systems, queries, exact):
    times = {s.name: [] for s in systems}
    recall = {s.name: [] for s in systems}
    report["load_average_before"] = round(os.getloadavg()[0], 1)
    for i, q in enumerate(queries.tolist()):
        for system in systems[i % len(systems):] + systems[:i % len(systems)]:
            if i < 5:
                system.search(q)
            started = time.perf_counter()
            found = system.search(q)
            times[system.name].append((time.perf_counter() - started) * 1000)
            recall[system.name].append(len(found & exact[i]) / K)
    report["load_average_after"] = round(os.getloadavg()[0], 1)
    for system in systems:
        ms = sorted(times[system.name])
        report["systems"][system.name] |= {
            "p50_ms": round(statistics.median(ms), 1), "p95_ms": round(ms[int(.95 * len(ms))], 1),
            "min_ms": round(ms[0], 1), "recall_at_10": round(statistics.mean(recall[system.name]), 4),
            **container({"brainwire": "bw-vec-brainwire", "falkordb": "bw-vec-falkor",
                         "qdrant": "bw-vec-qdrant"}[system.name])}


if __name__ == "__main__":
    main()
