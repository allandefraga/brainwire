"""Vector index over Bolt against numpy: scores, ACL, recall, restart and kill -9.

Synthetic data, random and clustered. Needs numpy and the neo4j driver.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

import numpy as np
from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from examples.python.create_service_tokens import create  # noqa: E402

DB = "workspace"
NEO4J = "CALL db.index.vector.queryNodes($i, $k, $q) YIELD node, score RETURN node.entity_id AS id, score"
FALKORDB = ("CALL db.idx.vector.queryNodes($i, 'embedding', $k, vecf32($q)) YIELD node, score "
            "RETURN node.entity_id AS id, score")


def random_vectors(rng, n, dim):
    return rng.standard_normal((n, dim)).astype(np.float32)


def clustered_vectors(rng, n, dim, clusters=40):
    """Like text embeddings: a common offset, uneven topics, tight neighbours."""
    centers = rng.standard_normal((clusters, dim)) + 0.7
    weight = 1.0 / np.arange(1, clusters + 1)
    which = rng.choice(clusters, n, p=weight / weight.sum())
    return (centers[which] + 0.25 * rng.standard_normal((n, dim))).astype(np.float32)


def distances(metric, data, q):
    data, q = data.astype(np.float64), q.astype(np.float64)
    if metric == "euclidean":
        return ((data - q) ** 2).sum(1)
    return 1 - data @ q / (np.linalg.norm(data, axis=1) * np.linalg.norm(q))


def check(metric, rows, data, q, mask, k, falkordb):
    """Compare one answer with brute force; the recall of the ids, exact scores."""
    d = distances(metric, data, q)
    visible = np.flatnonzero(mask)
    nearest = visible[np.argsort(d[visible], kind="stable")[:k]]
    assert len(rows) == len(nearest), (len(rows), len(nearest))
    ids = [int(r["id"]) for r in rows]
    assert len(set(ids)) == len(ids) and mask[ids].all(), "a hidden or repeated node"
    scores = np.array([r["score"] for r in rows])
    if falkordb:
        expected = d[ids] if metric == "cosine" else np.sqrt(d[ids])
        assert (np.diff(scores) >= 0).all()
    else:
        expected = 1 - d[ids] / 2 if metric == "cosine" else 1 / (1 + d[ids])
        assert (np.diff(scores) <= 0).all()
    np.testing.assert_allclose(scores, expected, rtol=1e-6, atol=1e-9)
    return len(set(ids) & set(nearest.tolist())) / len(nearest) if len(nearest) else 1.0


class Server:
    def __init__(self, binary, root):
        create(root / "auth", DB, acl_writer=True)
        policy_path = root / "auth/policy.json"
        policy = json.loads(policy_path.read_text())
        reader = next(p for p in policy["principals"] if p["id"] == "reader")
        # One credential, four views: the policy file is rewritten between them.
        self.policy_path, self.policy, self.reader = policy_path, policy, reader
        self.tokens = {r: json.loads((root / f"auth/{r}.json").read_text()) for r in ("writer", "reader")}
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.config = root / "brainwire.toml"
        self.config.write_text(f'''[server]
listen = "127.0.0.1:{self.port}"
data_dir = "{root / 'data'}"
default_database = "{DB}"
auth_file = "{policy_path}"
[memory]
cache = "64MiB"
memtables = "16MiB"
query = "128MiB"
limit = "2GiB"
''')
        ontology = root / "ontology.json"
        ontology.write_text(json.dumps({"version": "1", "edges": [], "nodes": [
            {"label": label, "properties": ["embedding"]} for label in ("Random", "Clustered", "Live")]}))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
        self.binary, self.root, self.process = binary, root, None
        subprocess.run([str(binary), "db", "create", DB, "--ontology", str(ontology),
                        "--config", str(self.config)], env=self.env, check=True, capture_output=True)

    def start(self, sees="writer"):
        self.reader["node_visibility"] = {"principals": [sees]}
        self.policy_path.write_text(json.dumps(self.policy))
        log = (self.root / "server.log").open("a")
        self.process = subprocess.Popen([str(self.binary), "serve", "--config", str(self.config)],
                                        env=self.env, stdout=log, stderr=log)
        for _ in range(1200):
            if self.process.poll() is not None:
                raise RuntimeError("temporary server stopped during startup")
            try:
                with self.driver("writer") as d, d.session(database=DB) as s:
                    s.run("RETURN 1").consume()
                return
            except Exception:
                time.sleep(.05)
        raise RuntimeError("temporary server did not start")

    def stop(self, how=signal.SIGTERM):
        if self.process:
            self.process.send_signal(how)
            self.process.wait(timeout=60)
        self.process = None

    def driver(self, role):
        auth = self.tokens[role]
        return GraphDatabase.driver(f"bolt://127.0.0.1:{self.port}",
                                    auth=(auth["principal"], auth["credentials"]),
                                    connection_timeout=2, max_transaction_retry_time=30)


def ready(session, name):
    for _ in range(2400):
        row = session.run("SHOW INDEXES YIELD name, state, type WHERE name = $n RETURN state, type",
                          n=name).single()
        if row["state"] == "vector_ready":
            assert row["type"] == "VECTOR"
            return
        time.sleep(.05)
    raise AssertionError(f"{name} did not become ready")


def groups(i):
    """Who sees node i: everyone, one in two, one in a hundred."""
    return ["all"] + ["half"] * (i % 2 == 0) + ["few"] * (i % 100 == 0)


def write(session, text, **params):
    """A write that meets the online build of the index conflicts, and is tried again."""
    session.execute_write(lambda tx: tx.run(text, **params).consume())


def load(session, label, data):
    for at in range(0, len(data), 500):
        rows = [{"id": str(i), "v": data[i].tolist()} for i in range(at, min(at + 500, len(data)))]
        write(session, f"UNWIND $rows AS r CREATE (:{label} {{entity_id: r.id, embedding: r.v}})", rows=rows)
        write(session, "CALL db.setNodeAcls($acls) YIELD updated RETURN updated", acls=[
            {"label": label, "entityId": r["id"], "allow": groups(int(r["id"]))} for r in rows])


def run(binary, n, dim):
    rng = np.random.default_rng(7)
    data = {"Random": random_vectors(rng, n, dim), "Clustered": clustered_vectors(rng, n, dim)}
    metric = {"Random": "euclidean", "Clustered": "cosine"}
    # Queries near stored points, as real ones are, and from the same distribution.
    queries = {label: np.concatenate([
        v[rng.choice(n, 15)] + 0.05 * rng.standard_normal((15, dim)).astype(np.float32),
        (random_vectors if label == "Random" else clustered_vectors)(rng, 15, dim)])
        for label, v in data.items()}
    masks = {"all": np.ones(n, bool), "half": np.arange(n) % 2 == 0,
             "few": np.arange(n) % 100 == 0, "nobody": np.zeros(n, bool)}
    recall = {}

    def compare(session, sees):
        for label, vectors in data.items():
            for k in (1, 10, 100):
                found = []
                for q in queries[label]:
                    for text, index, falkordb in ((NEO4J, f"v_{label}", False), (FALKORDB, label, True)):
                        rows = session.run(text, i=index, k=k, q=q.tolist()).data()
                        found.append(check(metric[label], rows, vectors, q, masks[sees], k, falkordb))
                recall[f"{label.lower()}@{k}/{sees}"] = round(float(np.mean(found)), 4)

    with tempfile.TemporaryDirectory(prefix="brainwire-vector-") as temporary:
        server = Server(binary, Path(temporary))
        try:
            server.start("all")
            with server.driver("writer") as driver, driver.session(database=DB) as session:
                # One label is indexed as it loads, the other afterwards.
                for label, late in (("Random", False), ("Clustered", True)):
                    ddl = (f"CREATE VECTOR INDEX v_{label} FOR (n:{label}) ON (n.embedding) OPTIONS "
                           f"{{indexConfig: {{`vector.dimensions`: {dim}, "
                           f"`vector.similarity_function`: '{metric[label]}'}}}}")
                    if late:
                        load(session, label, data[label])
                    session.run(ddl).consume()
                    if not late:
                        load(session, label, data[label])
                    ready(session, f"v_{label}")
            for sees in masks:
                server.stop()  # every view is also a restart
                server.start(sees)
                with server.driver("reader") as driver, driver.session(database=DB) as session:
                    compare(session, sees)
                    try:
                        session.run("DROP INDEX v_Random").consume()
                        raise AssertionError("a reader dropped an index")
                    except Neo4jError as error:
                        assert error.code.startswith("Neo.ClientError.Security"), error.code

            # kill -9 in the middle of writes and of a build: what was acknowledged is found.
            live = random_vectors(rng, 4000, 8)
            acknowledged = 0
            with server.driver("writer") as driver, driver.session(database=DB) as session:
                session.run("CREATE VECTOR INDEX FOR (n:Live) ON (n.embedding) "
                            "OPTIONS {dimension: 8, similarityFunction: 'euclidean'}").consume()
                for at in range(0, len(live), 50):
                    write(session, "UNWIND $rows AS r CREATE (:Live {entity_id: r.id, embedding: r.v})",
                          rows=[{"id": str(i), "v": live[i].tolist()} for i in range(at, at + 50)])
                    acknowledged = at + 50
                    if acknowledged == 2500:
                        server.stop(signal.SIGKILL)
                        break
            server.start()
            with server.driver("writer") as driver, driver.session(database=DB) as session:
                ready(session, "vector_Live_embedding")
                count = session.run("MATCH (n:Live) RETURN count(n) AS c").single()["c"]
                assert count >= acknowledged, (count, acknowledged)
                for q in random_vectors(rng, 20, 8):
                    rows = session.run(FALKORDB, i="Live", k=10, q=q.tolist()).data()
                    assert check("euclidean", rows, live[:count], q, np.ones(count, bool), 10, True) == 1
            server.stop()
            audit = subprocess.run([str(binary), "db", "check", DB, "--config", str(server.config)],
                                   env=server.env, capture_output=True, text=True)
            assert audit.returncode == 0, audit.stdout + audit.stderr
            assert "vector_indexes=3" in audit.stdout and f"vectors={2 * n + count}" in audit.stdout, audit.stdout
        finally:
            if server.process:
                server.process.kill()
                server.process.wait()
    assert min(recall.values()) >= 0.95, recall
    return {"result": "PASS", "synthetic": True, "nodes": 2 * n, "dimensions": dim, "recall": recall}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/brainwire")
    parser.add_argument("--nodes", type=int, default=3000, help="per data set")
    parser.add_argument("--dimensions", type=int, default=128)
    args = parser.parse_args()
    print(json.dumps(run(args.binary.resolve(), args.nodes, args.dimensions), indent=2))
