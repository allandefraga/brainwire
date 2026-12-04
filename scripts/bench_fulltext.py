#!/usr/bin/env python3
"""Measure the native full-text index on a seeded synthetic corpus.

Starts a temporary release server, loads --docs documents (Portuguese and
English, Zipf vocabulary, a 10%-visible restricted reader), builds the index
online, then prints one JSON report. Pass --binary for the release build. Run
nothing else heavy meanwhile; see BENCHMARKS.md for the conditions.

`open_s_difference_upper_bound` is the difference of two server opens, with and
without the index. It includes opening the larger store, so it bounds the
statistics rebuild from above. The commit-latency documents carry no ACL.
"""
import argparse
import bisect
import collections
import hashlib
import json
import math
import os
from pathlib import Path
import random
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
GRAPH = "bench"
INDEX = "doc_text"
VOCAB = 30_000  # words per language
TITLE_TOKENS = 8
BODY_TOKENS = 200
VISIBLE = 0.10
MAX_DOCS = 2_000_000
QUERY = ("CALL db.index.fulltext.queryNodes($index, $q, {limit: 10}) "
         "YIELD node, score RETURN node.entity_id AS id, score")

# Syllables carry the Portuguese accents so folding has work to do.
SYLLABLES = {
    "pt": "ba be bi bo bu ca ce ci co cu da de di do du fa fe fi fo ga ge gi go la le li lo lu "
          "ma me mi mo mu na ne ni no pa pe pi po pu ra re ri ro sa se si so ta te ti to tu va "
          "ve vi vo ção ões ão é ê á â í ó ô ú ç".split(),
    "en": "an be by ca ch de dy er fi gh ho in jo ke la li mo ne ou ph qu re sh st th tr un "
          "ve wa wh xe yo zi ing ed ly tion ment ous".split(),
}


def bounded(text, low, high):
    value = int(text)
    if not low <= value <= high:
        raise argparse.ArgumentTypeError(f"must be between {low} and {high}")
    return value


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, default=ROOT / "target/release/brainwire")
    p.add_argument("--docs", type=lambda t: bounded(t, 1_000, MAX_DOCS), default=1_000_000)
    p.add_argument("--seed", type=lambda t: bounded(t, 0, 2**32 - 1), default=7)
    p.add_argument("--batch", type=lambda t: bounded(t, 1, 5_000), default=1_000)
    p.add_argument("--samples", type=lambda t: bounded(t, 1, 100), default=5,
                   help="timed rounds over each query class")
    p.add_argument("--commit-samples", type=lambda t: bounded(t, 50, 20_000), default=1_000)
    p.add_argument("--workdir", type=Path, default=None,
                   help="parent for the temporary store (deleted afterwards)")
    return p.parse_args(argv)


def vocabulary(seed, language):
    """VOCAB distinct pseudo-words and their cumulative Zipf (s = 1) weights."""
    rng = random.Random(f"{seed}/{language}/vocab")
    words, seen = [], set()
    while len(words) < VOCAB:
        word = "".join(rng.choice(SYLLABLES[language]) for _ in range(rng.randint(2, 4)))
        if word not in seen:
            seen.add(word)
            words.append(word)
    cumulative, total = [], 0.0
    for rank in range(1, VOCAB + 1):
        total += 1.0 / rank
        cumulative.append(total)
    return words, cumulative


def documents(seed, count, offset=0, body_tokens=BODY_TOKENS):
    """Yield (id, title, body, visible_to_reader), identical for a given seed."""
    vocab = {lang: vocabulary(seed, lang) for lang in ("pt", "en")}
    for i in range(offset, offset + count):
        rng = random.Random(f"{seed}/doc/{i}")
        words, cumulative = vocab["pt" if rng.random() < 0.5 else "en"]
        title = " ".join(rng.choices(words, cum_weights=cumulative, k=TITLE_TOKENS))
        body = " ".join(rng.choices(words, cum_weights=cumulative,
                                    k=rng.randint(body_tokens - 20, body_tokens + 20)))
        yield f"d{i}", title, body, rng.random() < VISIBLE


def digest(seed, count):
    h = hashlib.sha256()
    for doc in documents(seed, count):
        h.update(repr(doc).encode())
    return h.hexdigest()


def p95(values):
    return sorted(values)[math.ceil(.95 * len(values)) - 1]


def summary(values):
    return {"n": len(values), "p50_ms": statistics.median(values), "p95_ms": p95(values)}


def tree_bytes(path):
    return sum(f.stat().st_size for f in Path(path).rglob("*") if f.is_file())


def machine():
    def sysctl(name):
        return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True).stdout.strip()
    return {"cpu": sysctl("machdep.cpu.brand_string"), "cores": sysctl("hw.ncpu"),
            "ram_bytes": sysctl("hw.memsize"), "os": subprocess.run(
                ["uname", "-srm"], capture_output=True, text=True).stdout.strip()}


class Server:
    def __init__(self, binary, root):
        sys.path.insert(0, str(ROOT))
        from examples.python.create_service_tokens import create
        create(root / "auth", GRAPH, acl_writer=True)
        policy_path = root / "auth/policy.json"
        policy = json.loads(policy_path.read_text())
        for principal in policy["principals"]:
            if principal["id"] == "reader":
                principal["node_visibility"] = {"principals": ["reader"]}
        policy_path.write_text(json.dumps(policy))
        self.credentials = {r: json.loads((root / f"auth/{r}.json").read_text())
                            for r in ("writer", "reader")}
        self.binary, self.root, self.process, self.rss = binary, root, None, 0
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.config = root / "brainwire.toml"
        self.config.write_text(f'''[server]
listen = "127.0.0.1:{self.port}"
data_dir = "{root / 'data'}"
default_database = "{GRAPH}"
auth_file = "{policy_path}"
[memory]
cache = "1GiB"
memtables = "256MiB"
query = "512MiB"
limit = "12GiB"
''')
        ontology = root / "ontology.json"
        ontology.write_text(json.dumps({"version": "1", "nodes": [
            {"label": "Doc", "properties": ["title", "body"]},
            {"label": "Plain", "properties": ["title", "body"]}], "edges": []}))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("BRAINWIRE_")}
        subprocess.run([str(binary), "db", "create", GRAPH, "--ontology", str(ontology),
                        "--config", str(self.config)], env=self.env, check=True, capture_output=True)

    def start(self):
        """Start the server; return seconds until a query is answered."""
        started = time.monotonic()
        self.log = (self.root / "server.log").open("a")
        self.process = subprocess.Popen([str(self.binary), "serve", "--config", str(self.config)],
                                        env=self.env, stdout=self.log, stderr=self.log)
        threading.Thread(target=self._watch, args=(self.process.pid,), daemon=True).start()
        while True:
            if self.process.poll() is not None:
                raise RuntimeError("server stopped during startup")
            try:
                with self.driver("writer") as d, d.session(database=GRAPH) as s:
                    s.run("CALL db.labels() YIELD label RETURN label").consume()
                return time.monotonic() - started
            except Exception:
                time.sleep(.02)

    def _watch(self, pid):
        while self.process and self.process.pid == pid and self.process.poll() is None:
            out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
            if out.stdout.strip():
                self.rss = max(self.rss, int(out.stdout) * 1024)
            time.sleep(2)

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=120)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.process = None

    def driver(self, role):
        from neo4j import GraphDatabase
        auth = self.credentials[role]
        return GraphDatabase.driver(f"bolt://127.0.0.1:{self.port}",
                                    auth=(auth["principal"], auth["credentials"]),
                                    connection_timeout=2, max_transaction_retry_time=0)


def load(session, args, df):
    """Create the Doc nodes with ACLs in batches; count document frequencies."""
    raw = 0
    batch = []

    def flush():
        rows = [{"id": i, "title": t, "body": b} for i, t, b, _ in batch]
        acls = [{"label": "Doc", "entityId": i, "allow": ["reader" if v else "writer"]}
                for i, _, _, v in batch]

        def work(tx):
            tx.run("UNWIND $rows AS r CREATE (:Doc {entity_id: r.id, title: r.title, body: r.body})",
                   rows=rows).consume()
            tx.run("CALL db.setNodeAcls($acls) YIELD updated RETURN count(*)", acls=acls).consume()
        session.execute_write(work)
        batch.clear()

    for doc in documents(args.seed, args.docs):
        df.update(set(doc[1].split()) | set(doc[2].split()))
        raw += len(doc[1].encode()) + len(doc[2].encode())
        batch.append(doc)
        if len(batch) == args.batch:
            flush()
    if batch:
        flush()
    return raw


def query_sets(df, docs, seed):
    rng = random.Random(f"{seed}/queries")
    rare = sorted(t for t, n in df.items() if docs * 1e-4 <= n <= docs * 0.01)
    common = sorted(t for t, n in df.items() if n >= docs * 0.30)
    if len(rare) < 100 or not common:
        raise RuntimeError(f"vocabulary does not cover the df bands (rare={len(rare)}, common={len(common)})")
    return {
        "rare_mixed": [" ".join(rng.sample(rare, rng.choice((2, 3)))) for _ in range(40)],
        "common": [rng.choice(common) for _ in range(20)],
        "common_plus_rare": [f"{rng.choice(common)} {rng.choice(rare)}" for _ in range(20)],
    }, {"rare_terms": len(rare), "common_terms": len(common)}


def timed(session, text):
    start = time.perf_counter()
    rows = session.run(QUERY, index=INDEX, q=text).data()
    return (time.perf_counter() - start) * 1000, len(rows)


def measure_queries(driver, sets, samples):
    out = {}
    with driver.session(database=GRAPH) as session:
        for name, queries in sets.items():
            for q in queries:  # warm
                timed(session, q)
            times, hits = [], 0
            for _ in range(samples):
                for q in queries:
                    ms, n = timed(session, q)
                    times.append(ms)
                    hits += n
            out[name] = {**summary(times), "mean_hits": hits / len(times)}
    return out


def wait_ready(session, deadline=7200):
    start = time.monotonic()
    while time.monotonic() - start < deadline:
        row = session.run("SHOW INDEXES YIELD name, state WHERE name = $n RETURN state", n=INDEX).single()
        if row and row["state"] == "fulltext_ready":
            return time.monotonic() - start
        time.sleep(.25)
    raise TimeoutError("full-text index did not become ready")


def commit_latency(session, args):
    """Alternate one-document commits into the indexed and the plain label."""
    times = {"Doc": [], "Plain": []}
    docs = documents(args.seed + 1, args.commit_samples * 2, offset=10**7)
    for i, (ident, title, body, _) in enumerate(docs):
        label = "Doc" if i % 2 == 0 else "Plain"
        start = time.perf_counter()
        session.run(f"CREATE (:{label} {{entity_id: $id, title: $t, body: $b}})",
                    id=ident, t=title, b=body).consume()
        times[label].append((time.perf_counter() - start) * 1000)
    return {"with_index": summary(times["Doc"]), "without_index": summary(times["Plain"])}


def run(args):
    parent = args.workdir or Path(tempfile.gettempdir())
    parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix="brainwire-ftbench-", dir=parent))
    report = {"docs": args.docs, "seed": args.seed, "machine": machine(),
              "binary": str(args.binary.name)}
    server = Server(args.binary, root)
    try:
        server.start()
        df = collections.Counter()
        t0 = time.monotonic()
        with server.driver("writer") as writer, writer.session(database=GRAPH) as session:
            raw = load(session, args, df)
            report["load_s"] = time.monotonic() - t0
            report["raw_text_bytes"] = raw
            sets, bands = query_sets(df, args.docs, args.seed)
            report["bands"] = bands
        time.sleep(60)  # same settle before both size readings
        server.stop()
        report["store_bytes_without_index"] = tree_bytes(root / "data")
        report["open_s_without_index"] = server.start()
        with server.driver("writer") as writer, writer.session(database=GRAPH) as session:
            started = time.monotonic()
            session.run(f"CREATE FULLTEXT INDEX {INDEX} FOR (n:Doc) ON EACH [n.title, n.body]").consume()
            wait_ready(session)
            build = time.monotonic() - started
            report["build_s"] = build
            report["build_docs_per_s"] = args.docs / build
            row = session.run("SHOW INDEXES YIELD name, documents, truncatedDocuments "
                              "WHERE name = $n RETURN documents, truncatedDocuments", n=INDEX).single()
            report["indexed_documents"] = row["documents"]
            report["truncated_documents"] = row["truncatedDocuments"]
            if row["documents"] != args.docs:
                raise AssertionError(f"index holds {row['documents']} documents, expected {args.docs}")
        time.sleep(60)  # let background compaction settle before the size reading
        server.stop()
        report["store_bytes_with_index"] = tree_bytes(root / "data")
        grown = report["store_bytes_with_index"] - report["store_bytes_without_index"]
        report["fulltext_bytes_over_raw_text"] = grown / raw
        report["open_s_with_index"] = server.start()
        report["open_s_difference_upper_bound"] = report["open_s_with_index"] - report["open_s_without_index"]
        with server.driver("writer") as writer, writer.session(database=GRAPH) as session:
            report["commit_latency"] = commit_latency(session, args)
        with server.driver("writer") as writer, server.driver("reader") as reader:
            unrestricted = measure_queries(writer, sets, args.samples)
            restricted = measure_queries(reader, sets, args.samples)
        report["queries_unrestricted"] = unrestricted
        report["queries_restricted"] = restricted
        report["restricted_over_unrestricted_p95"] = {
            k: restricted[k]["p95_ms"] / unrestricted[k]["p95_ms"] for k in sets}
        report["server_rss_peak_bytes"] = server.rss
        return report
    finally:
        server.stop()
        shutil.rmtree(root, ignore_errors=True)


def main(argv=None):
    args = parse_args(argv)
    if not args.binary.is_file():
        sys.exit(f"binary not found: {args.binary}")
    print(json.dumps(run(args), indent=2))


if __name__ == "__main__":
    main()
