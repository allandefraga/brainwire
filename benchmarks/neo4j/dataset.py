"""Deterministic synthetic graph: spec, generator, CSV writer and CSV reader.

One seed gives one byte-identical data set. Constraints chosen so that both engines can hold it:
one label per node, and at most one relationship per (type, source, target). Degrees are skewed:
out-degree is Pareto-distributed and targets are drawn with a power law, so low-numbered nodes are hubs.
The same shard files feed `neo4j-admin database import` and the Brainwire online bulk loader.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import random
from array import array
from datetime import date, timedelta
from pathlib import Path

LABELS = {"Person": .30, "Doc": .40, "Org": .10, "Tag": .10, "Place": .10}
PREFIX = {"Person": "P", "Doc": "D", "Org": "O", "Tag": "T", "Place": "L"}
# type: (source label, target label, share of all edges)
RELS = {"KNOWS": ("Person", "Person", .25), "AUTHORED": ("Person", "Doc", .15), "CITES": ("Doc", "Doc", .20),
        "TAGGED": ("Doc", "Tag", .15), "MENTIONS": ("Doc", "Person", .10), "WORKS_AT": ("Person", "Org", .05),
        "LIVES_IN": ("Person", "Place", .05), "BASED_IN": ("Org", "Place", .05)}
EDGES_PER_NODE = 4
USERS, PUBLIC_SHARE = 1000, .2
WORDS = ("amber basil cedar delta ember fjord grain harbor iris juniper kelp lumen marble nectar onyx pearl quartz "
         "raven sable tundra umber velvet willow xenon yarrow zephyr atlas birch cobalt dune elm flint glacier "
         "heron indigo jade kiln lagoon moss nimbus opal prairie quill reef sage thistle upland vale wren "
         "yew zinc anchor bridge canyon dock estuary forge grove hollow inlet jetty knoll ledge mesa").split()
INDEXED = {"Person": ["name"], "Doc": ["score", "created"]}
NODE_PROPS = ["entity_id", "name", "created", "score", "tags"]
NODE_HEADER = "entity_id:ID,name,created:date,score:long,tags:string[],readers:string[]"
REL_HEADER = ":START_ID,:END_ID"
# E2 (price of a permission): access lists that give a reader exactly a chosen share of every label. Share in parts per thousand.
SHARES = {"s100": 1000, "s50": 500, "s10": 100, "s1": 10, "s01": 1}
EMB_DIM = 8
E2_NODE_HEADER = {"Doc": NODE_HEADER + ",emb:float[]"}


class Ranks:
    """A fixed permutation of 0..n-1 whose first k entries are exactly the nodes a share-k/n reader sees. The first `hubs`
    nodes (the high-degree ones) come first, so every reader sees the hubs; the rest are spread by a stride coprime to n."""

    def __init__(self, n: int):
        self.n, self.h = n, min(20, max(1, -(-n // 1000))) if n else 0
        self.m = n - self.h
        k = max(1, int(self.m * 0.6180339887)) if self.m > 1 else 1
        while self.m > 1 and math.gcd(k, self.m) != 1:
            k += 1
        self.k = k

    def __call__(self, i: int) -> int:
        return i if i < self.h else self.h + ((i - self.h) * self.k) % self.m


def visible_count(n: int, permille: int) -> int:
    return min(n, -(-n * permille // 1000))


def e2_readers(rank: int, n: int, noise: list) -> list:
    """Principal tokens that may read a node of this rank, plus two tokens no caller holds (the list has a realistic length)."""
    return [t for t, pm in SHARES.items() if rank < visible_count(n, pm)] + noise


def e2_embedding(seed: int, i: int) -> list:
    r = random.Random(f"{seed}:emb:{i}")
    return [round(r.gauss(0, 1), 4) for _ in range(EMB_DIM)]


def counts(nodes: int) -> dict:
    out = {label: int(nodes * share) for label, share in LABELS.items()}
    out["Person"] += nodes - sum(out.values())
    return out


def key(label: str, i: int) -> str:
    return f"{PREFIX[label]}{i:08d}"


def node_rows(label: str, n: int, seed: int, start: int = 0):
    """Yield (id, name, created, score, tags, readers); readers is the per-node list of principals."""
    r = random.Random(f"{seed}:node:{label}:{start}")
    rnd, nw = r.random, len(WORDS)
    for i in range(start, start + n):
        if label == "Doc":
            name = " ".join(WORDS[int(rnd() * nw)] for _ in range(6))
        else:
            name = f"{WORDS[int(rnd() * nw)]} {WORDS[int(rnd() * nw)]} {i}"
        created = (date(2015, 1, 1) + timedelta(days=int(rnd() * 4000))).isoformat()
        score = int(rnd() * 1_000_000)
        tags = [f"t{int(rnd() * 50):02d}" for _ in range(int(rnd() * 5))]
        readers = ["public"] if rnd() < PUBLIC_SHARE else []
        readers += [f"u{int(rnd() * USERS):04d}" for _ in range(1 + int(rnd() * 5))]
        yield key(label, i), name, created, score, tags, list(dict.fromkeys(readers))


def edge_pairs(rel: str, nodes: int, seed: int, cap: int = 5000):
    """Yield (src_index, dst_index) with no duplicate pair, no self loop; targets skewed towards low indexes."""
    src, dst, share = RELS[rel]
    c = counts(nodes)
    ns, nd = c[src], c[dst]
    target = int(nodes * EDGES_PER_NODE * share)
    r = random.Random(f"{seed}:edge:{rel}")
    rnd = r.random
    alpha = 2.2
    xm = target / ns * (alpha - 1) / alpha
    for i in range(ns):
        deg = min(int(xm * (1 - rnd()) ** (-1 / alpha) + rnd()), cap, nd - 1)
        seen: set = set()
        for _ in range(deg):
            for _try in range(8):
                j = int(nd * rnd() ** 3)
                if j not in seen and not (src == dst and j == i):
                    seen.add(j)
                    yield i, j
                    break


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _write_sharded(out: Path, stem: str, header: str, rows, shard_rows: int) -> tuple[list, int]:
    (out / f"header-{stem}.csv").write_text(header + "\n")
    files, total, f, w, in_shard = [], 0, None, None, 0
    for row in rows:
        if f is None or in_shard == shard_rows:
            if f:
                f.close()
            name = f"{stem}-{len(files):04d}.csv"
            files.append(name)
            f = (out / name).open("w", newline="")
            w, in_shard = csv.writer(f, lineterminator="\n"), 0
        w.writerow(row)
        in_shard += 1
        total += 1
    if f:
        f.close()
    return files, total


def write_dataset(out: Path, nodes: int, seed: int, shard_rows: int = 250_000, acl: str = "random", keep: int | None = None) -> dict:
    """Write CSV shards (Neo4j import header files included) and manifest.json; return the manifest.
    acl="random" (the default) is the data set of the other workloads. acl="shares" (E2) gives every node the tokens of SHARES
    that match its rank and an embedding (Doc); `keep`, a share in parts per thousand, leaves out the nodes a reader of that share
    may not see and every relationship that touches one: the physically reduced graph. The other properties are the same values."""
    out.mkdir(parents=True, exist_ok=True)
    c = counts(nodes)
    ranks = {l: Ranks(n) for l, n in c.items()}
    cut = {l: visible_count(n, keep) if keep is not None else n for l, n in c.items()}
    man = {"nodes": nodes, "seed": seed, "label_counts": dict(c), "files": {}, "rel_counts": {}, "degree": {}, "acl": acl, "keep_permille": keep,
           "generator_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), "sha256": {}}

    def node_source(label, n):
        for i, (k, nm, cr, sc, t, rd) in enumerate(node_rows(label, n, seed)):
            if acl == "random":
                yield (k, nm, cr, sc, ";".join(t), ";".join(rd))
                continue
            rk = ranks[label](i)
            if rk >= cut[label]:
                continue
            noise = ["n" + x[1:] for x in rd if x.startswith("u")][:2]
            row = (k, nm, cr, sc, ";".join(t), ";".join(e2_readers(rk, n, noise)))
            yield row + (";".join(map(str, e2_embedding(seed, i))),) if label == "Doc" else row
    for label, n in c.items():
        rows = node_source(label, n)
        header = E2_NODE_HEADER.get(label, NODE_HEADER) if acl == "shares" else NODE_HEADER
        man["files"][label], man["label_counts"][label] = _write_sharded(out, label, header, rows, shard_rows)
    for rel, (src, dst, _) in RELS.items():
        indeg = array("I", [0]) * c[dst]
        out_deg = {"max": 0, "last": -1, "run": 0}

        def rows():
            for i, j in edge_pairs(rel, nodes, seed):
                if keep is not None and not (ranks[src](i) < cut[src] and ranks[dst](j) < cut[dst]):
                    continue
                indeg[j] += 1
                out_deg["run"] = out_deg["run"] + 1 if i == out_deg["last"] else 1
                out_deg["max"], out_deg["last"] = max(out_deg["max"], out_deg["run"]), i
                yield key(src, i), key(dst, j)
        man["files"]["rel:" + rel], man["rel_counts"][rel] = _write_sharded(out, "rel-" + rel, REL_HEADER, rows(), shard_rows)
        man["degree"][rel] = {"max_out": out_deg["max"], "max_in": max(indeg, default=0)}
    for names in man["files"].values():
        for name in names:
            man["sha256"][name] = _sha(out / name)
    (out / "manifest.json").write_text(json.dumps(man, indent=1, sort_keys=True))
    return man


def rel_type(name: str) -> str:
    """Relationship type of a relationship spec; here the spec is the type."""
    return name


def read_nodes(path: Path, label: str | None = None):
    """Yield Brainwire bulk rows {key, props, acl} from a node shard."""
    with Path(path).open(newline="") as f:
        for k, name, created, score, tags, readers, *emb in csv.reader(f):
            props = {"name": name, "created": date.fromisoformat(created), "score": int(score)}
            if tags:
                props["tags"] = tags.split(";")
            if emb and emb[0]:
                props["emb"] = [float(x) for x in emb[0].split(";")]
            yield {"key": k, "props": props, "acl": {"allow": readers.split(";")}}


def read_edges(path: Path, name: str | None = None):
    with Path(path).open(newline="") as f:
        for s, d in csv.reader(f):
            yield {"src": s, "dst": d}


def bulk_send(port: int, db: str, session_id: str, kind: str, rel_or_label: str, ends: tuple, path: str, batch: int, module: str = "dataset"):
    """Worker (runs in a process): stream one shard into an open Brainwire bulk session. Returns rows accepted, missing.
    `rel_or_label` is a label, or the name of a relationship spec (`module.rel_type` gives its type)."""
    import importlib
    from itertools import islice
    mod = importlib.import_module(module)

    from neo4j import GraphDatabase
    accepted = missing = 0
    with GraphDatabase.driver(f"bolt://127.0.0.1:{port}", auth=None, max_transaction_retry_time=0) as drv:
        with drv.session(database=db) as s:
            rows = mod.read_nodes(path, rel_or_label) if kind == "nodes" else mod.read_edges(Path(path), rel_or_label)
            while chunk := list(islice(rows, batch)):
                if kind == "nodes":
                    rec = s.run("CALL db.bulk.nodes($s,$l,$rows) YIELD accepted",
                                s=session_id, l=rel_or_label, rows=chunk).single()
                    accepted += rec["accepted"]
                else:
                    rec = s.run("CALL db.bulk.edges($s,$r,$a,$b,$rows) YIELD accepted, missing",
                                s=session_id, r=mod.rel_type(rel_or_label), a=ends[0], b=ends[1], rows=chunk).single()
                    accepted += rec["accepted"]
                    missing += rec["missing"]
    return accepted, missing


def duckdb_tables(data: Path):
    """SQL that reads the CSV shards into one typed table per label and per relationship type."""
    for label in LABELS:
        yield f"""CREATE TABLE "{label}" AS SELECT id, name, created, score, readers.string_split(';') AS readers,
            CASE WHEN tags <> '' THEN tags.string_split(';') END AS tags
            FROM read_csv('{data}/{label}-*.csv', header=false, columns={{'id':'VARCHAR','name':'VARCHAR','created':'DATE',
            'score':'BIGINT','tags':'VARCHAR','readers':'VARCHAR'}})"""
    for rel in RELS:
        yield f"""CREATE TABLE "{rel}" AS SELECT s || '>' || d AS k, s, d
            FROM read_csv('{data}/rel-{rel}-*.csv', header=false, columns={{'s':'VARCHAR','d':'VARCHAR'}})"""


def mapping(path: str) -> dict:
    """Those tables as a graph, for `brainwire vgraph create`."""
    return {"version": "1", "source": {"kind": "duckdb", "path": path}, "governed": True,
            "nodes": [{"label": l, "table": l, "key": ["id"], "properties": {p: p for p in NODE_PROPS if p != "entity_id"},
                       "acl": {"allow": "readers"}} for l in LABELS],
            "edges": [{"type": t, "table": t, "key": ["k"], "source": {"label": s, "columns": ["s"]},
                       "target": {"label": d, "columns": ["d"]}} for t, (s, d, _) in RELS.items()]}


def ontology(keyed_edges: bool = False, e2: bool = False) -> dict:
    """e2: Doc also carries an embedding (Brainwire only; its indexes are created after the load, the online loader refuses a label that has one)."""
    props = {"Person": NODE_PROPS, "Doc": NODE_PROPS, "Org": NODE_PROPS, "Tag": NODE_PROPS, "Place": NODE_PROPS}
    if e2:
        props["Doc"] = NODE_PROPS + ["emb"]
    return {"version": "1",
            "nodes": [{"label": l, "properties": props[l], "indexed_fields": INDEXED.get(l, [])} for l in LABELS],
            "edges": [{"type": t, "from": {"label": s}, "to": {"label": d},
                       **({"properties": ["edge_key"], "merge_key_fields": ["edge_key"]} if keyed_edges else {})}
                      for t, (s, d, _) in RELS.items()]}
