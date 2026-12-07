#!/usr/bin/env python3
"""Hybrid-graph goals G1-G6 (docs/design/2026-12-04-hybrid-graphs.md) over Bolt.

A stored label A in the hybrid graph, a virtual label B in its attached graph, a link L from A
to B, and the same three names in an all-virtual graph for comparison. Each query runs once to
warm up, then REPS times; the median wall time (ms, rows read to the end) is written to OUT.

  bench.py --port P --out OUT.json --user U --token-file F --token-key K --readers R.json
           --hybrid G --virtual V --a A --b B --link L --prop P [--only g6]

R.json maps reader names to `brainwire_visibility` maps; the first is the unrestricted one,
the second (if any) the restricted one used for G5.
"""
import argparse, json, statistics, time
from neo4j import GraphDatabase, unit_of_work

ap = argparse.ArgumentParser()
for flag in ["port", "out", "user", "token-file", "token-key", "readers", "hybrid", "virtual",
             "a", "b", "link", "prop"]:
    ap.add_argument(f"--{flag}", required=True)
ap.add_argument("--only", default="")
ap.add_argument("--reps", type=int, default=5)
args = ap.parse_args()
token = json.load(open(args.token_file))[args.token_key]
readers = json.load(open(args.readers))
names = list(readers)
driver = GraphDatabase.driver(f"bolt://127.0.0.1:{args.port}", auth=(args.user, token))


def run(graph, reader, q, p=None):
    @unit_of_work(metadata={"brainwire_visibility": readers[reader]}, timeout=900)
    def work(tx):
        return sum(1 for _ in tx.run(q, p or {}))
    with driver.session(database=graph) as s:
        t = time.perf_counter()
        n = s.execute_read(work)
        return (time.perf_counter() - t) * 1000, n


def one(graph, reader, q, p=None):
    @unit_of_work(metadata={"brainwire_visibility": readers[reader]}, timeout=900)
    def work(tx):
        return [r[0] for r in tx.run(q, p or {})]
    with driver.session(database=graph) as s:
        return s.execute_read(work)


A, B, L, P, H, V = args.a, args.b, args.link, args.prop, args.hybrid, args.virtual
u = names[0]
key = one(H, u, f"MATCH (a:{A}) RETURN a.entity_id ORDER BY a.entity_id SKIP 500000 LIMIT 1")[0]
ids = one(H, u, f"MATCH (a:{A}) RETURN a.entity_id LIMIT 10000")
value = one(V, u, f"MATCH (b:{B}) WHERE b.{P} IS NOT NULL RETURN b.{P} LIMIT 1")[0]

g = {
    "G1/G2 one key": (f"MATCH (a:{A} {{entity_id:$k}})-[:{L}]->(b:{B}) RETURN b", {"k": key},
                      f"MATCH (a:{A} {{entity_id:$k}})-[:{L}]->(b:{B}) RETURN b"),
    "G3 10k ids": (f"MATCH (a:{A}) WHERE a.entity_id IN $ids MATCH (a)-[:{L}]->(b:{B}) RETURN count(b)",
                   {"ids": ids}, f"MATCH (a:{A})-[:{L}]->(b:{B}) RETURN count(b)"),
    "G3b every A": (f"MATCH (a:{A})-[:{L}]->(b:{B}) RETURN count(b)", {},
                    f"MATCH (a:{A})-[:{L}]->(b:{B}) RETURN count(b)"),
    "G4 virtual anchor": (f"MATCH (b:{B})<-[:{L}]-(a:{A}) WHERE b.{P} = $v RETURN a.entity_id LIMIT 100",
                          {"v": value},
                          f"MATCH (b:{B})<-[:{L}]-(a:{A}) WHERE b.{P} = $v RETURN a.entity_id LIMIT 100"),
}
g6 = {
    "G6 count": f"MATCH (a:{A}) RETURN count(a)",
    "G6 keyset page": f"MATCH (a:{A}) WHERE a.entity_id > $k RETURN a.entity_id ORDER BY a.entity_id LIMIT 500",
    "G6 point lookup": f"MATCH (a:{A} {{entity_id:$k}}) RETURN a",
}
out = {}


def measure(label, graph, reader, q, p, reps):
    try:
        run(graph, reader, q, p)
        ts = [run(graph, reader, q, p) for _ in range(reps)]
        out[label] = [round(statistics.median(t for t, _ in ts), 1), ts[0][1]]
    except Exception as e:  # recorded, the run continues
        out[label] = ["ERR", str(e)[:200]]
    print(f"{label:48s} {out[label]}", flush=True)


if args.only != "g6":
    for reader in names[:2]:
        for name, (hq, p, vq) in g.items():
            reps = 3 if name.startswith("G3") else args.reps
            # Interleaved: hybrid, then all-virtual, per query.
            measure(f"{name} / {reader} / hybrid", H, reader, hq, p, reps)
            measure(f"{name} / {reader} / virtual", V, reader, vq, p, reps)
for name, q in g6.items():
    measure(f"{name} / {u} / hybrid", H, u, q, {"k": key}, args.reps)
json.dump(out, open(args.out, "w"), indent=1)
