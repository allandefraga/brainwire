"""Cypher read latency on a stored graph, over Bolt.

Runs a fixed suite (point lookups, 1/2/3-hop expansions, a join, label
counts, grouping, aggregates, top-k and a keyset page) once per reader and
records the first execution of each query (after server start, but on a block
cache warmed by the queries before it; the OS page cache is NOT purged) and
the median of the warm repetitions. Each query also
records a digest of its sorted result rows so two builds can be compared for
identical results.

Usage (see run.sh for the interleaved A/B driver):

  bench.py --port 7687 --user deleg --token-file tokens.json --token-key delegate \
      --graph main --readers readers.json --seeds seeds.json --out result.json \
      --labels A,B,C,D --rels AB,AC,DC --group-prop brand --num-prop year

`--labels A,B,C,D`: a source label A with relationships AB (A->B) and AC
(A->C), and a label D with DC (D->C). `--readers` maps a reader name to the
`brainwire_visibility` transaction metadata it sends; `{"all": null}` runs as
the session's own identity. `--seeds` caches the sampled entity ids so every
build reads the same nodes (created on first use).
"""

import argparse
import hashlib
import json
import os
import random
import statistics
import time

from neo4j import GraphDatabase, unit_of_work


def parse():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--user", default="neo4j")
    p.add_argument("--token-file")
    p.add_argument("--token-key")
    p.add_argument("--graph", default="main")
    p.add_argument("--readers", help="JSON file: reader name -> visibility metadata or null")
    p.add_argument("--seeds", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--labels", required=True)
    p.add_argument("--rels", required=True)
    p.add_argument("--group-prop", required=True, help="string property of label B")
    p.add_argument("--num-prop", required=True, help="numeric property of label B")
    p.add_argument("--rank-prop", required=True, help="numeric property of label A")
    p.add_argument("--rank-cut", type=int, default=100000)
    p.add_argument("--row-props", help="comma-separated properties of label A for the "
                   "1,000-id many-column read (absent names are fine: they read as null)")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--only", help="comma-separated query names")
    return p.parse_args()


def queries(a):
    A, B, C, D = a.labels.split(",")
    AB, AC, DC = a.rels.split(",")
    G, N, R = a.group_prop, a.num_prop, a.rank_prop
    # (name, cypher, parameter kind, warm repetitions); kind "seed" binds $id to a
    # different sampled node per execution, "seeds" binds $ids to 1,000 of them.
    return [
        ("point lookup", f"MATCH (n:{A} {{entity_id: $id}}) RETURN n", "seed", 10),
        ("1-hop LIMIT 50", f"MATCH (n:{A} {{entity_id: $id}})-[r]-(m) RETURN r, m LIMIT 50", "seed", 10),
        ("1-hop full", f"MATCH (n:{A} {{entity_id: $id}})-[r]-(m) RETURN type(r), m", "seed", 10),
        ("2-hop", f"MATCH (n:{A} {{entity_id: $id}})-[]-(m)-[]-(x) RETURN m.entity_id, x.entity_id", "seed", 10),
        ("3-hop count", f"MATCH (n:{A} {{entity_id: $id}})-[]-()-[]-()-[]-(x) RETURN count(x)", "seed", 10),
        ("1-hop from 1000 seeds", f"UNWIND $ids AS id MATCH (n:{A} {{entity_id: id}})-[r]->(m) RETURN type(r), m.entity_id", "seeds", 2),
        ("join count", f"MATCH (a:{A})-[:{AC}]->(m:{C})<-[:{DC}]-(b:{D}) WHERE a.{R} < {a.rank_cut} RETURN count(*)", None, 2),
        ("count label", f"MATCH (n:{A}) RETURN count(*)", None, 2),
        ("count by property", f"MATCH (n:{B}) RETURN n.{G} AS g, count(*) AS c ORDER BY c DESC, g LIMIT 10", None, 2),
        ("avg/min/max", f"MATCH (n:{B}) RETURN avg(n.{N}), min(n.{N}), max(n.{N})", None, 2),
        ("ORDER BY DESC LIMIT 20", f"MATCH (n:{B}) RETURN n.entity_id, n.{N} ORDER BY n.{N} DESC, n.entity_id LIMIT 20", None, 2),
        ("keyset page 500", f"MATCH (n:{A}) WHERE n.entity_id > $id RETURN n.entity_id, n.{R} ORDER BY n.entity_id LIMIT 500", "seed", 10),
    ] + ([
        # An ingestion client's read-before-upsert: 1,000 ids, many columns each.
        ("1000 ids many columns", f"UNWIND $ids AS id MATCH (n:{A} {{entity_id: id}}) RETURN n.entity_id, "
         + ", ".join(f"n.{p}" for p in a.row_props.split(",")), "seeds", 10),
    ] if a.row_props else [])


def main():
    a = parse()
    token = json.load(open(a.token_file))[a.token_key] if a.token_file else ""
    readers = json.load(open(a.readers)) if a.readers else {"all": None}
    driver = GraphDatabase.driver(f"bolt://127.0.0.1:{a.port}", auth=(a.user, token))
    A = a.labels.split(",")[0]

    def run(reader, q, params):
        meta = {} if readers[reader] is None else {"brainwire_visibility": readers[reader]}

        @unit_of_work(metadata=meta, timeout=900)
        def work(tx):
            return [tuple(r.values()) for r in tx.run(q, params)]

        with driver.session(database=a.graph) as s:
            t = time.perf_counter()
            rows = s.execute_read(work)
            return (time.perf_counter() - t) * 1000, rows

    if os.path.exists(a.seeds):
        seeds = json.load(open(a.seeds))
    else:
        rng = random.Random(7)
        seeds = []
        for _ in range(1100):
            low = "%08x" % rng.getrandbits(32)
            _, rows = run(next(iter(readers)), f"MATCH (n:{A}) WHERE n.entity_id >= $l RETURN n.entity_id ORDER BY n.entity_id LIMIT 1", {"l": low})
            if rows:
                seeds.append(rows[0][0])
        json.dump(seeds, open(a.seeds, "w"))

    def digest(rows):
        text = json.dumps(sorted(repr(r) for r in rows))
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    only = set(a.only.split(",")) if a.only else None
    out = {}
    seed_at = 0
    for name, q, kind, reps in queries(a):
        if only and name not in only:
            continue
        for reader in readers:
            times, digests, rows_n = [], [], 0
            for i in range(1 + reps):
                if kind == "seed":
                    params = {"id": seeds[(seed_at + i) % 100]}
                elif kind == "seeds":
                    params = {"ids": seeds[100:1100]}
                else:
                    params = {}
                try:
                    ms, rows = run(reader, q, params)
                except Exception as e:  # report the failure, keep the suite going
                    times.append(None)
                    digests.append("ERR " + str(e)[:120])
                    break
                times.append(ms)
                digests.append(digest(rows))
                rows_n = len(rows)
            warm = [t for t in times[1:] if t is not None]
            out[f"{name} / {reader}"] = {
                "first_ms": None if times[0] is None else round(times[0], 2),
                "warm_median_ms": round(statistics.median(warm), 2) if warm else None,
                "rows": rows_n,
                "digest": digests,
            }
            print(f"{name:24s} {reader:10s} first={out[f'{name} / {reader}']['first_ms']} "
                  f"warm={out[f'{name} / {reader}']['warm_median_ms']} rows={rows_n}", flush=True)
        seed_at += 1 + reps
    json.dump(out, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
