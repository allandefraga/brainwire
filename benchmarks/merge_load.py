"""Batched MERGE load over Bolt from concurrent sessions, on synthetic data.

The `upsert`, `edges` and `patch` phases replay what an ingestion client sends
per batch, each batch in ONE explicit write transaction:

- upsert: read the batch's existing nodes (`UNWIND $ids MATCH ... RETURN`
  22 properties), `UNWIND $rows MERGE (n:L {entity_id: ...}) SET` 16
  properties one by one, then `CALL db.setNodeAcls($acls)`;
- edges: read the batch's existing relationships by endpoint pair, then
  `UNWIND $rows MATCH (a), (b) MERGE (a)-[r:T {k1, k2}]->(b) SET r.x`;
- patch: read three properties, then `MERGE ... SET` one property.

`merge` and `merge_edges` are the plain `SET n += map` shapes; `conflict` runs
`merge` with two sessions on each key range. Every other phase gives each
session a disjoint key range. Each session is its own process with its own
driver, and batches are built before the clock starts.

    python benchmarks/merge_load.py setup
    python benchmarks/merge_load.py upsert --rows 200000   # creates
    python benchmarks/merge_load.py upsert --rows 200000   # updates (new stamp)
    python benchmarks/merge_load.py edges --rows 200000    # creates, then updates
    python benchmarks/merge_load.py patch --rows 20000

Connection: --uri, --database, --user; the password comes from the
environment variable named by --password-env (default BRAINWIRE_BENCH_PASSWORD).
The user needs graph write and, for `upsert`, instance-admin (ACL stamping).
Prints one JSON object: rows, seconds, rows/s end to end, the share of session
time spent waiting on the server, client CPU share and median latencies.
"""

import argparse
import json
import multiprocessing as mp
import os
import statistics
import sys
import time

PROPS = [
    "external_id", "name", "email", "amount", "plan", "source", "meta_table_names",
    "meta_source_table", "meta_rules_by_source", "meta_connectors_by_source",
    "display_name", "meta_display_source", "display_rank", "display_tier",
    "display_color", "updated_at",
]
# Read back as the client does: written properties plus some that no node has.
READ = PROPS[:12] + ["legacy_sources", "legacy_source_table", "legacy_allow_by_source",
                     "connector_id", "legacy_pass", "legacy_pass_by_source",
                     "display_rank", "display_tier", "display_color", "meta_pass"]
EDGE_READ = ["k1", "k2", "x", "meta_pass", "legacy_pass", "legacy_sources"]


def statements(args):
    a, t = args.label, args.rel
    return {
        "read": f"UNWIND $ids AS id MATCH (n:{a} {{entity_id: id}}) RETURN n.entity_id, "
        + ", ".join(f"n.{p}" for p in READ),
        "upsert": f"UNWIND $rows AS row MERGE (n:{a} {{entity_id: row.entity_id}}) SET "
        + ", ".join(f"n.{p} = row.{p}" for p in PROPS),
        "acls": "CALL db.setNodeAcls($acls) YIELD updated RETURN updated",
        "edge_read": f"UNWIND $pairs AS p MATCH (a:{a} {{entity_id: p.f}})-[r:{t}]->"
        f"(b:{a} {{entity_id: p.t}}) RETURN a.entity_id, b.entity_id, "
        + ", ".join(f"r.{p}" for p in EDGE_READ),
        "edge_merge": f"UNWIND $rows AS row MATCH (a:{a} {{entity_id: row.f}}), "
        f"(b:{a} {{entity_id: row.t}}) MERGE (a)-[r:{t} {{k1: row.k1, k2: row.k2}}]->(b) "
        "SET r.x = row.x",
        "patch_read": f"UNWIND $ids AS id MATCH (n:{a} {{entity_id: id}}) "
        "RETURN n.entity_id, n.meta_table_names, n.legacy_sources, n.amount",
        "patch": f"UNWIND $rows AS row MERGE (n:{a} {{entity_id: row.entity_id}}) "
        "SET n.amount = row.amount",
        "merge": f"UNWIND $rows AS r MERGE (n:{a} {{entity_id: r.id}}) SET n += r.props",
        "merge_edges": f"UNWIND $rows AS r MATCH (a:{a} {{entity_id: r.s}}), "
        f"(b:{a} {{entity_id: r.t}}) MERGE (a)-[e:{t}]->(b) SET e += r.p",
    }


def driver(args):
    from neo4j import GraphDatabase

    password = os.environ.get(args.password_env)
    auth = (args.user, password) if password is not None else None
    return GraphDatabase.driver(args.uri, auth=auth)


def entity(args, i):
    return f"{args.prefix}-{i}"


def node_row(args, i, stamp):
    row = {p: f"{p} {i} {stamp}" for p in PROPS}
    row.update(entity_id=entity(args, i), external_id=str(i), amount=i * 1.5,
               display_rank=i % 100, email=f"u{i}@example.test")
    return row


def target(args, i):
    return (i * 7919 + 1) % args.rows


def work_for(args, session, stamp):
    """[(statement name, parameters), ...] per transaction, for one session."""
    if args.phase == "conflict":
        keys = list(range(session // 2, args.rows, max(1, args.sessions // 2)))
    else:
        keys = list(range(session, args.rows, args.sessions))
    out = []
    for start in range(0, len(keys), args.batch):
        part = keys[start : start + args.batch]
        ids = [entity(args, i) for i in part]
        if args.phase == "upsert":
            acls = [{"label": args.label, "entityId": entity(args, i),
                     "allow": [f"user:{i % 50}"], "connectorIds": [f"connector-{i % 3}"]}
                    for i in part]
            txn = [("read", {"ids": ids}),
                   ("upsert", {"rows": [node_row(args, i, stamp) for i in part]}),
                   ("acls", {"acls": acls})]
        elif args.phase == "edges":
            pairs = [{"f": entity(args, i), "t": entity(args, target(args, i))} for i in part]
            rows = [dict(p, k1="member", k2="2026-01-05", x=f"x {stamp}") for p in pairs]
            txn = [("edge_read", {"pairs": pairs}), ("edge_merge", {"rows": rows})]
        elif args.phase == "patch":
            txn = [("patch_read", {"ids": ids}),
                   ("patch", {"rows": [{"entity_id": e, "amount": -1.0} for e in ids]})]
        elif args.phase in ("merge", "conflict"):
            rows = [{"id": entity(args, i), "props": {"name": f"n {i} {stamp}", "n": i}}
                    for i in part]
            txn = [("merge", {"rows": rows})]
        else:  # merge_edges
            rows = [{"s": entity(args, i), "t": entity(args, target(args, i)),
                     "p": {"w": (i % 101) / 3.0, "tag": stamp}} for i in part]
            txn = [("merge_edges", {"rows": rows})]
        out.append((txn, len(part)))
    return out


def session_main(args, session, stamp, start, out):
    from neo4j.exceptions import TransientError

    text = statements(args)
    work = work_for(args, session, stamp)
    with driver(args) as d, d.session(database=args.database) as s:
        s.run("RETURN 1").consume()
        start.wait()
        cpu0, wall0 = time.process_time(), time.perf_counter()
        run_s, commit_s, conflicts, rows = [], [], 0, 0
        for txn, count in work:
            while True:
                tx = s.begin_transaction()
                try:
                    t0 = time.perf_counter()
                    for name, params in txn:
                        tx.run(text[name], params).consume()
                    t1 = time.perf_counter()
                    tx.commit()
                    t2 = time.perf_counter()
                except TransientError:
                    # Rejected and rolled back by the server: retry the batch.
                    conflicts += 1
                    tx.close()
                    continue
                run_s.append(t1 - t0)
                commit_s.append(t2 - t1)
                rows += count
                break
        out.put({"rows": rows, "wall": time.perf_counter() - wall0,
                 "cpu": time.process_time() - cpu0, "run": run_s, "commit": commit_s,
                 "conflicts": conflicts})


def setup(args):
    with driver(args) as d, d.session(database=args.database) as s:
        for text in (
            f"CALL db.createLabel('{args.label}')",
            f"CALL db.createRelationshipType('{args.rel}', '{args.label}', '{args.label}')",
            f"CREATE INDEX IF NOT EXISTS FOR (n:{args.label}) ON (n.external_id)",
        ):
            try:
                s.run(text).consume()
            except Exception as error:  # already declared on a rerun
                print(f"{text}: {error}", file=sys.stderr)
    print(json.dumps({"setup": "done"}))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("phase", choices=["setup", "upsert", "edges", "patch", "merge",
                                     "merge_edges", "conflict"])
    p.add_argument("--uri", default="bolt://127.0.0.1:7687")
    p.add_argument("--database", default="neo4j")
    p.add_argument("--user", default="neo4j")
    p.add_argument("--password-env", default="BRAINWIRE_BENCH_PASSWORD")
    p.add_argument("--rows", type=int, default=100_000, help="key space; each phase writes all of it")
    p.add_argument("--sessions", type=int, default=4)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--prefix", default="bench")
    p.add_argument("--stamp", default=None, help="property value; vary it to force updates")
    p.add_argument("--label", default="BenchNode")
    p.add_argument("--rel", default="BENCH_LINK")
    args = p.parse_args()
    if args.phase == "setup":
        return setup(args)
    stamp = args.stamp or str(time.time_ns())
    ctx = mp.get_context("spawn")
    start, out = ctx.Barrier(args.sessions + 1), ctx.Queue()
    procs = [ctx.Process(target=session_main, args=(args, i, stamp, start, out))
             for i in range(args.sessions)]
    for proc in procs:
        proc.start()
    start.wait()
    wall0 = time.perf_counter()
    results = [out.get() for _ in procs]
    wall = time.perf_counter() - wall0
    for proc in procs:
        proc.join()
    rows = sum(r["rows"] for r in results)
    busy = sum(sum(r["run"]) + sum(r["commit"]) for r in results)
    commits = [c for r in results for c in r["commit"]]
    runs = [c for r in results for c in r["run"]]
    print(json.dumps({
        "phase": args.phase, "sessions": args.sessions, "batch": args.batch, "rows": rows,
        "seconds": round(wall, 3), "rows_per_s": round(rows / wall),
        "server_wait_share": round(busy / (wall * args.sessions), 3),
        "client_cpu_share": round(sum(r["cpu"] for r in results) / (wall * args.sessions), 3),
        "run_ms_p50": round(statistics.median(runs) * 1000, 1),
        "commit_ms_p50": round(statistics.median(commits) * 1000, 1),
        "commit_ms_max": round(max(commits) * 1000, 1),
        "conflicts": sum(r["conflicts"] for r in results),
    }))


if __name__ == "__main__":
    main()
